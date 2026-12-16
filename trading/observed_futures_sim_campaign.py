"""Read completed positions from the original FUTURES SIM journal."""

from collections import Counter
from datetime import datetime
from hashlib import sha256
from itertools import pairwise
import json
import math
from pathlib import Path
import sqlite3

from trading.capture_replay_validation import (
    EvidenceReadBudgetExceeded,
    _capture_contract_anchor,
    _evidence_timestamp,
    _finish_bounded_read_transaction,
    _read_connection,
    _start_evidence_read_budget,
    _table_exists,
)
from trading.execution_cost_model import validate_execution_cost_pair
from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence
from trading.futures_entry_cost_research import entry_arrival_time_proven
from trading.sim_evidence_availability import (
    read_sim_availability_facts, sim_availability_facts_digest, validate_sim_availability_proof,
)
from trading.sim_trade_fragment_availability import (
    SimFragmentsUnavailable, _futures_sim_terminal_tie_order, read_booked_sim_fragments,
)

MAX_TERMINAL_ROWS = 10_000


class ObservedFuturesSimInventoryLimit(ValueError):
    """The requested terminal inventory cannot be examined within the row limit."""


class ObservedFuturesSimSnapshotUnavailable(FileNotFoundError):
    """The observed snapshot could not be opened for reading."""


class FuturesSimJournalUnavailable(ValueError):
    """A missing or ineligible original observation."""


class ObservedFuturesSimEvidenceConflict(ValueError):
    """Committed campaign evidence contradicts the current snapshot."""


def read_futures_sim_journal(connection, entry_id):
    """Bind a prefill feature receipt, observed entry and all booked fragments in one snapshot."""
    from core.database import read_candidate_feature_evidence, read_sim_feature_entry_binding
    from trading.funding_forward_corpus import _one

    if not connection.in_transaction:
        raise ValueError("funding_generation_requires_read_snapshot")
    feature = read_candidate_feature_evidence(connection, entry_id)
    binding = read_sim_feature_entry_binding(connection, entry_id)
    if feature is None or binding is None:
        raise FuturesSimJournalUnavailable("missing_prefill_feature_evidence")
    entry_facts = read_sim_availability_facts(connection, entry_id, "entry_pair")
    entry_proof = _one(connection, "SELECT * FROM sim_execution_availability "
                       "WHERE entry_id=? AND fact_key='entry_pair'", (entry_id,))
    if entry_proof is None or entry_proof.get("state") == "PENDING":
        raise FuturesSimJournalUnavailable("missing_entry_commit_availability")
    reason = validate_sim_availability_proof(entry_proof, entry_facts)
    if reason:
        raise ValueError(reason)
    try:
        campaign, fragments, fragment_proofs, complete = read_booked_sim_fragments(
            connection, entry_id, bot_name="FUTURES")
    except SimFragmentsUnavailable as exc:
        raise FuturesSimJournalUnavailable(str(exc)) from exc
    availability = [feature["proof"]["available_by_ms"], binding["proof"]["available_by_ms"],
                    entry_proof["available_by_ms"], complete["closed_at"].timestamp() * 1000]
    availability.extend(fragment["available_by_ms"] for fragment in fragments)
    return dict(feature=feature, binding=binding, entry_facts=entry_facts, entry_proof=entry_proof,
                campaign=campaign, fragments=fragments, fragment_proofs=fragment_proofs,
                complete=complete, available_by_ms=max(availability))


def _cash(value, *, positive=False):
    if type(value) not in (float, int) or not math.isfinite(value) or (positive and value <= 0):
        raise ValueError("invalid_booked_sim_cashflow")
    return value


def _receipt_digest(value):
    # The feature reader has already verified the underlying JSON and proof.
    # An equivalent SQLite BLOB uses the same canonical text as the writer.
    for key in ("fact_json", "receipt_json", "binding_json", "capsule_json"):
        if isinstance(value.get(key), bytes):
            value = {**value, key: json.dumps(json.loads(value[key]), sort_keys=True,
                                             separators=(",", ":"), ensure_ascii=False, allow_nan=False)}
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return sha256(payload).hexdigest()


def _booked_costs(row, scope, entry_price, entry_quantity, entry_fee):
    from trading.fee_math import safe_proportional_fee

    if (row["position_type"] != scope["direction"]
            or row["symbol"] not in {scope["symbol"], scope["venue_symbol"]}):
        raise ValueError("booked_sim_fragment_scope_conflict")
    funding = decode_funding_evidence(row["funding_evidence_json"])
    if funding is None or funding["status"] == "unknown":
        raise FuturesSimJournalUnavailable("missing_booked_sim_funding")
    if funding["status"] != "estimated_public_model" or "allocation" not in funding:
        raise ValueError("unexpected_booked_sim_funding_basis")
    serialize_funding_evidence(funding, bot_name=row["bot_name"], mode_is_sim=True,
        symbol=row["symbol"], entry_id=row["entry_id"], buy_time=row["buy_time"], sell_time=row["sell_time"],
        is_futures=True, is_partial=row["is_partial"] == 1, exchange_order_id=row["exchange_order_id"],
        funding_paid=row["funding_paid"])
    allocation = funding["allocation"]
    quantity = _cash(allocation["fragment_base_quantity"], positive=True)
    position_quantity = _cash(allocation["pos_base_quantity"], positive=True)
    fees = _cash(row["fees_usdt"])
    close_price = _cash(row["sell_price"], positive=True)
    booked_entry = _cash(row["buy_price"], positive=True)
    margin = _cash(row["invested_usdt"], positive=True)
    leverage = _cash(row["leverage"], positive=True)
    if (fees < 0.0 or not math.isclose(position_quantity, entry_quantity, rel_tol=1e-9)
            or not math.isclose(booked_entry, entry_price, rel_tol=1e-9)
            or not math.isclose(margin * leverage, quantity * entry_price, rel_tol=1e-9)):
        raise ValueError("booked_sim_fragment_basis_conflict")
    direction = 1 if scope["direction"] == "LONG" else -1
    gross = direction * (close_price - entry_price) * quantity
    funding_paid = _cash(row["funding_paid"])
    net = _cash(row["profit_usdt"])
    if not math.isclose(net, gross - fees - funding_paid, rel_tol=0.0, abs_tol=0.005001):
        raise ValueError("booked_sim_fragment_net_conflict")
    entry_fee_share = safe_proportional_fee(entry_fee, quantity, entry_quantity)
    exit_fee = fees - entry_fee_share
    if exit_fee < 0 and not math.isclose(fees, entry_fee_share, rel_tol=1e-9, abs_tol=1e-12):
        raise ValueError("booked_sim_fragment_entry_fee_exceeds_total")
    return dict(base_quantity=quantity, gross_usdt=gross, entry_fee_share_usdt=entry_fee_share,
                implied_exit_fee_usdt=max(0.0, exit_fee), booked_fees_usdt=fees,
                booked_modeled_funding_usdt=funding_paid, booked_net_usdt=net)


def _entry_capacity(arrival, fill):
    shown = arrival.get("visible_executable_top_contracts")
    if shown is None:
        return {"gap": "missing_executable_top_quantity"}
    if type(shown) not in (int, float) or not math.isfinite(shown) or shown <= 0:
        raise ValueError("observed SIM executable top quantity is invalid")
    requested = _cash(arrival["amount"], positive=True)
    received = arrival.get("arrival_receipt_ms")
    venue_time = arrival.get("exchange_time_ms")
    filled = fill["fill_time_ms"]
    if (received is None or venue_time is None or not 0 <= received - venue_time
            <= filled - venue_time <= 1000):
        return {"gap": "executable_top_quote_not_fresh"}
    participation = requested / shown
    if not math.isfinite(participation) or participation <= 0:
        raise ValueError("observed SIM top-of-book participation is invalid")
    return {"side": arrival["side"], "measured_at_ms": received, "venue_time_ms": venue_time,
            "requested_contracts": requested, "displayed_contracts": shown, "participation_rate": participation}


def read_observed_futures_sim_campaign(connection, entry_id, *, as_of_ms, include_entry_arrival_bbo=False,
                                       include_entry_capacity=False):
    """Project observed SIM fills and cash bookings. The projection carries no fit authority."""
    from trading.futures_sim_close_build import read_futures_sim_close_build
    from trading.futures_sim_exit_quote import project_futures_sim_exit_quote
    from trading.profit_research_runner import _utc_datetime

    if type(as_of_ms) not in (int, float) or not math.isfinite(as_of_ms) or as_of_ms <= 0:
        raise ValueError("positive observed SIM cutoff required")
    journal = read_futures_sim_journal(connection, entry_id)
    if journal["available_by_ms"] > as_of_ms:
        raise FuturesSimJournalUnavailable("campaign_not_available_at_cutoff")
    fact = journal["feature"]["fact"]
    scope = fact["context"]
    complete = journal["complete"]
    stages = journal["entry_facts"]["stages"]
    arrival, fill = (next(stage["payload"] for stage in stages if stage["stage"] == kind)
                     for kind in ("arrival", "fill"))
    anchor = _capture_contract_anchor(arrival, fill)
    if anchor is None:
        raise FuturesSimJournalUnavailable("missing_observed_entry_capture_contract")
    if any(_evidence_timestamp(stage["measured_at"]) != anchor for stage in stages):
        raise ValueError("observed_sim_entry_capture_anchor_conflict")
    if any(payload.get("research_simulated") is not True
           or payload.get("bot_name") != "FUTURES" or payload.get("mode") != "SIM"
           for payload in (arrival, fill)):
        raise ValueError("observed_sim_entry_capture_scope_conflict")
    validate_execution_cost_pair(arrival, fill)
    opened_ms = complete["opened_at"].timestamp() * 1000
    close_second_end_ms = (math.floor(complete["closed_at"].timestamp()) + 1) * 1000
    fill_ms = fill["fill_time_ms"]
    if not opened_ms <= fill_ms < min(opened_ms + 1000, close_second_end_ms):
        raise ValueError("booked_sim_entry_time_conflict")
    entry_price = _cash(fill["average_fill_price"], positive=True)
    entry_notional = _cash(arrival["notional_usdt"], positive=True)
    entry_quantity = entry_notional / entry_price
    entry_fee = entry_notional * (fill["fee_bps"] / 10_000)
    fragments = [
        {**proof, "availability_sha256": _receipt_digest(ack),
         **_booked_costs(row, scope, entry_price, entry_quantity, entry_fee)}
        for proof, row, ack in zip(journal["fragments"], journal["campaign"], journal["fragment_proofs"], strict=True)
    ]
    gaps = []
    if not entry_arrival_time_proven(arrival.get("exchange_time_ms"), arrival.get("arrival_receipt_ms"), fill_ms):
        gaps.append("entry_arrival_source_time_unproven")
    has_fragment_builds = _table_exists(connection, "sim_trade_fragment_build")
    if has_fragment_builds:
        for fragment, row in zip(fragments, journal["campaign"], strict=True):
            facts = dict(trade=row, trade_id=fragment["trade_id"])
            close_build = read_futures_sim_close_build(connection, facts, fragment["facts_sha256"])
            if close_build is not None:
                if close_build["booking"] is not None:
                    fragment["booking_process_build"] = close_build["booking"]
                if close_build["origin"] is not None:
                    origin = close_build["origin"]
                    fragment["close_origin_process_build"] = {key: value for key, value in origin.items()
                                                             if key != "exit_quote"}
                    if "exit_quote" in origin:
                        quote = project_futures_sim_exit_quote(origin["exit_quote"], row)
                        if (fill_ms <= quote["fill_lower_ms"] <= quote["fill_upper_ms"]
                                <= fragment["available_by_ms"]):
                            fragment["exit_quote"] = quote
                        elif "exit_execution_timing_unproven" not in gaps:
                            gaps.append("exit_execution_timing_unproven")
    if not math.isclose(math.fsum(row["base_quantity"] for row in fragments), entry_quantity, rel_tol=1e-9):
        raise ValueError("booked_sim_quantity_not_conserved")
    terminal_second = complete["closed_at"].replace(microsecond=0)
    tied = [index for index, row in enumerate(journal["campaign"])
            if _utc_datetime(row["sell_time"]).replace(microsecond=0) == terminal_second]
    if len(tied) > 1:
        # The insert order can happen to agree with an unproved fill order.
        # Apply the recovery reader's proof without using row IDs as a clock.
        order = None
        if all("exit_quote" in fragments[index] for index in tied):
            order = _futures_sim_terminal_tie_order(connection, journal["campaign"], journal["fragments"])
        if order is None:
            gaps.append("terminal_fill_order_unproven")
        else:
            fragments = [fragments[index] for index in order]
    # Booking timestamps can outlive the economic fills. Independently
    # valid quotes still need to establish the order of this position's exits.
    quotes = [fragment["exit_quote"] for fragment in fragments if "exit_quote" in fragment]
    if ("terminal_fill_order_unproven" not in gaps
            and any(earlier["fill_upper_ms"] >= later["fill_lower_ms"] for earlier, later in pairwise(quotes))):
        gaps.append("exit_fill_order_unproven")
    has_entry = "entry_process_build" in scope
    has_close = all("close_origin_process_build" in fragment for fragment in fragments)
    has_booking = all("booking_process_build" in fragment for fragment in fragments)
    if not has_close and not has_booking:
        gaps.append("close_process_builds" if has_entry else "entry_and_close_process_builds")
    else:
        if not has_entry:
            gaps.append("entry_process_build")
        if not has_close:
            gaps.append("close_origin_process_builds")
        if not has_booking:
            gaps.append("booking_process_builds")
    if any("exit_quote" not in fragment for fragment in fragments):
        gaps.append("exit_spread_and_slippage")
    prefill = journal["binding"]["capsule"]["prefill"]
    observation = dict(entry_id=entry_id, scope=scope, features=fact["features"],
                candidate_time=fact["candidate_time"], label_closed_time=complete["closed_at"].isoformat(),
                decision_lower_ms=prefill["decision_lower_ms"], decision_upper_ms=prefill["decision_upper_ms"],
                feature_receipt_sha256=prefill["receipt"]["receipt_sha256"],
                entry_pair_sha256=sim_availability_facts_digest(journal["entry_facts"]),
                entry_availability_sha256=_receipt_digest(journal["entry_proof"]),
                prefill_binding_availability_sha256=_receipt_digest(journal["binding"]["proof"]),
                feature_availability_sha256=_receipt_digest(journal["feature"]["proof"]),
                entry_notional_usdt=entry_notional,
                label_available_by_ms=journal["available_by_ms"], fragments=fragments,
                 entry_spread_bps=arrival["spread_bps"],
                 entry_arrival_receipt_ms=(arrival.get("arrival_receipt_ms")
                                           if all(key in arrival for key in ("bid", "ask", "mid")) else None),
                 entry_fill_time_ms=fill_ms, entry_shortfall_bps=fill["shortfall_vs_mid_bps"],
                entry_fee_bps=fill["fee_bps"], entry_fee_usdt=entry_fee,
                implied_exit_fees_usdt=math.fsum(row["implied_exit_fee_usdt"] for row in fragments),
                booked_fees_usdt=math.fsum(row["booked_fees_usdt"] for row in fragments),
                booked_modeled_funding_usdt=math.fsum(row["booked_modeled_funding_usdt"] for row in fragments),
                booked_net_usdt=complete["profit"],
                exit_reason=complete["terminal_reason"],
                missing_evidence=tuple(gaps))
    if include_entry_arrival_bbo or include_entry_capacity:
        if arrival.get("side") != {"LONG": "buy", "SHORT": "sell"}.get(scope["direction"]):
            raise ValueError("observed_sim_entry_arrival_side_conflict")
    if include_entry_arrival_bbo:
        observation.update(entry_arrival_bid=arrival.get("bid"), entry_arrival_ask=arrival.get("ask"),
                           entry_base_quantity=entry_quantity)
    if include_entry_capacity:
        observation["entry_capacity"] = _entry_capacity(arrival, fill)
    return observation


def _manifest_inventory(connection, manifest_sha256, budget):
    from trading.candidate_feature_evidence import MAX_FEATURE_EVIDENCE_BYTES

    # This is only a prefilter. A matching fact still needs the original
    # receipt, binding, execution and booking checks in the same transaction.
    # Decode like the journal reader so valid JSON stored as bytes is visible too.
    budget_error = None

    def matches_manifest(raw):
        nonlocal budget_error
        try:
            budget.charge((raw,))
        except EvidenceReadBudgetExceeded as exc:
            budget_error = exc
            connection.interrupt()
            return False
        try:
            return json.loads(raw)["context"]["entry_process_build"]["deploy_manifest_sha256"] == manifest_sha256
        except (KeyError, TypeError, ValueError, RecursionError):
            return False

    connection.create_function("observed_sim_manifest_matches", 1, matches_manifest)
    query = """SELECT t.entry_id
        FROM trades AS t
        WHERE t.bot_name='FUTURES (SIM)' AND t.is_sim=1 AND t.is_futures=1 AND t.is_partial=0
          AND typeof(t.entry_id)='text' AND length(CAST(t.entry_id AS BLOB)) BETWEEN 1 AND 200
          AND EXISTS (
              SELECT 1 FROM candidate_feature_availability AS f WHERE f.entry_id=t.entry_id
              AND CASE
                  WHEN typeof(f.fact_json) IN ('text','blob') AND length(CAST(f.fact_json AS BLOB))<=?
                  THEN observed_sim_manifest_matches(f.fact_json)
                  ELSE 0
              END = 1
          )
        ORDER BY t.id LIMIT ?"""
    try:
        inventory = connection.execute(query, (MAX_FEATURE_EVIDENCE_BYTES, MAX_TERMINAL_ROWS + 1)).fetchall()
    except sqlite3.OperationalError:
        if budget_error is not None:
            raise budget_error from None
        raise
    if budget_error is not None:
        raise budget_error
    return inventory


def _scan_observed_futures_sim(snapshot_root: str | Path, *, as_of: datetime, consume=None,
                               manifest_sha256=None, immutable_snapshot=False, include_entry_arrival_bbo=False,
                               include_entry_capacity=False):
    """Count coverage and optionally collect verified campaigns in the same read snapshot."""
    if not isinstance(as_of, datetime) or as_of.utcoffset() is None:
        raise ValueError("timezone-aware observed SIM cutoff required")
    as_of_ms = as_of.timestamp() * 1000
    try:
        connection = _read_connection(Path(snapshot_root) / "data" / "trading_bot.db", immutable=immutable_snapshot)
    except FileNotFoundError as exc:
        raise ObservedFuturesSimSnapshotUnavailable("observed FUTURES SIM snapshot unavailable") from exc
    except sqlite3.OperationalError as exc:
        code = getattr(exc, "sqlite_errorcode", None)
        if type(code) is int and (code & 0xFF) == sqlite3.SQLITE_CANTOPEN:
            raise ObservedFuturesSimSnapshotUnavailable("observed FUTURES SIM snapshot unavailable") from exc
        raise
    primary_error = None
    budget = None
    try:
        budget = _start_evidence_read_budget(connection)
        connection.execute("BEGIN")
        required = ("trades", "expectancy_candidates", "candidate_feature_availability", "candidate_microstructure",
                    "sim_feature_entry_bindings", "sim_execution_tca", "sim_execution_markouts",
                    "sim_execution_availability", "sim_trade_fragment_availability")
        missing_tables = [table for table in required if not _table_exists(connection, table)]
        inspected = linked = entry_build_linked = origin_build_linked = booking_build_linked = exit_quote_linked = 0
        terminal_rows = None
        inventory_basis = "current_snapshot_terminal_entry_ids"
        evidence = sha256()
        gaps = Counter()
        if not missing_tables:
            # Legacy rows have no qualifying SIM scope. Count them in this
            # snapshot without spending the bounded inventory on their IDs.
            legacy_rows, = connection.execute("""SELECT COUNT(*) FROM trades
                WHERE bot_name='FUTURES' AND is_sim=1 AND is_futures=1 AND is_partial=0""").fetchone()
            if legacy_rows:
                gaps["legacy_terminal_row_scope"] = legacy_rows
            inventory = connection.execute("""SELECT
                CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 200
                     THEN entry_id END
                FROM trades WHERE bot_name='FUTURES (SIM)'
                AND is_sim=1 AND is_futures=1 AND is_partial=0
                ORDER BY id LIMIT ?""", (MAX_TERMINAL_ROWS + 1,)).fetchall()
            terminal_rows = legacy_rows + len(inventory)
            if len(inventory) > MAX_TERMINAL_ROWS:
                if manifest_sha256 is None:
                    raise ObservedFuturesSimInventoryLimit("observed SIM terminal journal row budget exceeded")
                inventory = _manifest_inventory(connection, manifest_sha256, budget)
                if len(inventory) > MAX_TERMINAL_ROWS:
                    raise ObservedFuturesSimInventoryLimit("observed SIM terminal journal row budget exceeded for manifest")
                total, = connection.execute("""SELECT COUNT(*) FROM trades
                    WHERE bot_name='FUTURES (SIM)' AND is_sim=1 AND is_futures=1 AND is_partial=0""").fetchone()
                terminal_rows = legacy_rows + total
                inventory_basis = "current_snapshot_terminal_entry_ids_for_manifest_hint"
                gaps["terminal_rows_without_requested_manifest_hint"] = total - len(inventory)
            entries = set()
            for (entry_id,) in inventory:
                if not entry_id or entry_id != entry_id.strip():
                    gaps["terminal_row_without_valid_entry_id"] += 1
                else:
                    entries.add(entry_id)
            for entry_id in sorted(entries):
                budget.check()
                inspected += 1
                try:
                    observation = read_observed_futures_sim_campaign(connection, entry_id, as_of_ms=as_of_ms,
                        include_entry_arrival_bbo=include_entry_arrival_bbo,
                        **({"include_entry_capacity": True} if include_entry_capacity else {}))
                except FuturesSimJournalUnavailable as exc:
                    gaps[str(exc)] += 1
                    evidence_row = {"entry_id": entry_id, "gap": str(exc)}
                except ValueError as exc:
                    raise ObservedFuturesSimEvidenceConflict(str(exc)) from exc
                else:
                    linked += 1
                    entry_build_linked += "entry_process_build" in observation["scope"]
                    origin_build_linked += all("close_origin_process_build" in fragment
                                               for fragment in observation["fragments"])
                    booking_build_linked += all("booking_process_build" in fragment
                                                for fragment in observation["fragments"])
                    exit_quote_linked += all("exit_quote" in fragment for fragment in observation["fragments"])
                    gaps.update(observation["missing_evidence"])
                    evidence_row = observation
                    if consume is not None:
                        consume(observation)
                evidence.update(json.dumps(evidence_row, sort_keys=True, separators=(",", ":"),
                                           allow_nan=False).encode("utf-8") + b"\n")
        return dict(kind="observed_futures_sim_coverage_v1", as_of=as_of.isoformat(),
                     inventory_basis=inventory_basis, terminal_rows=terminal_rows,
                    inspected=inspected, evidence_sha256=evidence.hexdigest() if inspected else None,
                    linked_booked_campaigns=linked, campaigns_with_entry_build=entry_build_linked,
                    campaigns_with_close_origin_build=origin_build_linked,
                    campaigns_with_booking_build=booking_build_linked,
                    campaigns_with_exit_quotes=exit_quote_linked,
                    fit_qualified=0, missing_tables=missing_tables,
                    gaps=dict(sorted(gaps.items())))
    except sqlite3.OperationalError as exc:
        primary_error = exc
        if (getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT
                and budget is not None and budget.interrupted_by_deadline):
            primary_error = EvidenceReadBudgetExceeded("time")
            raise primary_error from exc
        raise
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        _finish_bounded_read_transaction(connection, primary_error)


def summarize_observed_futures_sim(snapshot_root: str | Path, *, as_of: datetime):
    """Count coverage in an explicitly provided SQLite snapshot without exporting journal rows."""
    return _scan_observed_futures_sim(snapshot_root, as_of=as_of)
