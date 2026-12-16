"""Read-only CROSS SIM slot diagnostics. No replay, training or return estimate."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from hashlib import sha256
import math
from pathlib import Path
import re
import sqlite3

from trading import cross_rebalance_journal as journal
from trading.capture_replay_validation import (
    EvidenceReadBudgetExceeded, _capture_contract_anchor, _evidence_timestamp, _finish_bounded_read_transaction,
    _read_connection, _start_evidence_read_budget, _table_exists,
)
from trading.candidate_microstructure import cross_entry_depth_levels
from trading.cross_rebalance_evidence import risk_scope
from trading.cross_sim_boundary_marks import read_boundary_marks
from trading.cross_sim_exit_depth import _read_exit_depth_evidence, read_exit_depth
from trading.cross_sim_slot_ranking import read_slot_rank
from trading.cross_sim_slot_time import (
    read_slot_availability, read_slot_commit, read_slot_rank_availability, read_slot_schedule,
    read_slot_schedule_availability,
    slot_witness_schema_gap,
)
from trading.cross_slot_returns import validate_slot_basis
from trading.execution_cost_model import validate_execution_cost_pair
from trading.funding_evidence import funding_quality_for_trade
from trading.cross_sim_funding_schedule import booked_funding_in_slot
from trading.funding_forward_corpus import _one
from trading.sim_evidence_availability import read_sim_availability_facts, validate_sim_availability_proof
from trading.sim_trade_fragment_availability import SimFragmentsUnavailable, read_booked_sim_fragments
from trading.xsec_signal import retention_buffer3_book


def _retention_selection_effect(plan, ranking):
    """Compare target membership from the same actual pre-rebalance book."""
    prior = {leg["base"]: 1.0 if leg["side"] == "LONG" else -1.0
             for leg in plan["retained"] + plan["closes"]}
    actual = plan["book"]
    target = retention_buffer3_book(
        [symbol for symbol, _ in ranking.ordered], prior, plan["params"]["k_per_side"], actual["exposure_mult"])
    if (len(target.longs) != len(actual["longs"]) or len(target.shorts) != len(actual["shorts"])
            or set(target.longs) & set(target.shorts)):
        return None
    effects = {}
    baseline_actions, variant_actions = set(), set()
    for side, key, sign in (("LONG", "longs", 1.0), ("SHORT", "shorts", -1.0)):
        before = {symbol for symbol, weight in prior.items() if weight == sign}
        baseline, variant = set(actual[key]), set(getattr(target, key))
        effects[side] = dict(baseline_kept=len(baseline & before), variant_kept=len(variant & before),
                             baseline_new_targets=len(baseline - before), variant_new_targets=len(variant - before),
                             variant_added_targets=len(variant - baseline), variant_removed_targets=len(baseline - variant))
        for action_set, members in ((baseline_actions, baseline), (variant_actions, variant)):
            action_set.update(("entry", side, symbol) for symbol in members - before)
            action_set.update(("exit", side, symbol) for symbol in before - members)
    return effects, baseline_actions, variant_actions


def _frozen_boundary_marks(witness, cadence, operation, receipt):
    if witness is None:
        return None, "missing_frozen_boundary_observation"
    if (witness.revision != operation["revision"] or witness.journal_sha256 != receipt[2]
            or witness.cadence_artifact_sha256 != cadence.record_sha256
            or witness.observed_by_ms != cadence.observed_by_ms or witness.boundary_ms != cadence.bounds[0]):
        return None, "frozen_boundary_observation_commit_mismatch"
    plan = operation["plan"]
    carried = {leg["entry_id"]: leg["base"] for leg in plan["retained"] + plan["closes"]}
    for entry, mark in witness.marks_by_entry.items():
        if entry not in carried or mark["requested_after_ms"] > receipt[0] or mark["observed_by_ms"] > receipt[1]:
            return None, "frozen_boundary_mark_not_bound_to_commit"
        base = carried[entry]
        prices = plan["signal_prices"].get(base)
        if prices is not None and (not prices or prices[-1] != mark["price"]
                                   or plan["symbol_map"].get(base) != mark["symbol"]):
            return None, "frozen_boundary_mark_signal_mismatch"
    return dict(marks_by_entry=witness.marks_by_entry, record_sha256=witness.record_sha256), None


def _slots(connection, scope, *, cutoff, time_schema_gap, availability_schema_gap, rank_schema_gap,
           rank_availability_schema_gap, schedule_schema_gap, schedule_availability_schema_gap,
           frozen_slot_observations=None, frozen_rank_observations=None, frozen_boundary_observations=None,
           retain_slot_decisions=False):
    """Use journal order within a slot. A top-up extends the original basket."""
    ids = connection.execute("""SELECT CASE WHEN length(CAST(operation_id AS BLOB))=32
        THEN operation_id END FROM main.cross_rebalance_operations
        WHERE scope=? ORDER BY rowid LIMIT 10001""", (scope,)).fetchall()
    if len(ids) > 10000:
        raise ValueError("CROSS operation inventory exceeds read budget")
    slots, owners = {}, {}
    for (identity,) in ids:
        op = journal.read_operation(connection, identity)
        if not op or op["scope"] != scope:
            raise ValueError("CROSS operation scope conflict")
        if op["phase"] == "UNCHANGED":
            continue
        slot = journal._risk(op["target_risk"])["slot"]
        group = slots.setdefault(slot, dict(target=None, before_risk=None, basis={}, entries={}, ranks={}, retained={}, closes={},
                                            retention_commit=None, boundary_marks=None, boundary_strategy=None,
                                            boundary_operations_v3=True, boundary_rank_required=False, decision=None,
                                            schedule=None, schedule_gap="missing_original_rebalance",
                                            schedule_availability_gap=None, schedule_available_by=None,
                                            topups=0, gaps=set(), commit_bounds=[], commit_gaps=set(),
                                            availability=[], availability_gaps=set(),
                                            universe_counts=[], universe_rank_gaps=set(), rank_strategies=set(),
                                            universe_rank_availability=[], universe_rank_availability_gaps=set()))
        gaps = group["gaps"]
        if op["phase"] == "SUPERSEDED":
            # A protective close can supersede a partially applied top-up.
            # The previous committed basis omits its already opened legs.
            group["topups"] += 1
            gaps.add("superseded_topup_attribution_required")
            continue
        if op["phase"] != "COMMITTED":
            gaps.add("unfinished_operation")
            continue
        plan = op["plan"]
        if plan["version"] != 3 or plan["sim_retention"].get("receipt_floor_required") is not True:
            group["boundary_operations_v3"] = False
        if plan["version"] == 3:
            group["rank_strategies"].add(plan["sim_retention"]["strategy"])
        progress = journal._progress(op["progress_json"])
        completion = progress["legs"].get("completion:" + op["owner_nonce"])
        if (plan["version"] not in (2, 3) or progress["unknown_seen"]
                or type(completion) is not dict
                or set(completion) != {"claims_sha256", "state_sha256"}
                or any(type(v) is not str or not re.fullmatch("[a-f0-9]{64}", v)
                       for v in completion.values())):
            gaps.add("unverified_completion")
            continue
        raw = progress["legs"].get("slot_return_basis_v2")
        if raw is None:
            gaps.add("missing_slot_basis")
            continue
        basis = validate_slot_basis(raw)
        try:
            receipt = read_slot_commit(connection, op) if time_schema_gap is None else None
            if receipt is None:
                group["commit_gaps"].add(time_schema_gap or "missing_slot_commit_witness")
            else:
                group["commit_bounds"].append(receipt[:2])
        except (ValueError, TypeError, OverflowError):
            receipt = None
            group["commit_gaps"].add("invalid_slot_commit_witness")
        if receipt is not None:
            try:
                by = read_slot_availability(connection, identity, receipt) if availability_schema_gap is None else None
                if by is None:
                    group["availability_gaps"].add(availability_schema_gap or "missing_slot_availability_witness")
                else:
                    group["availability"].append(by)
            except (ValueError, TypeError, OverflowError):
                group["availability_gaps"].add("invalid_slot_availability_witness")
        else:
            group["availability_gaps"].add("slot_commit_witness_unavailable")
        if plan["book"]["exposure_mult"] > 0:
            ranking = None
            rank_observed_by = None
            try:
                if rank_schema_gap is None and receipt is not None:
                    ranking = read_slot_rank(connection, op, receipt)
                if ranking is None:
                    group["universe_rank_gaps"].add(rank_schema_gap or "missing_original_ranking")
                else:
                    group["universe_counts"].append(len(ranking.ordered))
                    group["rank_strategies"].add(ranking.strategy)
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                group["universe_rank_gaps"].add("invalid_original_ranking")
            if ranking is not None:
                try:
                    by = (read_slot_rank_availability(connection, identity, receipt, ranking)
                          if rank_availability_schema_gap is None else None)
                    if by is None:
                        group["universe_rank_availability_gaps"].add(
                            rank_availability_schema_gap or "missing_ranking_availability_witness")
                    else:
                        group["universe_rank_availability"].append(by)
                        rank_observed_by = by
                except (ValueError, TypeError, OverflowError):
                    group["universe_rank_availability_gaps"].add("invalid_ranking_availability_witness")
            else:
                group["universe_rank_availability_gaps"].add("original_ranking_unavailable")
            if retain_slot_decisions and plan["kind"] == "rebalance" and ranking is not None:
                group["decision"] = dict(strategy=ranking.strategy, ranked=ranking.ordered,
                                          universe_count=ranking.input_count, params=plan["params"],
                                          rank_receipt_sha256=ranking.digest, rank_observed_by_ms=rank_observed_by,
                                          rank_process_build=ranking.process_build)
            if (plan["kind"] == "rebalance" and ranking is not None and ranking.strategy == "baseline"
                    and rank_observed_by is not None and rank_observed_by <= cutoff):
                group["retention_effect"] = _retention_selection_effect(plan, ranking)
                group["retention_original_actions"] = {
                    (kind, leg["side"], leg["base"]): leg
                    for kind, legs in (("entry", plan["entries"]), ("exit", plan["closes"]))
                    for leg in legs
                }
        if plan["kind"] == "rebalance":
            if group["target"] is not None or journal._risk(op["before_risk"])["slot"] >= slot:
                gaps.add("ambiguous_rebalance")
            group["target"] = op["target_risk"]
            group["before_risk"] = op["before_risk"]
            group["closes"] = {leg["entry_id"]: leg for leg in plan["closes"]}
            if plan["version"] == 3 and plan["sim_retention"].get("receipt_floor_required") is True:
                group["boundary_strategy"] = plan["sim_retention"]["strategy"]
                group["boundary_rank_required"] = plan["book"]["exposure_mult"] > 0
            group["retention_commit"] = receipt[:2] if receipt is not None else None
            group["schedule_gap"] = schedule_schema_gap or "missing_slot_commit_witness"
            if schedule_schema_gap is None and receipt is not None:
                try:
                    group["schedule"] = read_slot_schedule(connection, op, receipt)
                    group["schedule_gap"] = None if group["schedule"] is not None else "missing_slot_schedule_witness"
                except (ValueError, KeyError, TypeError, OverflowError):
                    group["schedule_gap"] = "invalid_slot_schedule_witness"
            if group["schedule"] is not None:
                try:
                    by = (read_slot_schedule_availability(connection, identity, receipt, group["schedule"])
                          if schedule_availability_schema_gap is None else None)
                    if by is None:
                        group["schedule_availability_gap"] = (schedule_availability_schema_gap
                                                               or "missing_slot_schedule_availability_witness")
                    elif by > cutoff:
                        group["schedule_availability_gap"] = "slot_schedule_not_observed_by_cutoff"
                    else:
                        group["schedule_available_by"] = by
                        group["boundary_commit_sha256"] = receipt[2]
                        group["boundary_marks"] = read_boundary_marks(op, receipt, group["schedule"], by, cutoff)
                except (ValueError, KeyError, TypeError, OverflowError):
                    group["schedule_availability_gap"] = "invalid_slot_schedule_availability_witness"
            if frozen_slot_observations is not None:
                observed = frozen_slot_observations.get(identity)
                if observed is None:
                    group["schedule_gap"] = "missing_frozen_slot_observation"
                elif (observed.slot != slot or observed.revision != op["revision"] or observed.commit != receipt
                      or journal._risk(op["before_risk"])["slot"] >= slot):
                    group["schedule_gap"] = "frozen_slot_observation_commit_mismatch"
                elif observed.observed_by_ms > cutoff:
                    group["schedule_gap"] = "frozen_slot_observation_after_cutoff"
                else:
                    group["schedule"] = observed.bounds
                    group["schedule_gap"] = None
                    group["frozen_schedule_available_by"] = observed.observed_by_ms
                    if frozen_boundary_observations is not None:
                        group["frozen_boundary"], group["frozen_boundary_gap"] = _frozen_boundary_marks(
                            frozen_boundary_observations.get(identity), observed, op, receipt)
                    if frozen_rank_observations is not None:
                        witness = frozen_rank_observations.get(identity)
                        decision = group["decision"]
                        if witness is None:
                            group["frozen_rank_gap"] = "missing_frozen_rank_observation"
                        elif (witness.revision != op["revision"] or witness.journal_sha256 != receipt[2]
                                or witness.cadence_artifact_sha256 != observed.record_sha256
                                or witness.observed_by_ms != observed.observed_by_ms):
                            group["frozen_rank_gap"] = "frozen_rank_observation_commit_mismatch"
                        elif (decision is None or decision["rank_process_build"] is not None
                                or decision["rank_receipt_sha256"] != witness.rank_sha256):
                            group["frozen_rank_gap"] = "frozen_rank_observation_native_rank_mismatch"
                        elif decision["rank_observed_by_ms"] is None or decision["rank_observed_by_ms"] > cutoff:
                            group["frozen_rank_gap"] = "frozen_rank_observation_native_ack_unavailable"
                        else:
                            group["frozen_rank"] = dict(record_sha256=witness.record_sha256,
                                available_by_ms=max(witness.observed_by_ms, decision["rank_observed_by_ms"]))
            for leg in plan["retained"]:
                key = leg["entry_id"]
                mark = basis.get(key)
                if (not mark or mark[:2] != [leg["base"], leg["side"]]
                        or mark[4] != leg["buy_time"] or key in group["retained"]):
                    gaps.add("retained_generation_conflict")
                group["retained"][key] = leg
        else:
            group["topups"] += 1
            if group["target"] != op["target_risk"]:
                gaps.add("unbound_topup")
            if any(basis.get(key) != mark for key, mark in group["basis"].items()):
                gaps.add("changed_slot_basis")
        ranks = {base: (position, len(selected))
                 for selected in (plan["book"]["longs"], plan["book"]["shorts"])
                 for position, base in enumerate(selected, 1)}
        for leg in plan["entries"]:
            key = leg["entry_id"]
            if key in owners:
                raise ValueError("reused CROSS entry generation")
            owners[key] = (slot, leg, basis.get(key), receipt[:2] if receipt is not None else None)
            if key not in basis or basis[key][:2] != [leg["base"], leg["side"]]:
                gaps.add("planned_entry_not_in_basis")
            group["entries"][key] = leg
            group["ranks"][key] = ranks[leg["base"]]
        if set(basis) != group["retained"].keys() | group["entries"].keys():
            gaps.add("slot_membership_conflict")
        group["basis"] = basis
    return slots, owners


def _booked_second(stamp):
    dt = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    return int(dt.timestamp()) * 1000


def _retained_generation(connection, venue, slot, leg, mark, retained_bounds, owners, original_gaps,
                         booked, cutoff, *, has_exit_depth):
    """Check original membership and remaining margin using booked time intervals."""
    key = leg["entry_id"]
    owner = owners.get(key)
    if owner is None or owner[0] >= slot or original_gaps[owner[0]]:
        return "missing_prior_entry_generation"
    _, original_leg, original_mark, original_bounds = owner
    if (original_mark is None or mark is None or original_leg["side"] != leg["side"]
            or original_leg["base"] != leg["base"]
            or original_mark[:2] != mark[:2] or not original_mark[4] == mark[4] == leg["buy_time"]):
        return "retained_entry_generation_conflict"
    if not original_bounds or not retained_bounds or retained_bounds[1] > cutoff:
        return "retention_commit_time_unavailable"
    if original_bounds[1] >= retained_bounds[0]:
        return "retention_commit_intervals_overlap"
    if _booked_second(leg["buy_time"]) > original_bounds[1]:
        return "retained_opening_after_origin_commit"
    rows, fragments, complete = booked(key)
    if max(fragment["available_by_ms"] for fragment in fragments) > cutoff:
        return "retained_booking_not_available_by_cutoff"
    price, leverage = rows[0]["buy_price"], rows[0]["leverage"]
    if (price <= 0 or leverage <= 0 or any(row["symbol"] != leg["base"]
            or row["position_type"] != leg["side"] or row["buy_time"] != leg["buy_time"]
            or row["buy_price"] != price or row["leverage"] != leverage for row in rows)):
        return "retained_entry_generation_conflict"
    if not math.isclose(math.fsum(row["invested_usdt"] for row in rows) * leverage,
                        original_mark[3], rel_tol=1e-9):
        return "retained_original_margin_conflict"
    remaining = []
    lower, upper = retained_bounds
    entry_fill = None
    for row, fragment in zip(rows, fragments, strict=True):
        sold = _booked_second(row["sell_time"])
        if sold > upper:
            remaining.append(row["invested_usdt"])
        elif sold + 1000 > lower:
            if not has_exit_depth or not row["is_partial"]:
                return "retained_exit_time_ambiguous"
            if entry_fill is None:
                _, _, entry_fill = _entry_cost(
                    connection, venue, original_leg, rows, original_mark[3], complete["opened_at"], cutoff)
                if entry_fill is None or entry_fill["fill_time_ms"] > original_bounds[0]:
                    return "retained_exit_time_ambiguous"
            depth, _ = _read_exit_depth_evidence(connection, row, fragment, venue, entry_fill)
            if depth is None:
                return "retained_exit_time_ambiguous"
            filled = depth[1]["observation"]["filled_ms"]
            if filled <= original_bounds[1] or lower <= filled <= upper:
                return "retained_exit_time_ambiguous"
            if filled > upper:
                remaining.append(row["invested_usdt"])
        elif not row["is_partial"]:
            return "retained_generation_already_closed"
    margin = math.fsum(remaining)
    if (margin <= 0 or not math.isclose(margin, leg["margin"], rel_tol=1e-9)
            or not math.isclose(margin * leverage, mark[3], rel_tol=1e-9)
            or not math.isclose(margin * leverage / price, leg["amount"], rel_tol=1e-9)):
        return "retained_remaining_margin_conflict"
    return None


def _entry_depth_participation(arrival, fill):
    if "visible_cross_entry_depth_levels_contracts" not in arrival:
        return None
    from trading.execution_quality import depth_vwap

    try:
        side = arrival["side"]
        levels = cross_entry_depth_levels(arrival["visible_cross_entry_depth_levels_contracts"], side)
        source, received, filled = arrival["exchange_time_ms"], arrival["arrival_receipt_ms"], fill["fill_time_ms"]
        if not 0 < source <= received <= filled <= source + 3000 or filled - received > 1000:
            return None
        if levels[0][0] != arrival["ask" if side == "buy" else "bid"]:
            return None
        estimate = depth_vwap(levels, amount=arrival["amount"], side=side)
        if (not math.isclose(estimate.coverage, 1., rel_tol=1e-12) or estimate.vwap is None
                or not math.isclose(estimate.vwap, fill["average_fill_price"], rel_tol=1e-9)):
            return None
        return estimate.requested_amount / math.fsum(level[1] for level in levels)
    except (KeyError, TypeError, ValueError, ArithmeticError):
        return None


def _entry_cost(connection, venue, leg, rows, weight, opened, cutoff, *, include_quote_lower=False):
    key = leg["entry_id"]
    proof = _one(connection, "SELECT * FROM sim_execution_availability "
                 "WHERE entry_id=? AND fact_key='entry_pair'", (key,))
    if not proof or proof["state"] == "PENDING":
        return None, "missing_entry_commit_availability", None
    facts = read_sim_availability_facts(connection, key, "entry_pair")
    reason = validate_sim_availability_proof(proof, facts, cutoff_ms=cutoff)
    if reason:
        return None, reason, None
    arrival, fill = (row["payload"] for row in facts["stages"])
    anchor = _capture_contract_anchor(arrival, fill)
    if anchor is None or "fill_time_ms" not in fill:
        return None, "missing_exact_entry_clock", None
    validate_execution_cost_pair(arrival, fill)
    price = rows[0]["buy_price"]
    expected = dict(bot_name="CROSS", mode="SIM", venue=venue, market_type="swap")
    if (facts["capture_scope"] != expected or facts["candidate"]["symbol"] != leg["base"]
            or facts["arrival_book"]["symbol"] != leg["symbol"]
            or any(_evidence_timestamp(stage["measured_at"]) != anchor for stage in facts["stages"])
            or any(p.get("research_simulated") is not True for p in (arrival, fill))
            or arrival["side"] != ("buy" if leg["side"] == "LONG" else "sell")
            or not 0 <= arrival["arrival_receipt_ms"] - arrival["exchange_time_ms"] <= 30000
            or not 0 <= fill["fill_time_ms"] - opened.timestamp() * 1000 < 1000
            or not math.isclose(arrival["depth_coverage"], 1., rel_tol=1e-12)
            or not math.isclose(arrival["notional_usdt"], weight, rel_tol=1e-9)
            or not math.isclose(fill["average_fill_price"], price, rel_tol=1e-9)
            or not math.isclose(arrival["expected_vwap"], price, rel_tol=1e-9)
            or any(item["symbol"] != leg["symbol"] or item["side"] != arrival["side"]
                   or item["reference_price"] != price for item in facts["scheduled_markouts"])
            or any(row["fees_usdt"] + 1e-9 < row["invested_usdt"] * row["leverage"] * fill["fee_bps"] / 10000
                   for row in rows)):
        return None, "entry_execution_conflict", None
    # Touch slippage is already included in the shortfall against mid.
    if include_quote_lower:
        fill = dict(fill, quote_lower_ms=arrival["exchange_time_ms"], entry_pair_available_by_ms=proof["available_by_ms"],
                    entry_depth_participation=_entry_depth_participation(arrival, fill),
                    entry_quote_reference=_fill_quote_reference(
                        weight / fill["average_fill_price"], fill["average_fill_price"],
                        arrival["bid"], arrival["ask"], side=arrival["side"]))
    return dict(spread=arrival["spread_bps"], slippage_vs_touch=fill["shortfall_vs_touch_bps"],
                shortfall_vs_mid=fill["shortfall_vs_mid_bps"], fee=fill["fee_bps"]), None, fill


@dataclass(frozen=True)
class _Leg:
    reason: str
    partials: int
    funding: Counter
    entry: dict | None
    entry_gap: str | None
    exit: dict | None
    exit_gap: str | None
    exit_build: dict | None
    feature_schema: int | None
    entry_build: dict | None
    booking_build: dict | None
    build_gaps: frozenset
    selected_rank: int | None
    rank_gap: str | None
    terminal_exit: dict | None
    terminal_exit_gap: str | None
    entry_filled_ms: int | None


def _entry_features(connection, venue, leg, fill, cutoff, expected_rank):
    from core.database import read_candidate_feature_evidence, read_sim_feature_entry_binding

    evidence = read_sim_feature_entry_binding(connection, leg["entry_id"], cutoff_ms=cutoff)
    if evidence is None:
        return None, None, None, "missing_prefill_binding", None
    # This reader also verifies the candidate, original feature vector, FirstACK,
    # decision interval, fill identity and entry-pair digest in this transaction.
    capsule = evidence["capsule"]
    prefill = capsule["prefill"]
    receipt = prefill["receipt"]
    context = receipt["context"]
    if (context["schema_version"] != 4 or context["bot_name"] != "CROSS"
            or context["venue"] != venue or context["symbol"] != leg["base"]
            or context["venue_symbol"] != leg["symbol"] or context["direction"] != leg["side"]
            or capsule["fill_time_ms"] != fill["fill_time_ms"]
            or receipt["available_by_ms"] > cutoff or prefill["decision_upper_ms"] > cutoff
            or prefill["decision_lower_ms"] > capsule["fill_time_ms"]):
        raise ValueError("inconsistent CROSS prefill observation")
    schema = receipt["feature_schema_version"]
    build = context["entry_process_build"]
    if schema != 2:
        return schema, build, None, "prefill_schema_without_rank", None
    candidate = read_candidate_feature_evidence(connection, leg["entry_id"])
    if candidate is None or candidate["receipt"] != receipt:
        raise ValueError("CROSS ranking requires the bound candidate")
    features = candidate["fact"]["features"]
    if (features["rank_position"], features["rank_count"]) != expected_rank:
        return schema, build, None, "prefill_rank_differs_from_plan", None
    return schema, build, expected_rank[0], None, evidence["proof"]["available_by_ms"]


def _booked_price_pnl(row):
    sign = 1 if row["position_type"] == "LONG" else -1
    return sign * row["invested_usdt"] * row["leverage"] * (row["sell_price"] / row["buy_price"] - 1)


def _read_slot_bookings(connection, leg, mark, cutoff):
    rows, fragments, _, complete = read_booked_sim_fragments(connection, leg["entry_id"], bot_name="CROSS")
    if max(part["available_by_ms"] for part in fragments) > cutoff:
        raise SimFragmentsUnavailable("late_fragment")
    base, side, _, weight, opened = mark
    price = rows[0]["buy_price"]
    if (any(row["symbol"] != base or row["buy_time"] != opened or row["position_type"] != side
            or row["buy_price"] != price or row["leverage"] != rows[0]["leverage"] for row in rows)
            or not math.isclose(complete["invested"] * rows[0]["leverage"], weight, rel_tol=1e-9)):
        raise ValueError("CROSS booked position differs from committed slot")
    qualities = Counter()
    for row in rows:
        qualities[funding_quality_for_trade(
            row["funding_evidence_json"], bot_name="CROSS", mode_is_sim=True, is_futures=True,
            is_partial=bool(row["is_partial"]), **{name: row[name] for name in (
                "symbol", "entry_id", "buy_time", "sell_time", "exchange_order_id", "funding_paid")})] += 1
        if not all(type(row[name]) in (int, float) and math.isfinite(row[name]) and row[name] > 0
                   for name in ("buy_price", "sell_price", "leverage")) or row["fees_usdt"] < 0:
            raise ValueError("invalid CROSS financials")
        gross = _booked_price_pnl(row)
        # The inherited partial TP rounds to cents. CROSS terminal bookings
        # retain four decimals. Never apply partial tolerance to the terminal.
        precision = 2 if row["is_partial"] else 4
        if not math.isclose(row["profit_usdt"], gross - row["fees_usdt"] - row["funding_paid"],
                            rel_tol=0., abs_tol=.5 * 10 ** -precision + 1e-9):
            raise ValueError("CROSS booking arithmetic conflict")
    return rows, fragments, complete, qualities


def _combine_fragment_builds(pins, missing):
    if not pins or any(pin is None for pin in pins):
        return None, missing
    identity = (pins[0]["deploy_build_id"], pins[0]["deploy_manifest_sha256"])
    roles = {}
    for pin in pins:
        if (pin["deploy_build_id"], pin["deploy_manifest_sha256"]) != identity:
            return None, "mixed_execution_builds"
        for role, digest in pin["loaded_roles"].items():
            if roles.setdefault(role, digest) != digest:
                return None, "conflicting_execution_roles"
    return dict(deploy_build_id=identity[0], deploy_manifest_sha256=identity[1], loaded_roles=roles), None


def _inspect_leg(connection, venue, leg, mark, cutoff, optional, expected_rank):
    rows, fragments, complete, qualities = _read_slot_bookings(connection, leg, mark, cutoff)
    weight = mark[3]
    costs, gap, fill = _entry_cost(connection, venue, leg, rows, weight, complete["opened_at"], cutoff)
    exit_cost = exit_gap = build = None
    terminal_exit = terminal_exit_gap = None
    schema = entry_build = booking = None
    rank = None
    rank_gap = "missing_prefill_binding"
    build_gaps = set()
    if not gap:
        try:
            if {"candidate_feature_availability", "sim_feature_entry_bindings"} <= optional:
                schema, entry_build, rank, rank_gap, _ = _entry_features(connection, venue, leg, fill, cutoff, expected_rank)
            if not entry_build:
                build_gaps.add("missing_prefill_binding")
        except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
            build_gaps.add("invalid_prefill_binding")
            rank_gap = "invalid_prefill_binding"
        if "sim_cross_exit_depth" in optional:
            depth = [_read_exit_depth_evidence(connection, row, fragment, venue, fill,
                                               follows_partial=not row["is_partial"] and len(rows) > 1)
                     for row, fragment in zip(rows, fragments, strict=True)]
        else:
            depth = [(None, "missing_exit_depth")] * len(rows)
        terminal, terminal_exit_gap = depth[-1]
        if terminal is not None:
            terminal_exit = terminal[0]
        exit_gap = terminal_exit_gap
        for evidence, reason in depth[:-1]:
            if evidence is None:
                exit_gap = "partial_exit_depth_required" if reason == "missing_exit_depth" else reason
                break
        if exit_gap is None:
            measured = [evidence for evidence, _ in depth]
            observations = [proof["observation"] for _, proof in measured]
            fill_times = [quote["filled_ms"] for quote in observations]
            if any(first >= second for first, second in zip(fill_times, fill_times[1:])):
                exit_gap = "exit_fill_order_unproven"
            else:
                exit_cost = terminal_exit
                if len(measured) > 1:
                    notionals = [quote["amount"] * quote["price"] for quote in observations]
                    total = math.fsum(notionals)
                    weights = [notional / total for notional in notionals]
                    exit_cost = {name: math.fsum(measure[name] * weight
                                                for (measure, _), weight in zip(measured, weights, strict=True))
                                 for name in terminal_exit}
                build, build_gap = _combine_fragment_builds(
                    [proof["process_build"] for _, proof in measured], "missing_exit_origin_build")
                if build_gap:
                    build_gaps.add(build_gap)
        if exit_gap:
            build_gaps.add("incomplete_exit_execution")
        from trading.futures_sim_close_build import read_cross_sim_booking

        try:
            if "sim_trade_fragment_build" in optional:
                booking, booking_gap = _combine_fragment_builds([
                    read_cross_sim_booking(connection, fragment, is_partial=bool(row["is_partial"]))
                    for row, fragment in zip(rows, fragments, strict=True)
                ], "missing_booking_build")
                if booking_gap:
                    build_gaps.add(booking_gap)
            else:
                build_gaps.add("missing_booking_build")
        except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
            build_gaps.add("invalid_booking_build")
    return _Leg(complete["terminal_reason"], len(rows) - 1, qualities, costs, gap, exit_cost, exit_gap,
                build, schema, entry_build, booking, frozenset(build_gaps), rank, rank_gap,
                 terminal_exit, terminal_exit_gap, None if gap else fill["fill_time_ms"])


def _retention_cost_reference(connection, venue, slot, kind, leg, group, owners, original_gaps,
                              cutoff, optional):
    """Look up an exact original action. Never price a hypothetical order."""
    owner = owners.get(leg["entry_id"])
    if owner is None or original_gaps[owner[0]] or ((owner[0] == slot) != (kind == "entry")):
        return None, "original_generation_unbound"
    original_slot, origin, mark, original_bounds = owner
    if (original_slot > slot or mark is None or origin["base"] != leg["base"]
            or origin["side"] != leg["side"]):
        return None, "original_generation_conflict"
    rows, fragments, complete, _ = _read_slot_bookings(connection, origin, mark, cutoff)
    entry_costs, gap, fill = _entry_cost(connection, venue, origin, rows, mark[3], complete["opened_at"], cutoff)
    if gap:
        return entry_costs, gap
    if original_bounds is None or fill["fill_time_ms"] > original_bounds[1]:
        return None, "entry_fill_not_bound_to_original_commit"
    schedule = group["schedule"]
    if kind == "entry":
        if schedule is not None and not schedule[0] <= fill["fill_time_ms"] < schedule[1]:
            return None, "entry_fill_outside_original_slot"
        return entry_costs, None
    terminal = rows[-1]
    bounds = group["retention_commit"]
    if (bounds is None or terminal["reason"] != "Cross rebalance-out"
            or terminal["buy_time"] != leg["buy_time"]
            or not math.isclose(terminal["invested_usdt"], leg["margin"], rel_tol=1e-9)
            or not math.isclose(terminal["invested_usdt"] * terminal["leverage"] / terminal["buy_price"],
                                leg["amount"], rel_tol=1e-9)
            or _booked_second(terminal["sell_time"]) > bounds[1]):
        return None, "original_close_not_bound_to_rebalance"
    if "sim_cross_exit_depth" not in optional:
        return None, "missing_exit_depth"
    observed, gap = read_exit_depth(connection, terminal, fragments[-1], venue, fill,
                                    follows_partial=len(rows) > 1, maximum_filled_ms=bounds[1],
                                    slot_window=schedule)
    return observed[0] if observed is not None else None, gap


def _overlapping_schedules(groups, *, require_availability=False):
    """Use only schedules with their own cutoff witness for baseline comparisons."""
    schedules = sorted((*group["schedule"], slot) for slot, group in groups.items()
                       if group["schedule"] is not None and not group["schedule_gap"]
                       and (not require_availability or not group["schedule_availability_gap"]))
    overlaps = set()
    latest_end = None
    for start, end, slot in schedules:
        if latest_end is not None and start < latest_end[0]:
            overlaps.update((slot, latest_end[1]))
        if latest_end is None or end > latest_end[0]:
            latest_end = (end, slot)
    return overlaps


def _execution_builds(results):
    failures = set()
    identities, loaded_roles = set(), {}
    for result in results:
        failures.update(result.build_gaps)
        for pin in (result.entry_build, result.exit_build, result.booking_build):
            if not pin:
                continue
            identities.add((pin["deploy_build_id"], pin["deploy_manifest_sha256"]))
            for role, digest in pin["loaded_roles"].items():
                if loaded_roles.setdefault(role, digest) != digest:
                    failures.add("conflicting_execution_roles")
    if len(identities) > 1:
        failures.add("mixed_execution_builds")
    return failures, identities, loaded_roles


def _comparison_slot_gaps(group, original_gaps, overlaps, cutoff, *, expected_strategy="baseline", require_ranking=True):
    gaps = set()
    if group.get("rank_strategies", set()) - {expected_strategy}:
        gaps.add("nonbaseline_ranking_strategy")
    if (original_gaps or group["commit_gaps"] or group["availability_gaps"]
            or not group["commit_bounds"] or len(group["availability"]) != len(group["commit_bounds"])
            or any(upper > cutoff for _, upper in group["commit_bounds"])
            or any(by > cutoff for by in group["availability"])):
        gaps.add("original_slot_or_ranking_ack_missing")
    if require_ranking and (not group["universe_counts"] or group["universe_rank_gaps"]
            or group["universe_rank_availability_gaps"]
            or len(group["universe_rank_availability"]) != len(group["universe_counts"])
            or any(by > cutoff for by in group["universe_rank_availability"])):
        gaps.add("original_slot_or_ranking_ack_missing")
    if group["schedule_availability_gap"]:
        gaps.add(group["schedule_availability_gap"])
    if overlaps:
        gaps.add("overlapping_original_slot_schedules")
    if group["schedule"] is None or group["schedule_gap"]:
        gaps.add(group["schedule_gap"] or "slot_schedule_not_bound_by_cutoff")
    else:
        start, end = group["schedule"]
        if any(not start <= lower <= upper < end for lower, upper in group["commit_bounds"]):
            gaps.add("operation_commit_outside_original_slot")
    return gaps


@dataclass(frozen=True)
class _SlotAction:
    side: str
    fee: float
    costs: dict | None = None
    notional: float | None = None
    price_pnl: float | None = None
    reason: str | None = None


def _booked_slot_actions(connection, venue, slot, group, owners, original_gaps, cutoff, optional):
    """Attribute proven execution actions, never whole-generation P&L, to one UTC slot."""
    start, end = group["schedule"]
    actions, gaps, bookings = {}, Counter(), {}
    participants = group["retained"] | group["entries"] | group["closes"]
    for key, member in participants.items():
        is_close = key in group["closes"]
        if is_close and (key in group["retained"] or key in group["entries"]):
            gaps["close_conflicts_with_committed_membership"] += 1
            continue
        owner = owners.get(key)
        if owner is None or original_gaps[owner[0]]:
            gaps["missing_action_origin"] += 1
            continue
        original_slot, origin, mark, opening_commit = owner
        try:
            if (original_slot > slot or (is_close and original_slot == slot)
                    or any(origin[field] != member[field] for field in ("base", "side"))):
                raise ValueError("action generation differs")
            rows, fragments, complete, _ = _read_slot_bookings(connection, origin, mark, cutoff)
            bookings[key] = (origin["side"], rows, fragments[-1]["trade_id"])
            terminal = rows[-1]
            # The terminal-depth reader permits less than a one-second delta
            # in either direction from the booked second.
            terminal_second = _booked_second(terminal["sell_time"])
            terminal_possible = start < terminal_second + 1000 and terminal_second - 1000 < end
            partials = [(row, fragment, _booked_second(row["sell_time"]))
                        for row, fragment in zip(rows[:-1], fragments[:-1], strict=True)]
            partials = [(row, fragment, second) for row, fragment, second in partials
                        if start <= second < end]
            gaps["partial_exit_depth_required"] += len(partials)
            if original_slot != slot and not partials and not terminal_possible and not is_close:
                continue
            entry, gap, fill = _entry_cost(connection, venue, origin, rows, mark[3], complete["opened_at"], cutoff)
            if gap:
                gaps[gap] += 1
                continue
            if opening_commit is None or fill["fill_time_ms"] > opening_commit[0]:
                gaps["entry_fill_not_bound_to_original_commit"] += 1
                continue
            side = origin["side"]
            if original_slot == slot:
                if start <= fill["fill_time_ms"] < end:
                    actions[("opening", key)] = _SlotAction(side, entry["fee"] * mark[3] / 10000, entry, mark[3])
                else:
                    gaps["entry_fill_outside_original_slot"] += 1
            commit = opening_commit if original_slot == slot else group["retention_commit"]
            lower = opening_commit[1] if is_close else (commit[1] if commit else None)
            matches_close_plan = is_close and (
                terminal["reason"] == "Cross rebalance-out"
                and terminal["buy_time"] == member["buy_time"]
                and math.isclose(terminal["invested_usdt"], member["margin"], rel_tol=1e-9)
            )
            terminal_depth, terminal_gap = None, "missing_exit_depth"
            if terminal_possible and "sim_cross_exit_depth" in optional:
                terminal_depth, terminal_gap = _read_exit_depth_evidence(
                    connection, terminal, fragments[-1], venue, fill, follows_partial=len(rows) > 1)
            rotation_boundary = None
            rotation_fill = None
            if matches_close_plan and commit is not None:
                if terminal_depth is None:
                    rotation_boundary = min(commit[0], terminal_second)
                else:
                    terminal_observation = terminal_depth[1]["observation"]
                    filled = terminal_observation["filled_ms"]
                    if (start <= filled < end and opening_commit[1] < filled <= commit[0]
                            and math.isclose(terminal_observation["amount"], member["amount"], rel_tol=1e-9)):
                        rotation_fill = filled
                        rotation_boundary = filled
            for row, fragment, second in partials:
                # A retained generation has already been matched to the original
                # commit and to its remaining margin at this rebalance. A whole
                # booking second between the two commits can precede retention.
                proven_membership = lower is not None and second > lower
                if key in group["retained"] and commit is not None:
                    proven_membership = proven_membership or (
                        opening_commit[1] < second and second + 1000 <= commit[0]
                    )
                allocated_entry_fee = row["invested_usdt"] * row["leverage"] * entry["fee"] / 10000
                exit_fee = row["fees_usdt"] - allocated_entry_fee
                if not math.isfinite(exit_fee) or exit_fee < -1e-9:
                    gaps["partial_exit_fee_allocation_conflict"] += 1
                    continue
                costs = None
                if "sim_cross_exit_depth" in optional:
                    evidence, depth_gap = _read_exit_depth_evidence(
                        connection, row, fragment, venue, fill)
                    if evidence is not None:
                        measured, proof = evidence
                        filled = proof["observation"]["filled_ms"]
                        after_commit = lower is not None and lower < filled
                        before_retention = key in group["retained"] and commit is not None and (
                            opening_commit[1] < filled < commit[0])
                        before_rotation = not is_close or (
                            rotation_boundary is not None and filled < rotation_boundary)
                        if start <= filled < end and (after_commit or before_retention) and before_rotation:
                            costs = measured
                            # Exact depth can resolve a booking second that
                            # overlaps the complete opening commit interval.
                            if original_slot == slot and filled > opening_commit[0]:
                                proven_membership = True
                        else:
                            gaps["partial_exit_fill_outside_committed_window"] += 1
                    elif depth_gap != "missing_exit_depth":
                        gaps[depth_gap] += 1
                # An overlapping booking second needs both exact fills. The
                # partial must already have passed the strict rotation bound.
                precedes_rotation = not is_close or (
                    rotation_boundary is not None and (
                        second + 1000 <= rotation_boundary or (rotation_fill is not None and costs is not None)))
                if (not (proven_membership or (key in group["retained"] and costs is not None))
                        or second + 1000 > end or not precedes_rotation):
                    gaps["partial_exit_time_conflicts_with_committed_membership"] += 1
                    continue
                if costs is not None:
                    gaps["partial_exit_depth_required"] -= 1
                actions[("partial_exit_booking", fragment["trade_id"])] = _SlotAction(
                    side, max(0., exit_fee), costs,
                    notional=row["invested_usdt"] * row["leverage"] * (row["sell_price"] / row["buy_price"]),
                    price_pnl=_booked_price_pnl(row), reason=row["reason"])
            if not terminal_possible:
                if is_close:
                    gaps["rebalance_close_outside_original_slot"] += 1
                continue
            terminal_key = ("terminal_exit", fragments[-1]["trade_id"])
            if terminal_depth is None:
                gaps[terminal_gap] += 1
                # An acknowledged booking can prove cash in a whole slot even
                # if there is no observation of the executable depth.
                if (terminal_gap == "missing_exit_depth" and commit is not None and lower is not None
                        and start <= terminal_second and lower < terminal_second
                        and terminal_second + 1000 <= end
                        and (not is_close or (matches_close_plan and terminal_second + 1000 <= commit[0]))):
                    open_notional = terminal["invested_usdt"] * terminal["leverage"]
                    units = open_notional / terminal["buy_price"]
                    exit_fee = terminal["fees_usdt"] - open_notional * entry["fee"] / 10000
                    if is_close and not math.isclose(units, member["amount"], rel_tol=1e-9):
                        gaps["close_not_bound_to_original_rebalance"] += 1
                    elif math.isfinite(exit_fee) and exit_fee >= -1e-9:
                        actions[terminal_key] = _SlotAction(
                            side, max(0., exit_fee), notional=units * terminal["sell_price"],
                            price_pnl=_booked_price_pnl(terminal), reason=terminal["reason"])
                    else:
                        gaps["terminal_exit_fee_allocation_conflict"] += 1
                continue
            costs, proof = terminal_depth
            observation = proof["observation"]
            filled = observation["filled_ms"]
            if not start <= filled < end:
                if is_close:
                    gaps["rebalance_close_outside_original_slot"] += 1
                continue
            if is_close:
                if rotation_fill is None:
                    gaps["close_not_bound_to_original_rebalance"] += 1
                    continue
            else:
                if commit is None or filled <= commit[1]:
                    gaps["terminal_exit_time_conflicts_with_committed_membership"] += 1
                    continue
            notional = observation["price"] * observation["amount"]
            fee = observation["fee_rate"] * notional
            actions[terminal_key] = _SlotAction(
                side, fee, costs, notional, _booked_price_pnl(terminal), terminal["reason"])
        except SimFragmentsUnavailable as exc:
            gaps[str(exc)] += 1
        except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
            gaps["conflicting_slot_execution_evidence"] += 1
    return actions, +gaps, bookings


def _slot_funding(connection, venue, group, bookings, actions):
    start, end = group["schedule"]
    estimates, gaps = [], Counter()
    participants = group["entries"].keys() | group["retained"].keys() | group["closes"].keys()
    if absent := participants - bookings.keys():
        gaps["funding_position_booking_unavailable"] += len(absent)
    for key, (side, rows, terminal_id) in bookings.items():
        terminal = actions.get(("terminal_exit", terminal_id))
        if key in group["closes"] and (terminal is None or terminal.costs is None):
            gaps["funding_rotation_not_bound_to_original_rebalance"] += 1
            continue
        for row in rows:
            try:
                modeled, gap = booked_funding_in_slot(
                    connection, venue, row, _booked_second(row["buy_time"]),
                    _booked_second(row["sell_time"]), start, end)
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                modeled, gap = None, "conflicting_booked_funding_schedule"
            if gap is not None:
                gaps[gap] += 1
            if modeled is not None:
                estimates.append((row["id"], side, *modeled))
    return estimates, gaps


def _means(by_side):
    return {side: {key: math.fsum(item[key] for item in samples) / len(samples) for key in samples[0]}
            for side, samples in by_side.items() if samples}


def _closed_slot_cash_record(group, evidence, results):
    """Use a full in-slot close to identify realized cash without boundary marks."""
    if evidence is None:
        return None, {"whole_slot_cash_evidence_unavailable"}
    actions, action_gaps, bookings, funding_values, funding_gaps = evidence
    issues = set(action_gaps) | set(funding_gaps)
    build_gaps, identities, roles = _execution_builds(result for _, result in results)
    issues.update(build_gaps)
    issues.update(result.rank_gap for _, result in results if result.rank_gap)
    if len(identities) != 1:
        issues.add("execution_build_unbound")
    if set(bookings) != set(group["entries"]):
        issues.add("incomplete_slot_bookings")
    if issues:
        return None, issues

    by_side = {"LONG": [], "SHORT": []}
    for identity, (side, fragments, terminal_id) in bookings.items():
        if (("opening", identity) not in actions or ("terminal_exit", terminal_id) not in actions):
            return None, {"cash_boundary_mark_required"}
        by_side[side].extend(fragments)
    if any(not fragments for fragments in by_side.values()):
        return None, {"both_basket_sides_required"}
    partials = [action for key, action in actions.items() if key[0] == "partial_exit_booking"]
    if len(partials) != sum(len(fragments) - 1 for _, fragments, _ in bookings.values()):
        return None, {"incomplete_slot_partial_executions"}
    witnessed_funding = {identity: value for identity, _, _, value in funding_values}
    fragments = [row for rows in by_side.values() for row in rows]
    if len(witnessed_funding) != len(funding_values) or set(witnessed_funding) != {row["id"] for row in fragments}:
        return None, {"funding_fragment_scope_unproven"}
    if any(not math.isclose(row["funding_paid"], witnessed_funding[row["id"]], rel_tol=1e-9, abs_tol=1e-9)
           for row in fragments):
        return None, {"slot_funding_differs_from_booking"}

    sides = {}
    for side, fragments in by_side.items():
        sides[side] = dict(
            opening_notional_usdt=math.fsum(mark[3] for mark in group["basis"].values() if mark[1] == side),
            price_pnl_usdt=math.fsum(_booked_price_pnl(row) for row in fragments),
            booked_fees_usdt=math.fsum(row["fees_usdt"] for row in fragments),
            booked_funding_usdt=math.fsum(row["funding_paid"] for row in fragments),
            booked_net_usdt=math.fsum(row["profit_usdt"] for row in fragments),
            fragments=len(fragments),
        )
    build_id, manifest = next(iter(identities))
    start, end = group["schedule"]
    return dict(start_ms=int(start), end_ms=int(end), execution_build_id=build_id, execution_manifest_sha256=manifest,
                loaded_roles=roles, sides=sides,
                booked_net_usdt=math.fsum(values["booked_net_usdt"] for values in sides.values())), set()


def _boundary_mark_links(group, previous, owners):
    members = group["retained"] | group["closes"]
    boundary = group["boundary_marks"]
    if boundary is None or previous is None or group["before_risk"] != previous["target"]:
        return Counter(), Counter({"missing_original_boundary_or_preceding_slot": len(members)})
    marks = boundary["marks_by_entry"]
    linked, gaps = Counter(), Counter()
    for identity, leg in members.items():
        previous_mark = previous["basis"].get(identity)
        if not previous_mark or previous_mark[:2] != [leg["base"], leg["side"]] or previous_mark[4] != leg["buy_time"]:
            gaps["boundary_prior_generation_unbound"] += 1
        elif identity not in marks:
            gaps["boundary_market_mark_unavailable"] += 1
        elif identity not in owners or owners[identity][1]["symbol"] != marks[identity]["symbol"]:
            gaps["boundary_market_symbol_unbound"] += 1
        else:
            linked[leg["side"]] += 1
    return linked, gaps


def _boundary_generation(connection, venue, origin, cutoff, *, include_quote_lower=False):
    _, leg, mark, opening_commit = origin
    if mark is None or opening_commit is None:
        raise SimFragmentsUnavailable("boundary_origin_commit_unproven")
    rows, fragments, complete, _ = _read_slot_bookings(connection, leg, mark, cutoff)
    _, entry_gap, fill = _entry_cost(connection, venue, leg, rows, mark[3], complete["opened_at"], cutoff,
                                    include_quote_lower=include_quote_lower)
    if entry_gap or fill["fill_time_ms"] > opening_commit[0]:
        raise SimFragmentsUnavailable(entry_gap or "boundary_entry_fill_after_origin_commit")

    exits = []
    previous_fill = fill["fill_time_ms"]
    for row, fragment in zip(rows, fragments, strict=True):
        exit_depth, gap = _read_exit_depth_evidence(
            connection, row, fragment, venue, fill, follows_partial=not row["is_partial"] and len(rows) > 1,
        )
        if exit_depth is None:
            raise SimFragmentsUnavailable(gap or "boundary_exit_fill_unavailable")
        observation = exit_depth[1]["observation"]
        filled = observation["filled_ms"]
        if filled < previous_fill or filled <= opening_commit[1]:
            raise ValueError("CROSS boundary exit chronology differs")
        previous_fill = filled
        exits.append(exit_depth[1])

    if not math.isclose(math.fsum(proof["observation"]["amount"] for proof in exits),
                        mark[3] / rows[0]["buy_price"], rel_tol=1e-9):
        raise ValueError("CROSS boundary fragments do not exhaust the entry quantity")
    return rows, fragments, fill, exits


def _boundary_remaining_amount(fragments, exits, boundary):
    """Recover base units immediately before the new slot's first instant."""
    remaining = []
    for proof, fragment in zip(exits, fragments, strict=True):
        observation = proof["observation"]
        if observation["timestamp"] < boundary <= fragment["available_by_ms"]:
            raise SimFragmentsUnavailable("marked_fill_interval_overlaps_slot_boundary")
        if observation["filled_ms"] >= boundary:
            remaining.append(observation["amount"])
    return math.fsum(remaining)


def _verify_boundary_accounting(connection, venue, origin, opening_group, generation, cutoff, accounting):
    from trading.futures_sim_close_build import read_cross_sim_booking

    _, leg, _, _ = origin
    rows, fragments, fill, exits = generation
    start, end = opening_group["schedule"]
    if not start <= fill["fill_time_ms"] < end:
        raise SimFragmentsUnavailable("boundary_entry_fill_outside_origin_slot")
    rank = opening_group["ranks"][leg["entry_id"]]
    _, entry, _, gap, _ = _entry_features(connection, venue, leg, fill, cutoff, rank)
    if gap:
        raise SimFragmentsUnavailable(gap)
    bookings = [read_cross_sim_booking(connection, fragment, is_partial=bool(row["is_partial"]))
                for row, fragment in zip(rows, fragments, strict=True)]
    build, gap = _combine_fragment_builds(
        [entry, *bookings, *(proof["process_build"] for proof in exits)], "missing_boundary_accounting_build")
    if gap:
        raise SimFragmentsUnavailable(gap)
    identity, roles = accounting
    if (build["deploy_build_id"], build["deploy_manifest_sha256"]) != identity or build["loaded_roles"] != roles:
        raise SimFragmentsUnavailable("boundary_accounting_build_differs_from_registration")


def _boundary_inventory(connection, venue, group, previous, owners, acknowledged_slots, cutoff, *, has_exit_depth,
                        read_generation, accounting=None):
    """Value the whole carried inventory only after reconciling every prior leg."""
    marks = group["boundary_marks"]
    if previous is None or group["before_risk"] != previous["target"]:
        return None, Counter({"boundary_preceding_inventory_unproven": 1})
    if previous["basis"] and not has_exit_depth:
        return None, Counter({"missing_exit_depth": len(previous["basis"])})

    boundary = group["schedule"][0]
    carry = group["retained"] | group["closes"]
    if not carry.keys() <= previous["basis"].keys():
        return None, Counter({"boundary_prior_generation_unbound": 1})
    priced = {"LONG": [], "SHORT": []}
    issues = Counter()
    for identity, previous_leg in previous["basis"].items():
        origin = owners.get(identity)
        if (origin is None or origin[0] not in acknowledged_slots
                or acknowledged_slots[origin[0]]["boundary_strategy"] != group["boundary_strategy"]):
            issues["boundary_origin_generation_unproven"] += 1
            continue
        original_leg, original_mark = origin[1:3]
        if original_mark is None or previous_leg[:2] != original_mark[:2] or previous_leg[4] != original_mark[4]:
            issues["boundary_prior_generation_unbound"] += 1
            continue
        try:
            opening_commit = origin[3]
            if opening_commit is None or opening_commit[1] >= boundary:
                raise SimFragmentsUnavailable("boundary_origin_commit_unproven")
            generation = read_generation(identity, False)
            amount = _boundary_remaining_amount(generation[1], generation[3], boundary)
            if accounting is not None:
                _verify_boundary_accounting(connection, venue, origin, acknowledged_slots[origin[0]],
                                            generation, cutoff, accounting)
            if amount == 0 and identity not in carry:
                continue
            mark = marks["marks_by_entry"].get(identity) if marks is not None else None
            if amount == 0 or mark is None or mark["symbol"] != original_leg["symbol"]:
                issues["boundary_mark_or_membership_unproven"] += 1
                continue
            value = amount * mark["price"]
            if not math.isfinite(value) or value <= 0:
                raise ValueError("invalid CROSS boundary valuation")
            priced[original_leg["side"]].append(dict(symbol=mark["symbol"], base_quantity=amount, marked_notional_usdt=value))
        except SimFragmentsUnavailable as exc:
            issues[str(exc)] += 1
        except (ValueError, KeyError, TypeError, OverflowError):
            issues["conflicting_boundary_quantity_evidence"] += 1
    if issues:
        return None, issues
    try:
        sides = {side: dict(legs=legs, marked_notional_usdt=math.fsum(leg["marked_notional_usdt"] for leg in legs))
                 for side, legs in priced.items()}
    except OverflowError:
        return None, Counter({"conflicting_boundary_quantity_evidence": 1})
    return dict(boundary_ms=boundary, sides=sides), issues


def _slot_evidence_available_by(group):
    return max(group["schedule_available_by"], *group["availability"], *group["universe_rank_availability"])


def _fill_quote_reference(quantity, price, bid, ask, *, side):
    touch_gap = price - ask if side == "buy" else bid - price
    costs = quantity * ((ask - bid) / 2), quantity * touch_gap
    if not all(map(math.isfinite, costs)):
        raise ValueError("invalid CROSS fill quote references")
    return costs


def aggregate_marked_quote_references(slots):
    """Sum comparisons to observed execution quotes without changing booked cash."""
    if not slots or any("execution_quote_references" not in slot for slot in slots):
        return None
    return {side: {stage: {
        "fill_count": sum(slot["execution_quote_references"][side][stage]["fill_count"] for slot in slots),
        **{key: math.fsum(slot["execution_quote_references"][side][stage][key] for slot in slots)
           for key in ("half_spread_usdt", "shortfall_vs_touch_usdt")},
    } for stage in ("entry", "exit")} for side in ("LONG", "SHORT")}


def _marked_slot_net(connection, venue, group, previous, successor, opening, ending,
                     owners, groups, acknowledged_slots, cutoff, *, read_generation, frozen_funding=None):
    """Reconcile mark changes and fill cash flows on one half-open original slot."""
    from trading.futures_sim_close_build import read_cross_sim_booking

    start, end = group["schedule"]
    participants = previous["basis"].keys() | group["entries"].keys()
    if not (group["basis"].keys() | group["retained"].keys() | group["closes"].keys()) <= participants:
        raise ValueError("CROSS marked slot has an unbound position")
    flows = {side: {field: [] for field in (
        "opens", "exits", "fees", "funding", "funding_debits", "funding_credits", "booking_rounding")}
             for side in ("LONG", "SHORT")}
    exit_fragments = {side: defaultdict(list) for side in flows}
    entry_participation = {side: [] for side in flows}
    exit_participation = {side: [] for side in flows}
    quote_references = {side: {"entry": [], "exit": []} for side in flows}
    build_pins = []
    def schedule_available_by(slot):
        return _slot_evidence_available_by(slot) if frozen_funding is None else max(
            slot["frozen_schedule_available_by"], *slot["availability"], *slot["universe_rank_availability"])

    available_by = max(end, *map(schedule_available_by, (previous, group, successor)))
    for identity in sorted(participants):
        origin = owners[identity]
        origin_slot, leg, mark, origin_commit = origin
        if (origin_slot not in acknowledged_slots
                or acknowledged_slots[origin_slot]["boundary_strategy"] != group["boundary_strategy"]):
            raise SimFragmentsUnavailable("marked_origin_slot_unproven")
        rows, fragments, fill, exits = read_generation(identity, True)
        available_by = max(available_by, schedule_available_by(groups[origin_slot]),
                           fill["entry_pair_available_by_ms"], *(fragment["available_by_ms"] for fragment in fragments))
        opened = fill["fill_time_ms"]
        exit_times = [proof["observation"]["filled_ms"] for proof in exits]
        if opened >= end or any(a >= b for a, b in zip(exit_times, exit_times[1:])):
            raise ValueError("CROSS marked slot fill chronology differs")
        entry_bounds = (fill["quote_lower_ms"], origin_commit[1])
        exit_bounds = [(proof["observation"]["timestamp"], fragment["available_by_ms"])
                       for proof, fragment in zip(exits, fragments, strict=True)]
        if any(lower < edge <= upper for lower, upper in [entry_bounds, *exit_bounds] for edge in (start, end)):
            raise SimFragmentsUnavailable("marked_fill_interval_overlaps_slot_boundary")
        if exit_times[-1] < start:
            continue
        expected_rank = groups[origin_slot]["ranks"][identity]
        _, entry_build, _, rank_gap, prefill_available_by = _entry_features(connection, venue, leg, fill, cutoff, expected_rank)
        if rank_gap or entry_build is None:
            raise SimFragmentsUnavailable(rank_gap or "missing_marked_entry_build")
        available_by = max(available_by, prefill_available_by)
        build_pins.append(entry_build)
        side = flows[leg["side"]]
        if opened >= start:
            if identity not in group["entries"]:
                raise ValueError("CROSS opening fill differs from marked slot ownership")
            side["opens"].append(mark[3])
            entry_participation[leg["side"]].append(fill["entry_depth_participation"])
            quote_references[leg["side"]]["entry"].append(fill["entry_quote_reference"])
        elif identity in group["entries"]:
            raise ValueError("CROSS opening fill predates marked slot")

        for row, fragment, proof, bounds in zip(rows, fragments, exits, exit_bounds, strict=True):
            observation = proof["observation"]
            filled = observation["filled_ms"]
            entry_fee = observation["entry_fee"]
            build_pins.extend((proof["process_build"],
                read_cross_sim_booking(connection, fragment, is_partial=bool(row["is_partial"]))))
            if opened >= start:
                side["fees"].append(entry_fee)
            if start <= filled < end:
                turnover = observation["amount"] * observation["price"]
                quote_references[leg["side"]]["exit"].append(_fill_quote_reference(
                    observation["amount"], observation["price"], observation["bids"][0][0],
                    observation["asks"][0][0], side=observation["side"]))
                # Only the executable side was converted to base units by the close caller.
                levels = observation["bids" if observation["side"] == "sell" else "asks"]
                try:
                    depth = math.fsum(level[1] for level in levels)
                except OverflowError:
                    depth = None
                exit_participation[leg["side"]].append(None if depth is None else observation["amount"] / depth)
                exit_fee = row["fees_usdt"] - entry_fee
                booked_price_pnl = _booked_price_pnl(row)
                side["exits"].append(turnover)
                side["fees"].append(exit_fee)
                side["booking_rounding"].append(row["profit_usdt"] - (
                    booked_price_pnl - row["fees_usdt"] - row["funding_paid"]))
                kind = "partial" if row["is_partial"] else "terminal"
                reason = row["reason"]
                if reason not in ("Partial Take-Profit", "Cross rebalance-out", "Cross neutrality",
                                  "Cross disaster-stop", "Cross neutrality-guard", "Cross daily-loss killswitch"):
                    reason = "other"
                exit_fragments[leg["side"]][kind, reason].append((turnover, exit_fee, booked_price_pnl, row["profit_usdt"]))
            if filled >= start:
                modeled, gap = booked_funding_in_slot(
                    connection, venue, row, _booked_second(row["buy_time"]), _booked_second(row["sell_time"]),
                    start, end, exact_times=(opened, filled), time_bounds=(entry_bounds, bounds),
                    frozen_observations=frozen_funding, fragment=fragment,
                )
                if modeled is None or gap:
                    raise SimFragmentsUnavailable(gap or "marked_slot_funding_unproven")
                funding = modeled[1]
                side["funding"].append(funding)
                side["funding_debits"].append(max(0.0, funding))
                side["funding_credits"].append(max(0.0, -funding))

    build, error = _combine_fragment_builds(build_pins, "missing_marked_execution_build")
    if error:
        raise SimFragmentsUnavailable(error)
    sides = {}
    for direction, samples in flows.items():
        amounts = {name: math.fsum(values) for name, values in samples.items()}
        start_value = opening["sides"][direction]["marked_notional_usdt"]
        end_value = ending["sides"][direction]["marked_notional_usdt"]
        signed_change = math.fsum((end_value, -start_value, amounts["exits"], -amounts["opens"]))
        price_pnl = signed_change if direction == "LONG" else -signed_change
        net = math.fsum((price_pnl, -amounts["fees"], -amounts["funding"], amounts["booking_rounding"]))
        sides[direction] = dict(opening_mark_usdt=start_value, closing_mark_usdt=end_value,
                                price_pnl_usdt=price_pnl, net_usdt=net, **{name + "_usdt": value for name, value in amounts.items()})
    exit_breakdown = {direction: {} for direction in sides}
    for direction, buckets in exit_fragments.items():
        for (kind, reason), fragments in sorted(buckets.items()):
            turnover, fees, price_pnl, net = map(math.fsum, zip(*fragments, strict=True))
            exit_breakdown[direction].setdefault(kind, {})[reason] = dict(
                fragments=len(fragments), turnover_usdt=turnover, exit_fees_usdt=fees,
                booked_entry_to_exit_price_pnl_usdt=price_pnl, booked_fragment_net_usdt=net)
    displayed_liquidity = {}
    for direction, samples in exit_participation.items():
        ratios = [value for value in samples if value is not None]
        entries = [value for value in entry_participation[direction] if value is not None]
        # Retained depth is a per-fill sensitivity of the captured book, not a new execution.
        displayed_liquidity[direction] = dict(
            entries_without_displayed_quantity=len(entry_participation[direction]) - len(entries),
            entry_fills_with_displayed_depth=len(entries),
            max_entry_participation_rate=max(entries, default=None),
            entry_fills_exceeding_retained_depth={str(percent): sum(value > percent / 100 for value in entries)
                                                 for percent in (25, 50)},
            exit_fills_with_displayed_depth=len(ratios),
            exit_fills_without_displayed_depth=len(samples) - len(ratios),
            max_exit_participation_rate=max(ratios, default=None),
            exit_fills_exceeding_retained_depth={str(percent): sum(value > percent / 100 for value in ratios)
                                                for percent in (25, 50)},
        )
    boundary_receipts = {} if frozen_funding is not None else dict(
        opening_boundary_sha256=group["boundary_commit_sha256"],
        ending_boundary_sha256=successor["boundary_commit_sha256"],
    )
    return dict(start_ms=start, end_ms=end, sides=sides, exit_breakdown=exit_breakdown,
                displayed_liquidity=displayed_liquidity,
                execution_quote_references={
                    side: {stage: dict(fill_count=len(costs),
                        half_spread_usdt=math.fsum(half_spread for half_spread, _ in costs),
                        shortfall_vs_touch_usdt=math.fsum(shortfall for _, shortfall in costs))
                        for stage, costs in stages.items()} for side, stages in quote_references.items()},
                quote_references_deducted_from_net=False,
                net_usdt=math.fsum(side["net_usdt"] for side in sides.values()),
                label_available_by_ms=available_by, strategy=group["boundary_strategy"],
                preceding_target_sha256=sha256(previous["target"].encode("utf-8")).hexdigest(),
                target_risk_sha256=sha256(group["target"].encode("utf-8")).hexdigest(),
                execution_build_id=build["deploy_build_id"], execution_manifest_sha256=build["deploy_manifest_sha256"],
                loaded_roles=build["loaded_roles"], **boundary_receipts)


def summarize_observed_cross_sim(snapshot_root, *, venue, as_of, slot_window=None, comparison_build=None,
                                 expected_roles=None, comparison_slot_grid=None, frozen_slot_observations=None,
                                 closed_slot_cash=False,
                                 marked_slot_net=False, slot_decision_strategy=None, immutable_snapshot=False,
                                 frozen_rank_observations=None, frozen_boundary_observations=None,
                                 frozen_boundary_grid=None, frozen_funding_observations=None):
    """Current membership with separate coverage for time-bound journal completion."""
    scope = risk_scope(simulation=True, exchange_id=venue)
    if not isinstance(as_of, datetime) or as_of.utcoffset() is None or as_of.timestamp() <= 0:
        raise ValueError("positive timezone-aware CROSS cutoff required")
    cutoff = as_of.timestamp() * 1000
    window = None
    if slot_window is not None:
        start, end = slot_window
        if (any(not isinstance(point, datetime) or point.utcoffset() is None for point in (start, end))
                or not start < end <= as_of):
            raise ValueError("CROSS slot window must precede the evidence cutoff")
        slot_window = (start, end)
        window = (start.timestamp() * 1000, end.timestamp() * 1000)
    if comparison_build is not None and window is None:
        raise ValueError("CROSS baseline comparison requires a slot window")
    if comparison_slot_grid is not None and (
            comparison_build is None or type(comparison_slot_grid) is not range or not comparison_slot_grid
            or comparison_slot_grid.step <= 0
            or (comparison_slot_grid.start, comparison_slot_grid.stop) != window):
        raise ValueError("CROSS baseline slot grid must match the registered comparison window")
    if slot_decision_strategy is not None and (window is None or slot_decision_strategy not in ("baseline", "retention_buffer3")):
        raise ValueError("CROSS slot decision inventory requires a window and one strategy")
    if closed_slot_cash and (window is None or comparison_build is not None):
        raise ValueError("CROSS closed-slot cash evidence requires a development slot window")
    if marked_slot_net and (window is None or (comparison_build is not None and slot_decision_strategy is None)):
        raise ValueError("CROSS marked slots require a window and a strategy for build comparison")
    closed_slot_cash = closed_slot_cash or marked_slot_net
    if expected_roles is not None and comparison_build is None:
        raise ValueError("CROSS baseline roles require a registered build")
    if frozen_slot_observations is not None and (comparison_build is None or expected_roles is None or venue != "bitget"):
        raise ValueError("separate slot observations require the frozen Bitget CROSS baseline comparison")
    if frozen_rank_observations is not None and (frozen_slot_observations is None or slot_decision_strategy != "baseline"):
        raise ValueError("separate rank observations require the frozen CROSS baseline cadence and decision inventory")
    if frozen_boundary_observations is not None and (
            frozen_slot_observations is None or slot_decision_strategy != "baseline" or not immutable_snapshot
            or type(frozen_boundary_grid) is not range or not frozen_boundary_grid or frozen_boundary_grid.step <= 0):
        raise ValueError("separate boundary observations require the immutable frozen CROSS baseline and registered grid")
    if frozen_funding_observations is not None and frozen_boundary_observations is None:
        raise ValueError("separate funding observations require frozen CROSS boundary observations")
    database = Path(snapshot_root) / "data" / "trading_bot.db"
    conn = _read_connection(database, immutable=True) if immutable_snapshot else _read_connection(database)
    error = None
    budget = None
    try:
        budget = _start_evidence_read_budget(conn)
        conn.execute("BEGIN")
        required = ("cross_rebalance_operations", "trades", "sim_trade_fragment_availability",
                    "sim_execution_availability", "sim_execution_tca", "candidate_microstructure",
                    "expectancy_candidates", "sim_execution_markouts")
        missing = [table for table in required if not _table_exists(conn, table)]
        schedule_ack_gap = (slot_witness_schema_gap(conn, "sim_cross_slot_schedule_availability",
            {"operation_id", "available_by_ms", "proof_sha256"}, "slot_schedule_availability")
            if comparison_build is not None or closed_slot_cash or slot_decision_strategy is not None
            else "missing_slot_schedule_availability_witness")
        schedule_gap = slot_witness_schema_gap(conn, "sim_cross_slot_schedule",
            {"operation_id", "interval_seconds", "proof_sha256"}, "slot_schedule")
        if frozen_slot_observations is not None and schedule_gap != "missing_slot_schedule_witness":
            raise ValueError("separate slot observations require a baseline snapshot without native slot schedules")
        groups, owners = ({}, {}) if missing else _slots(conn, scope, cutoff=cutoff,
            time_schema_gap=slot_witness_schema_gap(conn, "sim_cross_slot_commit",
                {"operation_id", "journal_sha256", "lower_ms", "upper_ms"}, "slot_commit"),
            availability_schema_gap=slot_witness_schema_gap(conn, "sim_cross_slot_commit_availability",
                {"operation_id", "available_by_ms", "proof_sha256"}, "slot_availability"),
            rank_schema_gap=slot_witness_schema_gap(conn, "sim_cross_slot_rank",
                {"operation_id", "ranking_json", "proof_sha256"}, "slot_ranking"),
            rank_availability_schema_gap=slot_witness_schema_gap(conn, "sim_cross_slot_rank_availability",
                 {"operation_id", "available_by_ms", "proof_sha256"}, "ranking_availability"),
             schedule_schema_gap=schedule_gap, schedule_availability_schema_gap=schedule_ack_gap,
             frozen_slot_observations=frozen_slot_observations, frozen_rank_observations=frozen_rank_observations,
             frozen_boundary_observations=frozen_boundary_observations,
             retain_slot_decisions=slot_decision_strategy is not None)
        gaps, funding = Counter(), Counter()
        cash_records, cash_gaps = [], Counter()
        boundary_links, boundary_gaps = Counter(), Counter()
        boundary_inventory, quantity_gaps = [], Counter()
        net_records, net_gaps = [], Counter()
        decision_slots = []
        exits = {"LONG": Counter(), "SHORT": Counter()}
        entry_costs = {side: [] for side in exits}
        exit_costs = {side: [] for side in exits}
        terminal_exit_costs = {side: [] for side in exits}
        terminal_exit_gaps = Counter()
        optional = {table for table in ("sim_cross_exit_depth", "sim_trade_fragment_build",
                                         "candidate_feature_availability", "sim_feature_entry_bindings")
                    if _table_exists(conn, table)}
        funding_schema_gap = slot_witness_schema_gap(
            conn, "sim_trade_close_origin", {"fragment_sha256", "proof", "proof_sha256"}, "funding_schedule",
        ) if window is not None else None
        exit_gaps = Counter()
        build_gaps, deployments, feature_schemas = Counter(), Counter(), Counter()
        rank_gaps = Counter()
        ranks_by_side = {side: Counter() for side in exits}
        ranked_slots = 0
        ranked_operation_sizes = Counter()
        original_ranking_gaps = Counter()
        ranking_availability_gaps = Counter()
        slots_with_original_rankings = 0
        slots_with_cutoff_rankings = 0
        retention_comparisons = retention_target_changes = 0
        retention_target_effects = {side: Counter() for side in exits}
        retention_selection_gaps = Counter()
        retention_action_coverage = {side: {kind: Counter() for kind in ("entry", "exit")} for side in exits}
        retention_reference_costs = {kind: {side: [] for side in exits} for kind in ("entry", "exit")}
        retention_cost_gaps = Counter()
        roundtrips = bound_exits = prefills = 0
        booked = paired = partials = retained = topups = 0
        timed_slots = timed_booked = 0
        available_slots = available_booked = 0
        time_gaps = Counter()
        availability_gaps = Counter()
        schedule_gaps, schedule_intervals = Counter(), Counter()
        scheduled_slots = scheduled_booked = 0
        retained_gaps = Counter()
        retained_linked = Counter()
        retained_slots_linked = 0
        whole_book_slots = whole_book_timed_slots = 0
        whole_book_new, whole_book_retained = Counter(), Counter()
        whole_book_gaps, whole_book_time_gaps = Counter(), Counter()
        slot_allocations, allocation_gaps = [], Counter()
        action_costs, action_conflicts, action_gaps = {}, set(), Counter()
        slot_funding_values = {side: [] for side in exits}
        slot_funding_gaps = Counter()
        overlapping_slots = _overlapping_schedules(groups) if window is not None else set()
        comparison_overlaps = (_overlapping_schedules(groups, require_availability=True)
                               if comparison_build is not None or closed_slot_cash or slot_decision_strategy is not None else set())
        original_gaps = {slot: frozenset(group["gaps"]) for slot, group in groups.items()}
        boundary_acknowledged = {
            slot: group for slot, group in groups.items()
            if closed_slot_cash and group["boundary_operations_v3"] and group["boundary_strategy"] is not None
            and not _comparison_slot_gaps(
                group, original_gaps[slot], slot in comparison_overlaps, cutoff,
                expected_strategy=group["boundary_strategy"], require_ranking=group["boundary_rank_required"])
        }
        boundary_predecessors = {(group["boundary_strategy"], group["schedule"][1]): group
                                 for group in boundary_acknowledged.values()}
        boundary_successors = {(group["boundary_strategy"], group["schedule"][0]): group
                               for group in boundary_acknowledged.values()}

        @lru_cache(maxsize=128)
        def read_generation(identity, include_quote_lower):
            # The connection, cutoff and origin journal are fixed for this
            # read transaction. Boundary membership is checked by each caller.
            return _boundary_generation(conn, venue, owners[identity], cutoff,
                                        include_quote_lower=include_quote_lower)

        frozen_groups, frozen_predecessors, frozen_successors = {}, {}, {}
        if frozen_boundary_observations is not None:
            for slot, group in groups.items():
                if not group["boundary_operations_v3"] and not _comparison_slot_gaps(
                        group, original_gaps[slot], slot in comparison_overlaps, cutoff, require_ranking=False):
                    start, end = group["schedule"]
                    if ((start - frozen_boundary_grid.start) % frozen_boundary_grid.step
                            or end - start != frozen_boundary_grid.step):
                        continue
                    frozen = dict(group, boundary_strategy="baseline", boundary_marks=group.get("frozen_boundary"))
                    frozen_groups[slot] = frozen
                    frozen_predecessors[end] = frozen
                    frozen_successors[start] = slot

        @lru_cache(maxsize=128)
        def frozen_valuation(slot):
            group = groups[slot]
            if slot not in frozen_groups:
                return None, {"original_boundary_slot_unproven": 1}
            witness = group.get("frozen_boundary")
            if witness is None:
                return None, {group["frozen_boundary_gap"]: 1}
            if not {"candidate_feature_availability", "sim_feature_entry_bindings", "sim_trade_fragment_build"} <= optional:
                return None, {"missing_boundary_accounting_build": 1}
            frozen = frozen_groups[slot]
            previous = frozen_predecessors.get(group["schedule"][0])
            _, issues = _boundary_mark_links(frozen, previous, owners)
            if issues:
                return None, issues
            valuation, issues = _boundary_inventory(
                conn, venue, frozen, previous, owners, frozen_groups, cutoff,
                has_exit_depth="sim_cross_exit_depth" in optional, read_generation=read_generation,
                accounting=(comparison_build, expected_roles))
            if valuation is not None:
                valuation.update(record_sha256=witness["record_sha256"],
                                 accounting_build=dict(deploy_build_id=comparison_build[0],
                                                       deploy_manifest_sha256=comparison_build[1],
                                                       loaded_roles=expected_roles))
            return valuation, issues

        def frozen_cash(slot, opening, opening_issues):
            if opening is None:
                return None, opening_issues
            group = frozen_groups[slot]
            start, end = group["schedule"]
            successor_slot = frozen_successors.get(end)
            if successor_slot is None:
                return None, {"missing_frozen_ending_slot": 1}
            ending, issues = frozen_valuation(successor_slot)
            if ending is None:
                return None, issues
            try:
                cash = _marked_slot_net(conn, venue, group, frozen_predecessors[start], frozen_groups[successor_slot],
                                        opening, ending, owners, frozen_groups, frozen_groups, cutoff,
                                        read_generation=read_generation, frozen_funding=frozen_funding_observations)
                if ((cash["execution_build_id"], cash["execution_manifest_sha256"]) != comparison_build
                        or cash["loaded_roles"] != expected_roles):
                    return None, {"frozen_cash_execution_build_differs_from_registration": 1}
                cash["evidence_available_by_ms"] = cash.pop("label_available_by_ms")
                cash.update(opening_boundary_sha256=opening["record_sha256"], ending_boundary_sha256=ending["record_sha256"])
                return cash, {}
            except SimFragmentsUnavailable as exc:
                return None, {str(exc): 1}
            except (ValueError, KeyError, TypeError, OverflowError):
                return None, {"conflicting_frozen_cash_financials": 1}
        window_gaps, comparison_gaps = Counter(), Counter()
        selected_slots = tagged_slots = tagged_positions = 0
        tagged_days = set()
        role_slots = role_positions = 0
        role_days, mismatched_roles = set(), Counter()

        def count_baseline_openings(slot, results, builds):
            nonlocal tagged_slots, tagged_positions, role_slots, role_positions
            failures, identities, loaded_roles = builds
            compare_issues = set(failures)
            if identities != {comparison_build}:
                compare_issues.add("registered_execution_build_not_proven")
            # A retained generation can originate before the evaluation window.
            origin_slots = {owners[key][0] for key in results}
            for origin in origin_slots | {slot}:
                compare_issues.update(_comparison_slot_gaps(
                    groups[origin], original_gaps[origin], origin in comparison_overlaps, cutoff))
            schedule = groups[slot]["schedule"]
            if comparison_slot_grid is not None and schedule is not None:
                start, end = schedule
                if start not in comparison_slot_grid or end != start + comparison_slot_grid.step:
                    compare_issues.add("outside_registered_slot_grid")
            for key, result in results.items():
                origin, _, _, opening_commit = owners[key]
                filled = result.entry_filled_ms
                if result.entry_gap:
                    compare_issues.add(result.entry_gap)
                if result.rank_gap == "prefill_rank_differs_from_plan":
                    compare_issues.add(result.rank_gap)
                if filled is None or opening_commit is None or filled > opening_commit[0]:
                    compare_issues.add("entry_fill_not_bound_to_original_commit")
                schedule = groups[origin]["schedule"]
                if filled is not None and schedule is not None and not schedule[0] <= filled < schedule[1]:
                    compare_issues.add("entry_fill_outside_original_slot")
                if {"unknown", "invalid"} & result.funding.keys():
                    compare_issues.add("booked_funding_unqualified")
            comparison_gaps.update(compare_issues)
            if compare_issues:
                return
            opening_count = len(groups[slot]["entries"])
            day = datetime.fromtimestamp(groups[slot]["schedule"][0] / 1000, timezone.utc).date()
            tagged_slots += 1
            tagged_positions += opening_count
            tagged_days.add(day)
            if expected_roles is not None:
                mismatches = {role for role in expected_roles.keys() | loaded_roles.keys()
                              if expected_roles.get(role) != loaded_roles.get(role)}
                mismatched_roles.update(mismatches)
                if not mismatches:
                    role_slots += 1
                    role_positions += opening_count
                    role_days.add(day)

        @lru_cache(maxsize=128)
        def booked_generation(entry_id):
            rows, fragments, _, complete = read_booked_sim_fragments(conn, entry_id, bot_name="CROSS")
            return rows, fragments, complete

        def count_whole_book(slot, group, timed):
            nonlocal whole_book_slots, whole_book_timed_slots
            whole_book_slots += 1
            whole_book_timed_slots += int(timed)
            if not timed:
                whole_book_time_gaps.update(group["commit_gaps"] or {"missing_slot_commit_witness"})
            whole_book_new.update(leg["side"] for leg in group["entries"].values())
            whole_book_retained.update(leg["side"] for leg in group["retained"].values())
            if window is None:
                return
            start, end = group["schedule"]
            if slot in overlapping_slots:
                action_gaps["overlapping_original_slot_schedules"] += 1
                allocation_gaps["overlapping_original_slot_schedules"] += 1
                slot_funding_gaps["overlapping_original_slot_schedules"] += 1
                return
            if not timed or any(not start <= lower <= upper < end for lower, upper in group["commit_bounds"]):
                action_gaps["missing_action_slot_commit_boundary"] += 1
                allocation_gaps["missing_allocation_slot_commit_boundary"] += 1
                slot_funding_gaps["missing_funding_slot_commit_boundary"] += 1
                return
            try:
                long_notional = math.fsum(mark[3] for mark in group["basis"].values() if mark[1] == "LONG")
                short_notional = math.fsum(mark[3] for mark in group["basis"].values() if mark[1] == "SHORT")
                gross_notional = math.fsum((long_notional, short_notional))
                slot_allocations.append(dict(long=long_notional, short=short_notional,
                                             gross=gross_notional, net=long_notional - short_notional))
            except OverflowError:
                allocation_gaps["allocation_total_out_of_range"] += 1
            actions, gaps, bookings = _booked_slot_actions(
                conn, venue, slot, group, owners, original_gaps, cutoff, optional)
            action_gaps.update(gaps)
            action_conflicts.update(action_costs.keys() & actions.keys())
            action_costs.update(actions)
            if funding_schema_gap is not None:
                slot_funding_gaps[funding_schema_gap] += 1
                return
            estimates, funding_issues = _slot_funding(conn, venue, group, bookings, actions)
            slot_funding_gaps.update(funding_issues)
            for _, side, count, estimate in estimates:
                slot_funding_values[side].append((count, estimate))
            return actions, gaps, bookings, estimates, funding_issues

        for slot, group in groups.items():
            budget.check()
            if window is not None:
                schedule = group["schedule"]
                if schedule is None or group["schedule_gap"] or "ambiguous_rebalance" in group["gaps"]:
                    window_gaps["slot_window_unknown"] += 1
                    if frozen_slot_observations is not None and group["schedule_gap"]:
                        window_gaps[group["schedule_gap"]] += 1
                    continue
                start, end = schedule
                if end <= window[0] or start >= window[1]:
                    window_gaps["outside_slot_window"] += 1
                    continue
                if start < window[0] or end > window[1]:
                    window_gaps["overlapping_slot_window_boundary"] += 1
                    continue
            selected_slots += 1
            if slot_decision_strategy is not None:
                reasons = _comparison_slot_gaps(group, original_gaps[slot], slot in comparison_overlaps, cutoff,
                                                expected_strategy=slot_decision_strategy)
                decision = group["decision"]
                if decision is None or decision["strategy"] != slot_decision_strategy or decision["rank_observed_by_ms"] is None:
                    reasons.add("original_rebalance_decision_unproven")
                if (not reasons and group["boundary_operations_v3"]
                        and group["boundary_strategy"] == slot_decision_strategy
                        and group["schedule_available_by"] is not None):
                    decision = dict(decision, available_by_ms=_slot_evidence_available_by(group),
                                    target_risk_sha256=sha256(group["target"].encode("utf-8")).hexdigest())
                slot_decision = dict(start_ms=group["schedule"][0], end_ms=group["schedule"][1],
                                     decision=decision if not reasons else None, gaps=sorted(reasons))
                if frozen_rank_observations is not None:
                    slot_decision["separate_frozen_rank"] = group.get("frozen_rank") if not reasons else None
                    if slot_decision["separate_frozen_rank"] is None:
                        slot_decision["separate_frozen_rank_gap"] = group.get("frozen_rank_gap", "original_rebalance_decision_unproven")
                    else:
                        slot_decision["decision"] = dict(
                            decision, target_risk_sha256=sha256(group["target"].encode("utf-8")).hexdigest())
                if frozen_boundary_observations is not None:
                    valuation, boundary_issues = frozen_valuation(slot)
                    slot_decision["separate_frozen_boundary"] = valuation
                    slot_decision["separate_frozen_boundary_gaps"] = dict(boundary_issues)
                    if frozen_funding_observations is not None:
                        cash, cash_issues = frozen_cash(slot, valuation, boundary_issues)
                        slot_decision["separate_frozen_cash"] = cash
                        slot_decision["separate_frozen_cash_gaps"] = dict(cash_issues)
                decision_slots.append(slot_decision)
            if closed_slot_cash:
                boundary_strategy = group["boundary_strategy"]
                predecessor = boundary_predecessors.get((boundary_strategy, group["schedule"][0]))
                previous = predecessor if slot in boundary_acknowledged else None
                if group["retained"] or group["closes"]:
                    linked, boundary_issues = _boundary_mark_links(group, previous, owners)
                    boundary_links.update(linked)
                    boundary_gaps.update(boundary_issues)
                if predecessor is not None or group["retained"] or group["closes"]:
                    valuation, missing_quantities = _boundary_inventory(
                        conn, venue, group, previous, owners, boundary_acknowledged, cutoff,
                        has_exit_depth="sim_cross_exit_depth" in optional, read_generation=read_generation)
                    if valuation is not None:
                        boundary_inventory.append(valuation)
                    quantity_gaps.update(missing_quantities)
                if marked_slot_net:
                    successor = boundary_successors.get((boundary_strategy, group["schedule"][1]))
                    if previous is None or successor is None:
                        net_gaps["marked_slot_boundary_unproven"] += 1
                    else:
                        closing, closing_gaps = _boundary_inventory(conn, venue, successor, group, owners,
                            boundary_acknowledged, cutoff, has_exit_depth="sim_cross_exit_depth" in optional,
                            read_generation=read_generation)
                        if valuation is None or closing is None:
                            net_gaps.update(missing_quantities | closing_gaps)
                        elif funding_schema_gap is not None:
                            net_gaps[funding_schema_gap] += 1
                        elif not {"candidate_feature_availability", "sim_feature_entry_bindings", "sim_trade_fragment_build"} <= optional:
                            net_gaps["missing_marked_execution_build"] += 1
                        else:
                            try:
                                net_records.append(_marked_slot_net(conn, venue, group, previous, successor, valuation, closing,
                                    owners, groups, boundary_acknowledged, cutoff, read_generation=read_generation))
                            except SimFragmentsUnavailable as exc:
                                net_gaps[str(exc)] += 1
                            except (ValueError, KeyError, TypeError, OverflowError):
                                net_gaps["conflicting_marked_slot_financials"] += 1
            retained += len(group["retained"])
            topups += group["topups"]
            issues = group["gaps"]
            commit_gaps = group["commit_gaps"]
            if any(upper > cutoff for _, upper in group["commit_bounds"]):
                commit_gaps.add("slot_commit_not_proven_by_cutoff")
            time_gaps.update(commit_gaps)
            timed = not issues and not commit_gaps and bool(group["commit_bounds"])
            timed_slots += int(timed)
            scheduled = timed and group["schedule"] is not None and group["schedule_gap"] is None
            if scheduled:
                start, end = group["schedule"]
                schedule_intervals[str((end - start) // 1000)] += 1
                scheduled_slots += 1
            elif not issues:
                schedule_gaps[group["schedule_gap"] or "slot_schedule_not_bound_by_cutoff"] += 1
            ack_gaps = group["availability_gaps"]
            if any(by > cutoff for by in group["availability"]):
                ack_gaps.add("slot_witness_not_observed_by_cutoff")
            availability_gaps.update(ack_gaps)
            available = timed and not ack_gaps and len(group["availability"]) == len(group["commit_bounds"])
            available_slots += int(available)
            if not issues:
                original_ranking_gaps.update(group["universe_rank_gaps"])
                ranked_operation_sizes.update(str(count) for count in group["universe_counts"])
                ranked_slot = bool(group["universe_counts"]) and not group["universe_rank_gaps"]
                slots_with_original_rankings += int(ranked_slot)
                rank_ack_gaps = group["universe_rank_availability_gaps"]
                if any(by > cutoff for by in group["universe_rank_availability"]):
                    rank_ack_gaps.add("ranking_not_observed_by_cutoff")
                ranking_availability_gaps.update(rank_ack_gaps)
                ranks_by_cutoff = (ranked_slot and not rank_ack_gaps
                    and len(group["universe_rank_availability"]) == len(group["universe_counts"]))
                slots_with_cutoff_rankings += int(ranks_by_cutoff)
                if ranks_by_cutoff and "retention_effect" in group:
                    effect = group["retention_effect"]
                    if effect is None:
                        retention_selection_gaps["variant_different_side_sizes"] += 1
                    else:
                        membership, baseline_actions, variant_actions = effect
                        retention_comparisons += 1
                        retention_target_changes += int(any(values["variant_added_targets"] > 0
                                                            for values in membership.values()))
                        for side, values in membership.items():
                            retention_target_effects[side].update(values)
                        actions = group["retention_original_actions"]
                        for action in sorted(baseline_actions | variant_actions):
                            kind, side, _ = action
                            counts = retention_action_coverage[side][kind]
                            is_baseline = action in baseline_actions
                            is_variant = action in variant_actions
                            counts["baseline_requested"] += int(is_baseline)
                            counts["variant_requested"] += int(is_variant)
                            if not is_baseline:
                                counts["variant_only_without_original_action"] += 1
                                continue
                            leg = actions.get(action)
                            costs, gap = None, "original_action_not_in_plan"
                            if leg:
                                try:
                                    costs, gap = _retention_cost_reference(
                                        conn, venue, slot, kind, leg, group, owners, original_gaps, cutoff, optional)
                                except SimFragmentsUnavailable as exc:
                                    gap = str(exc)
                                except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                                    gap = "conflicting_original_cost_reference"
                            if costs is not None:
                                counts["baseline_with_observed_costs"] += 1
                                if is_variant:
                                    counts["shared_action_with_baseline_cost_reference"] += 1
                                retention_reference_costs[kind][side].append(costs)
                            else:
                                retention_cost_gaps[gap] += 1
            if group["retained"]:
                if closed_slot_cash:
                    cash_gaps["cash_boundary_mark_required"] += 1
                link_gaps = set()
                if not issues:
                    for key, leg in group["retained"].items():
                        try:
                            gap = _retained_generation(conn, venue, slot, leg, group["basis"].get(key),
                                group["retention_commit"], owners, original_gaps, booked_generation, cutoff,
                                has_exit_depth="sim_cross_exit_depth" in optional)
                        except SimFragmentsUnavailable as exc:
                            gap = str(exc)
                        except (ValueError, KeyError, TypeError, OverflowError):
                            gap = "retained_booking_evidence_conflict"
                        if gap:
                            link_gaps.add(gap)
                        else:
                            retained_linked[leg["side"]] += 1
                    retained_slots_linked += int(not link_gaps)
                else:
                    link_gaps.add("retained_slot_journal_conflict")
                retained_gaps.update(link_gaps)
                basket_issues = issues | link_gaps
                if not basket_issues:
                    try:
                        for key in group["retained"]:
                            _, leg, mark, _ = owners[key]
                            _read_slot_bookings(conn, leg, mark, cutoff)
                        for key, leg in group["entries"].items():
                            _read_slot_bookings(conn, leg, group["basis"][key], cutoff)
                    except SimFragmentsUnavailable as exc:
                        basket_issues.add(str(exc))
                    except (ValueError, KeyError, TypeError, OverflowError):
                        basket_issues.add("conflicting_position_evidence")
                if basket_issues:
                    whole_book_gaps.update(basket_issues)
                else:
                    count_whole_book(slot, group, timed)
                if comparison_build is not None:
                    compare_issues = set(basket_issues)
                    if not group["entries"]:
                        compare_issues.add("no_new_positions")
                    if not compare_issues:
                        results_by_generation = {}
                        for key in group["entries"].keys() | group["retained"].keys():
                            origin, leg, mark, _ = owners[key]
                            try:
                                results_by_generation[key] = _inspect_leg(
                                    conn, venue, leg, mark, cutoff, optional, groups[origin]["ranks"][key])
                            except SimFragmentsUnavailable as exc:
                                compare_issues.add(str(exc))
                            except (ValueError, KeyError, TypeError, OverflowError):
                                compare_issues.add("conflicting_position_evidence")
                        if not compare_issues:
                            count_baseline_openings(
                                slot, results_by_generation, _execution_builds(results_by_generation.values()))
                    comparison_gaps.update(compare_issues)
                # The full booking verifies membership. Incremental cash flow
                # remains outside the original opening-only counters.
                issues.add("retained_leg_attribution_required")
                if not group["entries"]:
                    issues.add("no_new_positions")
                gaps.update(issues)
                continue
            if not group["entries"]:
                issues.add("no_new_positions")
            if issues:
                if closed_slot_cash:
                    cash_gaps.update(issues)
                whole_book_gaps.update(issues)
                gaps.update(issues)
                continue
            results = []
            for key, leg in group["entries"].items():
                try:
                    results.append((leg["side"], _inspect_leg(
                        conn, venue, leg, group["basis"][key], cutoff, optional, group["ranks"][key])))
                except SimFragmentsUnavailable as exc:
                    issues.add(str(exc))
                except (ValueError, KeyError, TypeError, OverflowError):
                    issues.add("conflicting_position_evidence")
            if issues:
                if closed_slot_cash:
                    cash_gaps.update(issues)
                whole_book_gaps.update(issues)
                gaps.update(issues)
                continue
            evidence = count_whole_book(slot, group, timed)
            if closed_slot_cash:
                strategies = group["rank_strategies"]
                if len(strategies) != 1:
                    cash_gaps["slot_strategy_unbound_or_mixed"] += 1
                elif group["closes"]:
                    cash_gaps["cash_boundary_mark_required"] += 1
                else:
                    strategy = next(iter(strategies))
                    cash_issues = _comparison_slot_gaps(group, original_gaps[slot], slot in comparison_overlaps,
                                                       cutoff, expected_strategy=strategy)
                    if not cash_issues:
                        try:
                            record, cash_issues = _closed_slot_cash_record(group, evidence, results)
                            if record is not None:
                                cash_records.append(dict(record, strategy=strategy))
                        except (ValueError, KeyError, TypeError, OverflowError):
                            cash_issues = {"conflicting_slot_cash_evidence"}
                    cash_gaps.update(cash_issues)
            booked += 1
            timed_booked += int(timed)
            scheduled_booked += int(scheduled)
            available_booked += int(available)
            for side, result in results:
                reason = result.reason
                category = reason if reason in ("Cross rebalance-out", "Cross neutrality",
                                                "Cross disaster-stop", "Cross neutrality-guard",
                                                "Cross daily-loss killswitch") else "other"
                exits[side][category] += 1
                funding.update(result.funding)
                partials += result.partials
                if result.entry_gap:
                    issues.add(result.entry_gap)
            gaps.update(issues)
            if not issues:
                paired += 1
                for side, result in results:
                    entry_costs[side].append(result.entry)
                    if result.terminal_exit is not None:
                        terminal_exit_costs[side].append(result.terminal_exit)
                    elif result.terminal_exit_gap is not None:
                        terminal_exit_gaps[result.terminal_exit_gap] += 1
                    if result.selected_rank is not None:
                        ranks_by_side[side][str(result.selected_rank)] += 1
                missing_ranks = {result.rank_gap for _, result in results if result.rank_gap}
                rank_gaps.update(missing_ranks)
                ranked_slots += int(not missing_ranks)
                schemas = {result.feature_schema for _, result in results}
                if None not in schemas:
                    prefills += 1
                    feature_schemas[str(next(iter(schemas))) if len(schemas) == 1 else "mixed"] += 1
                builds = _execution_builds(result for _, result in results)
                failures, identities, _ = builds
                if not failures and len(identities) == 1:
                    build_id, manifest = next(iter(identities))
                    deployments[(build_id, manifest)] += 1
                if comparison_build is not None:
                    count_baseline_openings(slot, dict(zip(
                        group["entries"], (result for _, result in results), strict=True)), builds)
                build_gaps.update(failures)
                missing_exits = {result.exit_gap for _, result in results if result.exit_gap}
                exit_gaps.update(missing_exits)
                if not missing_exits:
                    roundtrips += 1
                    shared, _ = _combine_fragment_builds([result.exit_build for _, result in results],
                                                         "missing_exit_origin_build")
                    if shared is not None:
                        bound_exits += 1
                    for side, result in results:
                        exit_costs[side].append(result.exit)
        report = dict(kind="observed_cross_sim_inventory_v1", scope=scope, as_of=as_of.isoformat(),
                     inventory_basis="current_journal_slots" if window is None else "whole_original_utc_slots",
                     slots=selected_slots, topups=topups,
                    retained_memberships=retained, fully_booked_slots=booked,
                    retained_memberships_linked_to_original_booking=retained_linked,
                    slots_with_all_retained_generations_linked=retained_slots_linked,
                    retained_membership_gaps=retained_gaps,
                     whole_basket_booking_evidence={
                         "nonempty_slots": whole_book_slots,
                         "slots_committed_by_cutoff": whole_book_timed_slots,
                         "new_booked_openings_by_side": whole_book_new,
                         "retained_memberships_by_side": whole_book_retained,
                         "gaps": whole_book_gaps,
                         "slot_commit_time_gaps": whole_book_time_gaps,
                         "slot_cashflow_attribution_verified": False,
                     },
                    retention_basis="original_generation_and_remaining_margin_at_booked_time_boundary",
                    journal_slots_committed_by_cutoff=timed_slots,
                    fully_booked_slots_with_commit_by_cutoff=timed_booked,
                    journal_cutoff_basis="original_commit_interval_from_later_snapshot",
                    slot_commit_time_gaps=time_gaps,
                     slots_with_original_schedule=scheduled_slots,
                     fully_booked_slots_with_original_schedule=scheduled_booked,
                     original_schedule_intervals_seconds=schedule_intervals,
                     slot_schedule_gaps=schedule_gaps,
                    journal_slots_with_witness_observed_by_cutoff=available_slots,
                    fully_booked_slots_with_witness_observed_by_cutoff=available_booked,
                    slot_availability_gaps=availability_gaps,
                    slots_with_entry_costs=paired, booked_partial_exits=partials, exits=exits,
                    entry_cost_legs={side: len(samples) for side, samples in entry_costs.items()},
                    mean_entry_bps_per_leg=_means(entry_costs),
                    slots_with_roundtrip_costs=roundtrips, exit_cost_gaps=exit_gaps,
                    slots_with_same_exit_origin_build=bound_exits,
                    slots_with_prefill_features=prefills, prefill_slots_by_schema=feature_schemas,
                    selected_rank_basis="executed_entries_in_their_original_operation_selected_side",
                    slots_with_selected_rank_agreement=ranked_slots,
                    selected_rank_legs=ranks_by_side, selected_rank_gaps=rank_gaps,
                    slots_with_all_original_rankings=slots_with_original_rankings,
                    original_ranked_operation_sizes=ranked_operation_sizes,
                    original_ranking_gaps=original_ranking_gaps,
                    slots_with_all_original_rankings_observed_by_cutoff=slots_with_cutoff_rankings,
                    original_ranking_availability_gaps=ranking_availability_gaps,
                    retention_selection_diagnostic={
                        "variant": "retention_buffer3",
                        "basis": "one_step_from_original_frozen_plan_membership",
                        "compared_rebalances": retention_comparisons,
                        "rebalances_with_different_targets": retention_target_changes,
                        "target_memberships": retention_target_effects,
                        "action_cost_coverage": retention_action_coverage,
                        "mean_baseline_reference_bps": {
                            kind: _means(by_side) for kind, by_side in retention_reference_costs.items()},
                        "original_cost_reference_gaps": retention_cost_gaps,
                        "gaps": retention_selection_gaps,
                        "execution_or_net_effect_verified": False,
                    },
                    original_ranking_basis="retrospective_commit_bound_ranked_signal_inputs",
                    slots_with_same_execution_build=sum(deployments.values()),
                    execution_build_slots={build + "/" + digest: count
                                           for (build, digest), count in sorted(deployments.items())},
                    execution_build_gaps=build_gaps,
                    exit_cost_legs={side: len(samples) for side, samples in exit_costs.items()},
                     exit_cost_aggregation_basis="filled_exit_notional_weighted_per_position",
                    mean_exit_bps_per_leg=_means(exit_costs),
                    terminal_exit_depth_legs={side: len(samples) for side, samples in terminal_exit_costs.items()},
                    mean_terminal_exit_bps_per_leg=_means(terminal_exit_costs),
                    terminal_exit_depth_leg_gaps=terminal_exit_gaps,
                    funding_fragments=funding, slot_gaps=gaps, missing_tables=missing,
                    fit_qualified=0, promotion_eligible=False, research_only=True,
                    outstanding=["slot_commit_time", "ranking_coverage", "strategy_build",
                                 "partial_fills", "neutrality", "funding_validation",
                                 "partial_exit_execution_costs", "replay_comparison"])
        if window is not None:
            report["slot_window_gaps"] = window_gaps
            report["slot_window"] = {
                name: point.astimezone(timezone.utc).isoformat()
                for name, point in zip(("start", "end"), slot_window, strict=True)
            }
            report["slot_booked_funding_estimate"] = {
                "basis": "retrospective_booked_current_rate_model_in_original_utc_slots",
                "qualifying_fragment_slot_pairs": {side: len(values) for side, values in slot_funding_values.items()},
                "settlement_fragment_counts": {
                    side: sum(count for count, _ in values) for side, values in slot_funding_values.items() if values
                },
                "booked_estimate_usdt": {
                    side: math.fsum(value for _, value in values)
                    for side, values in slot_funding_values.items() if values
                },
                "evidence_gaps": slot_funding_gaps,
                "selected_slots_without_complete_membership": selected_slots - whole_book_slots,
                "account_payments_verified": False,
                "slot_net_performance_verified": False,
            }
            if action_conflicts:
                action_gaps["repeated_slot_execution_action"] += len(action_conflicts)
            action_report, booked_exit_report = {}, {}
            for kind in ("opening", "terminal_exit", "partial_exit_booking"):
                fees = {side: [] for side in exits}
                samples = {side: [] for side in exits}
                notionals = {side: [] for side in exits}
                booked_notionals = {side: [] for side in exits}
                price_pnl = {side: [] for side in exits}
                price_pnl_less_fees = {side: [] for side in exits}
                reasons = {side: Counter() for side in exits}
                for identity, action in action_costs.items():
                    if identity[0] == kind and identity not in action_conflicts:
                        side = action.side
                        if action.costs is not None or kind == "partial_exit_booking":
                            fees[side].append(action.fee)
                            if action.costs is not None:
                                samples[side].append(action.costs)
                                notionals[side].append(action.notional)
                        if action.price_pnl is not None:
                            booked_notionals[side].append(action.notional)
                            price_pnl[side].append(action.price_pnl)
                            price_pnl_less_fees[side].append(action.price_pnl - action.fee)
                            reasons[side][action.reason] += 1
                action_report[kind] = {
                    "actions": {side: len(fees[side]) for side in exits},
                    "witnessed_fees_usdt": {side: math.fsum(values) for side, values in fees.items() if values},
                    "mean_bps_per_action": _means(samples),
                }
                if kind != "partial_exit_booking" or any(notionals.values()):
                    action_report[kind]["witnessed_turnover_usdt"] = {
                        side: math.fsum(values) for side, values in notionals.items() if values
                    }
                if kind == "partial_exit_booking" and any(samples.values()):
                    action_report[kind]["depth_actions"] = {side: len(values) for side, values in samples.items()}
                if kind != "opening":
                    booked_exit_report[kind] = {
                        "booked_turnover_usdt": {
                            side: math.fsum(values) for side, values in booked_notionals.items() if values
                        },
                        "exit_reason_counts": {side: dict(sorted(counts.items()))
                                               for side, counts in reasons.items() if counts},
                        "price_pnl_usdt": {side: math.fsum(values) for side, values in price_pnl.items() if values},
                        "price_pnl_less_exit_fees_usdt": {
                            side: math.fsum(values) for side, values in price_pnl_less_fees.items() if values
                        },
                    }
            action_report["partial_exit_booking"]["basis"] = "booked_second_and_fee_less_allocated_entry_fee"
            report["slot_execution_cost_evidence"] = {
                "basis": "retrospective_original_utc_slots_of_booked_baskets",
                **action_report,
                "evidence_gaps": action_gaps,
                "selected_slots_without_complete_membership": selected_slots - whole_book_slots,
                "slot_schedule_available_at_cutoff_verified": False,
                "slot_funding_attribution_verified": False,
                "slot_net_performance_verified": False,
            }
            report["slot_booked_exit_cashflow"] = {
                "basis": "booked_entry_to_exit_price_pnl_at_exit_excluding_funding_and_entry_fees",
                "slot_time_basis": "observed_exit_fill_or_whole_booked_second",
                **booked_exit_report,
                "evidence_gaps": action_gaps,
                "selected_slots_without_complete_membership": selected_slots - whole_book_slots,
                "slot_net_performance_verified": False,
            }
            report["slot_committed_allocation_evidence"] = {
                "basis": "margin_times_leverage_from_committed_booked_membership_including_topups",
                "slots": len(slot_allocations),
                "mean_notional_usdt": {
                    name: math.fsum(row[name] / len(slot_allocations) for row in slot_allocations)
                    for name in slot_allocations[0]
                } if slot_allocations else {},
                "max_abs_net_notional_usdt": max((abs(row["net"]) for row in slot_allocations), default=None),
                "evidence_gaps": allocation_gaps,
                "selected_slots_without_complete_membership": selected_slots - whole_book_slots,
                "continuous_exposure_verified": False,
            }
        if comparison_build is not None:
            report["baseline_manifest_tag_coverage"] = dict(
                slots=tagged_slots, booked_position_ids=tagged_positions,
                utc_slot_days=len(tagged_days), gaps=comparison_gaps,
                baseline_loaded_roles_verified=False, independence_verified=False, holdout_integrity_verified=False,
            )
        if expected_roles is not None:
            report["baseline_role_coverage"] = dict(
                slots=role_slots, booked_position_ids=role_positions, utc_slot_days=len(role_days),
                mismatched_roles=mismatched_roles, exact_role_match_required=True,
            )
        if closed_slot_cash:
            report["closed_slot_cash_evidence"] = dict(
                basis="original_sim_cash_of_baskets_opened_and_closed_within_one_slot",
                funding_basis="booked_public_funding_estimate",
                qualified_slots=len(cash_records), rejected_slots=selected_slots - len(cash_records),
                gaps=cash_gaps, slots=cash_records, training_qualified=False,
                carry_boundary_marks=dict(linked_by_side=boundary_links, gaps=boundary_gaps,
                                          quantities_and_cashflows_verified=False),
                carry_boundary_inventory=dict(valuations=boundary_inventory, gaps=quantity_gaps,
                                              basis="exact_sim_fills_and_original_hourly_close_at_slot_boundary",
                                              execution_build_verified=False),
            )
        if marked_slot_net:
            report["marked_slot_net_evidence"] = dict(
                basis="original_sim_fills_and_hourly_boundary_inventory_with_booked_funding_model",
                exit_breakdown_basis="booked_entry_to_exit_fragment_cashflows_grouped_by_fill_slot",
                selection_basis="retrospective_complete_position_lifecycles_by_cutoff",
                qualified_slots=len(net_records), rejected_slots=selected_slots - len(net_records),
                unresolved_slot_schedules=window_gaps["slot_window_unknown"],
                gaps=net_gaps, slots=net_records, training_qualified=False, paired_comparison_qualified=False,
            )
        if slot_decision_strategy is not None:
            report["slot_decision_inventory"] = dict(strategy=slot_decision_strategy, slots=decision_slots,
                unresolved_slot_schedules=window_gaps["slot_window_unknown"],
                overlapping_window_boundaries=window_gaps["overlapping_slot_window_boundary"])
        budget.check()
        return report
    except sqlite3.OperationalError as exc:
        error = exc
        if (getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_INTERRUPT
                and budget is not None and budget.interrupted_by_deadline):
            error = EvidenceReadBudgetExceeded("time")
            raise error from exc
        raise
    except BaseException as exc:
        error = exc
        raise
    finally:
        _finish_bounded_read_transaction(conn, error)
