"""Forward-only availability of exact persisted SIM financial fragments.

Pure reads on a caller-owned SQLite transaction; no I/O fallback or clock.
This family does not alter entry/markout facts or certify campaign completion.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math

from trading.sim_evidence_availability import CLOCK_BOUND_KIND

FRAGMENT_SCHEMA = 1
MAX_FRAGMENT_BYTES = 64 * 1024
MAX_FIELD_BYTES = 16 * 1024
TRADE_FIELDS = (
    "id", "bot_name", "symbol", "buy_price", "sell_price", "buy_time", "sell_time",
    "profit_pct", "profit_usdt", "invested_usdt", "reason", "rsi_15m", "rsi_1h",
    "rsi_4h", "change_pct", "hour_of_day", "day_of_week", "is_win", "is_partial",
    "btc_trend", "fear_greed", "is_futures", "position_type", "leverage",
    "liquidation_price", "funding_paid", "funding_evidence_json", "fees_usdt",
    "mfe_pct", "mae_pct", "giveback_pct", "is_sim", "mode_source",
    "entry_quality_score", "entry_quality_label", "entry_quality_reasons", "entry_id",
    "exchange_order_id",
)


def _canonical(value):
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"),
                         ensure_ascii=False, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError, OverflowError) as exc:
        raise ValueError("invalid trade fragment facts") from exc
    if len(raw) > MAX_FRAGMENT_BYTES:
        raise ValueError("trade fragment facts exceed read budget")
    return raw


def _trade_id(value):
    if type(value) is not int or not 0 < value <= 2**63 - 1:
        raise ValueError("trade fragment id is invalid")
    return value


def read_bounded_trade_fragment_row(connection, trade_id, fields):
    identity = _trade_id(trade_id)
    lengths = [f"COALESCE(length(CAST({field} AS BLOB)),0)" for field in fields]
    bounds = " AND ".join(f"{length}<=?" for length in lengths)
    sql = ("SELECT " + ",".join(fields) + " FROM main.trades WHERE id=? AND "
           + bounds + " AND (" + "+".join(lengths) + ")<=? LIMIT 2")
    cursor = connection.execute(sql, (identity, *([MAX_FIELD_BYTES] * len(lengths)), MAX_FRAGMENT_BYTES))
    rows = cursor.fetchmany(2)
    if len(rows) != 1:
        raise ValueError("trade fragment is missing or exceeds read budget")
    return dict(zip(fields, rows[0], strict=True))


def read_trade_fragment_facts(connection, trade_id, *, bot_name="FUTURES (SIM)"):
    """Read one stable row in the caller's exact journal namespace."""
    if type(bot_name) is not str or bot_name not in ("FUTURES (SIM)", "CROSS (SIM)"):
        raise ValueError("trade fragment scope is unsupported")
    identity = _trade_id(trade_id)
    row = read_bounded_trade_fragment_row(connection, identity, TRADE_FIELDS)
    if (_trade_id(row["id"]) != identity or row["bot_name"] != bot_name
            or type(row["is_sim"]) is not int or row["is_sim"] != 1
            or type(row["is_futures"]) is not int or row["is_futures"] != 1
            or row["position_type"] not in {"LONG", "SHORT"}
            or not isinstance(row["entry_id"], str) or not row["entry_id"]
            or row["is_partial"] not in (0, 1)):
        raise ValueError("trade fragment scope is unsupported")
    facts = {"schema_version": FRAGMENT_SCHEMA, "kind": "sim_trade_fragment_financials",
             "trade_id": identity, "trade": row}
    _canonical(facts)
    return facts


def trade_fragment_facts_digest(facts):
    if (type(facts) is not dict or set(facts) != {"schema_version", "kind", "trade_id", "trade"}
            or type(facts["schema_version"]) is not int or facts["schema_version"] != FRAGMENT_SCHEMA
            or facts["kind"] != "sim_trade_fragment_financials" or type(facts["trade"]) is not dict
            or set(facts["trade"]) != set(TRADE_FIELDS)
            or _trade_id(facts["trade_id"]) != _trade_id(facts["trade"]["id"])):
        raise ValueError("trade fragment facts identity is invalid")
    return hashlib.sha256(_canonical(facts)).hexdigest()


def trade_fragment_minimum_time_ms(facts):
    values = []
    for field in ("buy_time", "sell_time"):
        stamp = datetime.fromisoformat(facts["trade"][field])
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=timezone.utc)
        values.append(stamp.timestamp() * 1000)
    if not all(math.isfinite(value) and value > 0 for value in values):
        raise ValueError("trade fragment time is invalid")
    return max(values)


def validate_trade_fragment_proof(proof, facts, *, cutoff_ms=None, bot_name="FUTURES (SIM)"):
    if proof is None or proof.get("clock_bound_kind") is None:
        return "unproven_trade_fragment_availability"
    try:
        row = facts["trade"]
        if (type(bot_name) is not str or bot_name not in ("FUTURES (SIM)", "CROSS (SIM)")
                or row["bot_name"] != bot_name
                or type(proof.get("schema_version")) is not int or proof["schema_version"] != FRAGMENT_SCHEMA
                or proof.get("state") != "ACKED" or proof.get("clock_bound_kind") != CLOCK_BOUND_KIND
                or proof.get("witness_kind") not in {"commit_ack", "recovery_read"}
                or _trade_id(proof.get("trade_id")) != _trade_id(facts["trade_id"])
                or type(proof.get("is_sim")) is not int or proof["is_sim"] != 1
                or tuple(proof.get(key) for key in ("entry_id", "bot_name", "is_sim"))
                   != tuple(row[key] for key in ("entry_id", "bot_name", "is_sim"))
                or proof.get("facts_sha256") != trade_fragment_facts_digest(facts)):
            return "invalid_trade_fragment_availability"
        available = proof.get("available_by_ms")
        if (type(available) not in (int, float) or not math.isfinite(available)
                or available < trade_fragment_minimum_time_ms(facts)):
            return "invalid_trade_fragment_availability"
        if cutoff_ms is not None:
            if type(cutoff_ms) not in (int, float) or not math.isfinite(cutoff_ms) or cutoff_ms <= 0:
                return "invalid_trade_fragment_availability"
            if available > cutoff_ms:
                return "late_trade_fragment_availability"
    except (KeyError, TypeError, ValueError, OverflowError):
        return "invalid_trade_fragment_availability"
    return None


class SimFragmentsUnavailable(ValueError):
    """The snapshot cannot prove a complete booked position."""


def _futures_sim_terminal_tie_order(connection, campaign, fragments):
    """Use only nonoverlapping original fill intervals for a tied closing second."""
    from trading.futures_sim_close_build import read_futures_sim_close_build
    from trading.profit_research_runner import _utc_datetime

    terminal = next(index for index, row in enumerate(campaign) if row["is_partial"] == 0)
    stamp = campaign[terminal]["sell_time"]
    # A book-order conflict can be repaired only within the terminal second.
    if campaign[-1]["sell_time"] != stamp:
        return None
    try:
        second = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None
    if second.strftime("%Y-%m-%d %H:%M:%S") != stamp:
        return None
    second = second.replace(tzinfo=timezone.utc)
    second_ms = second.timestamp() * 1000
    preceding = []
    tied = []
    for index, (row, fragment) in enumerate(zip(campaign, fragments, strict=True)):
        if row["sell_time"] != stamp:
            closed_at = _utc_datetime(row["sell_time"])
            if closed_at is None or closed_at >= second:
                return None
            preceding.append((closed_at, index))
            continue
        facts = {"trade": row, "trade_id": fragment["trade_id"]}
        build = read_futures_sim_close_build(connection, facts, fragment["facts_sha256"])
        origin = build["origin"] if build else None
        quote = origin.get("exit_quote") if origin else None
        if quote is None:
            return None
        lower, upper = quote["fill_lower_ms"], quote["fill_upper_ms"]
        if not (second_ms <= lower <= upper < second_ms + 1000 and upper <= fragment["available_by_ms"]):
            return None
        tied.append((lower, upper, index))
    tied.sort()
    if tied[-1][2] != terminal or any(a[1] >= b[0] for a, b in zip(tied, tied[1:])):
        return None
    return [index for _, index in sorted(preceding)] + [index for _, _, index in tied]


def read_booked_sim_fragments(connection, entry_id, *, bot_name):
    """Check every fragment of one entry in the caller's read transaction."""
    from trading.capture_replay_validation import _table_exists
    from trading.funding_forward_corpus import _one
    from trading.profit_research_runner import _complete_expectancy_campaign
    from trading.settled_funding_model import MAX_FRAGMENTS

    if not connection.in_transaction or bot_name not in ("FUTURES", "CROSS"):
        raise ValueError("booked SIM fragments require a supported scope and snapshot")
    scope = f"{bot_name} (SIM)"
    identities = connection.execute("SELECT id FROM trades WHERE entry_id=? ORDER BY sell_time,id LIMIT ?",
                                    (entry_id, MAX_FRAGMENTS + 1)).fetchall()
    if not identities:
        raise SimFragmentsUnavailable("missing_closed_campaign")
    if len(identities) > MAX_FRAGMENTS:
        raise ValueError("funding_generation_fragment_budget_exceeded")
    campaign, fragments, fragment_proofs = [], [], []
    for (trade_id,) in identities:
        fragment = read_trade_fragment_facts(connection, trade_id, bot_name=scope)
        proof = _one(connection, "SELECT * FROM sim_trade_fragment_availability WHERE trade_id=?", (trade_id,))
        if proof is None or proof.get("state") == "PENDING":
            raise SimFragmentsUnavailable("missing_fragment_commit_availability")
        reason = validate_trade_fragment_proof(proof, fragment, bot_name=scope)
        if reason:
            raise ValueError(reason)
        campaign.append({**fragment["trade"], "_row_id": trade_id})
        fragments.append({"trade_id": trade_id, "facts_sha256": trade_fragment_facts_digest(fragment),
                          "available_by_ms": proof["available_by_ms"]})
        fragment_proofs.append(proof)
    complete, reason = _complete_expectancy_campaign(campaign, normalized_bot=bot_name, expected_is_sim=1)
    if reason == "terminal_not_last" and bot_name == "FUTURES" and _table_exists(connection, "sim_trade_fragment_build"):
        order = _futures_sim_terminal_tie_order(connection, campaign, fragments)
        if order is not None:
            campaign, fragments, fragment_proofs = (
                [rows[index] for index in order] for rows in (campaign, fragments, fragment_proofs)
            )
            complete, reason = _complete_expectancy_campaign(
                campaign, normalized_bot=bot_name, expected_is_sim=1, terminal_tie_is_proven=True)
    if reason or complete is None:
        raise SimFragmentsUnavailable(reason or "incomplete_funding_campaign")
    return campaign, fragments, fragment_proofs, complete
