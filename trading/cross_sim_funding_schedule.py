"""Optional preimage of a booked CROSS SIM current-rate funding model."""

from contextlib import closing
from hashlib import sha256
import json
import math
import time

from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence


_MAX_BYTES = 1024
_FIELDS = {"symbol", "funding_rate", "interval_sec", "anchor_sec", "modeled_settlements"}
_JOIN = "public_current_schedule_sha256"
_VENUES = {"bitget", "mexc", "binance", "binanceusdm"}


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(raw):
    return sha256(raw.encode("utf-8")).hexdigest()


def _key(venue, evidence):
    return _digest(_canonical(["cross-sim-funding-schedule-v1", venue, evidence]))


def _validated_schedule(venue, evidence, schedule):
    if (venue not in _VENUES or evidence["status"] != "estimated_public_model"
            or evidence["model_basis"] != "entry_notional_current_rate_schedule_v1"
            or evidence["binding"]["bot_name"] != "CROSS" or evidence["binding"]["mode"] != "SIM"
            or not evidence["binding"]["entry_id"]
            or type(schedule) is not dict or set(schedule) not in (_FIELDS, _FIELDS | {_JOIN})
            or schedule["symbol"] != evidence["binding"]["symbol"] + "/USDT:USDT"):
        raise ValueError("invalid CROSS SIM funding schedule binding")
    raw = _canonical(schedule)
    if len(raw.encode("utf-8")) > _MAX_BYTES or _digest(raw) != evidence["coverage"]["source_sha256"]:
        raise ValueError("CROSS SIM funding schedule digest conflict")
    rate, interval, anchor, count = (schedule[k] for k in (
        "funding_rate", "interval_sec", "anchor_sec", "modeled_settlements"))
    if (type(rate) not in (float, int) or not math.isfinite(rate)
            or type(interval) not in (float, int) or not 300 <= interval <= 86400
            or type(anchor) not in (float, int) or not 0 < anchor < 253402300800
            or type(count) is not int or count < 0):
        raise ValueError("invalid CROSS SIM funding schedule operands")
    return raw


def publish_schedule(venue, evidence, schedule):
    """Called by fresh original SIM closes after the legacy accounting WAL."""
    from core.database import DB_PATH
    from sqlite_safety import commit_sqlite_before_deadline, execute_sqlite_before_deadline, open_sqlite_rw

    raw = _validated_schedule(venue, evidence, schedule)
    deadline = time.monotonic() + .05
    with closing(open_sqlite_rw(DB_PATH, timeout=.05, deadline=deadline)) as conn:
        execute_sqlite_before_deadline(
            conn, deadline,
            "INSERT INTO sim_trade_close_origin(fragment_sha256,proof,proof_sha256) VALUES (?,?,?) "
            "ON CONFLICT(fragment_sha256) DO NOTHING", (_key(venue, evidence), raw, _digest(raw)),
        ).close()
        commit_sqlite_before_deadline(conn, deadline)


def booked_funding_in_slot(connection, venue, trade, opened, closed, start, end):
    """Reconstruct the model on (opened, closed] intersected with [start, end)."""
    if not opened < end or not start <= closed or closed <= opened:
        return None, None
    evidence = decode_funding_evidence(trade["funding_evidence_json"])
    if evidence is None or evidence["status"] != "estimated_public_model":
        return None, "missing_booked_funding_model"
    serialize_funding_evidence(
        evidence, bot_name="CROSS", mode_is_sim=True, is_futures=True, is_partial=bool(trade["is_partial"]),
        **{k: trade[k] for k in ("symbol", "entry_id", "buy_time", "sell_time", "exchange_order_id", "funding_paid")},
    )
    row = connection.execute(
        "SELECT CASE WHEN length(CAST(proof AS BLOB))<=? THEN proof END, "
        "CASE WHEN length(CAST(proof_sha256 AS BLOB))=64 THEN proof_sha256 END "
        "FROM main.sim_trade_close_origin WHERE fragment_sha256=?", (_MAX_BYTES, _key(venue, evidence)),
    ).fetchone()
    if row is None:
        return None, "missing_booked_funding_schedule"
    raw, digest = row
    if type(raw) is not str or _digest(raw) != digest:
        raise ValueError("invalid stored CROSS SIM funding schedule")
    schedule = json.loads(raw)
    if _validated_schedule(venue, evidence, schedule) != raw:
        raise ValueError("noncanonical CROSS SIM funding schedule")
    interval = round(schedule["interval_sec"] * 1000)
    anchor = round(schedule["anchor_sec"] * 1000)
    if interval / 1000 != schedule["interval_sec"] or anchor / 1000 != schedule["anchor_sec"]:
        return None, "funding_schedule_precision_unavailable"
    first = (opened - anchor) // interval + 1
    last = (closed - anchor) // interval
    if last - first + 1 != schedule["modeled_settlements"]:
        raise ValueError("CROSS SIM modeled settlement count conflict")
    notional = evidence["allocation"]["fragment_base_quantity"] * trade["buy_price"]
    if not math.isclose(notional, trade["invested_usdt"] * trade["leverage"], rel_tol=1e-6, abs_tol=1e-4):
        raise ValueError("CROSS SIM funding notional conflict")
    per_settlement = {"LONG": 1, "SHORT": -1}[trade["position_type"]] * notional * schedule["funding_rate"]
    if not math.isclose(per_settlement * schedule["modeled_settlements"], trade["funding_paid"],
                        rel_tol=1e-9, abs_tol=1e-9):
        raise ValueError("CROSS SIM booked funding cost conflict")
    slot_first = max(first, (start - 1 - anchor) // interval + 1)
    slot_last = min(last, (end - 1 - anchor) // interval)
    count = max(0, slot_last - slot_first + 1)
    return (count, per_settlement * count), None
