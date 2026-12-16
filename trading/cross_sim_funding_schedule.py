"""Optional preimage of a booked CROSS SIM current-rate funding model."""

from hashlib import sha256
import json
import math

from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence, validate_funding_evidence


_MAX_BYTES = 1024
_FIELDS = {"symbol", "funding_rate", "interval_sec", "anchor_sec", "modeled_settlements"}
_JOIN = "public_current_schedule_sha256"
_VENUES = {"bitget", "mexc", "binance", "binanceusdm"}
PENDING_FIELD = "accounting_pending_cross_sim_funding_schedule"
PARTIALS_FIELD = "accounting_pending_cross_sim_partial_funding_schedules"


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(raw):
    return sha256(raw.encode("utf-8")).hexdigest()


def _key(venue, evidence):
    return _digest(_canonical(["cross-sim-funding-schedule-v1", venue, evidence]))


def _validated_schedule(venue, evidence, schedule):
    if (type(venue) is not str or venue not in _VENUES or evidence["status"] != "estimated_public_model"
            or evidence["model_basis"] != "entry_notional_current_rate_schedule_v1"
            or evidence["binding"]["bot_name"] != "CROSS" or evidence["binding"]["mode"] != "SIM"
            or not evidence["binding"]["entry_id"]
            or type(schedule) is not dict or set(schedule) not in (_FIELDS, _FIELDS | {_JOIN})
            or schedule["symbol"] != evidence["binding"]["symbol"] + "/USDT:USDT"):
        raise ValueError("invalid CROSS SIM funding schedule binding")
    rate, interval, anchor, count = (schedule[k] for k in (
        "funding_rate", "interval_sec", "anchor_sec", "modeled_settlements"))
    if (type(rate) not in (float, int) or not math.isfinite(rate)
            or type(interval) not in (float, int) or not 300 <= interval <= 86400
            or type(anchor) not in (float, int) or not 0 < anchor < 253402300800
            or type(count) is not int or count < 0):
        raise ValueError("invalid CROSS SIM funding schedule operands")
    joined = schedule.get(_JOIN)
    if _JOIN in schedule and (type(joined) is not str or len(joined) != 64
                              or any(char not in "0123456789abcdef" for char in joined)):
        raise ValueError("invalid CROSS SIM public funding join")
    raw = _canonical(schedule)
    if len(raw.encode("utf-8")) > _MAX_BYTES or _digest(raw) != evidence["coverage"]["source_sha256"]:
        raise ValueError("CROSS SIM funding schedule digest conflict")
    return raw


def freeze_schedule(venue, evidence, schedule):
    """Copy the model's source preimage into the original close WAL if it binds."""
    try:
        _validated_schedule(venue, evidence, schedule)
    except (KeyError, TypeError, ValueError):
        return None
    return dict(venue=venue, schedule=dict(schedule))


def _partial_funding_key(fragment):
    try:
        evidence = validate_funding_evidence(fragment.get("funding_evidence"))
        return _digest(_canonical(evidence))
    except (KeyError, TypeError, ValueError):
        return None


def partial_schedule_from_wal(position, fragment):
    schedules = position.get(PARTIALS_FIELD)
    return schedules.get(_partial_funding_key(fragment)) if type(schedules) is dict else None


def partial_schedule_wal_fields(position, pending, *, fresh=None):
    """Keep schedule operands beside the legacy partial-booking dictionaries."""
    schedules = {}
    previous = position.get(PARTIALS_FIELD)
    for fragment in pending:
        source = _partial_funding_key(fragment)
        frozen = previous.get(source) if type(previous) is dict else None
        if source is not None and frozen is not None:
            schedules[source] = frozen
    if fresh is not None and (source := _partial_funding_key(pending[-1])) is not None:
        schedules[source] = fresh
    return {PARTIALS_FIELD: schedules} if schedules or PARTIALS_FIELD in position else {}


def stage_booked_schedule(connection, trade, frozen):
    """Publish the preimage only with the matching first financial insert."""
    if type(frozen) is not dict or set(frozen) != {"venue", "schedule"}:
        raise ValueError("invalid frozen CROSS SIM funding schedule")
    venue, schedule = frozen["venue"], frozen["schedule"]
    evidence = decode_funding_evidence(trade["funding_evidence_json"])
    raw = _validated_schedule(venue, evidence, schedule)
    connection.execute(
        "INSERT INTO sim_trade_close_origin(fragment_sha256,proof,proof_sha256) VALUES (?,?,?) "
        "ON CONFLICT(fragment_sha256) DO NOTHING", (_key(venue, evidence), raw, _digest(raw)),
    )


def booked_funding_in_slot(connection, venue, trade, opened, closed, start, end, *, exact_times=None, time_bounds=None,
                           frozen_observations=None, fragment=None):
    """Reconstruct the model on (opened, closed] intersected with [start, end)."""
    if exact_times is None:
        if not opened < end or not start <= closed or closed <= opened:
            return None, None
    elif not exact_times[0] < end or not start <= exact_times[1] or exact_times[1] <= exact_times[0]:
        return None, None
    evidence = decode_funding_evidence(trade["funding_evidence_json"])
    if evidence is None or evidence["status"] != "estimated_public_model":
        return None, "missing_booked_funding_model"
    serialize_funding_evidence(
        evidence, bot_name="CROSS", mode_is_sim=True, is_futures=True, is_partial=bool(trade["is_partial"]),
        **{k: trade[k] for k in ("symbol", "entry_id", "buy_time", "sell_time", "exchange_order_id", "funding_paid")},
    )
    if frozen_observations is None:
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
    else:
        observed = frozen_observations.get(fragment["trade_id"])
        if observed is None:
            return None, "missing_frozen_funding_observation"
        if (observed.facts_sha256 != fragment["facts_sha256"]
                or observed.evidence_sha256 != _digest(_canonical(evidence))
                or exact_times is None
                or not exact_times[1] <= observed.observed_by_ms <= fragment["available_by_ms"]):
            return None, "frozen_funding_observation_fragment_mismatch"
        schedule = observed.schedule
        try:
            _validated_schedule(venue, evidence, schedule)
        except (KeyError, TypeError, ValueError, OverflowError):
            return None, "frozen_funding_schedule_differs_from_booking"
    interval = round(schedule["interval_sec"] * 1000)
    anchor = round(schedule["anchor_sec"] * 1000)
    if interval / 1000 != schedule["interval_sec"] or anchor / 1000 != schedule["anchor_sec"]:
        return None, "funding_schedule_precision_unavailable"
    first = (opened - anchor) // interval + 1
    last = (closed - anchor) // interval
    if last - first + 1 != schedule["modeled_settlements"]:
        raise ValueError("CROSS SIM modeled settlement count conflict")
    if exact_times is not None:
        exact_opened, exact_closed = exact_times
        exact_first = math.floor((exact_opened - anchor) / interval) + 1
        exact_last = math.floor((exact_closed - anchor) / interval)
        if (first, last) != (exact_first, exact_last) and (first <= last or exact_first <= exact_last):
            return None, "booked_funding_fill_time_conflict"
    if time_bounds is not None and any(
        math.floor((lower - anchor) / interval) != math.floor((upper - anchor) / interval)
        for lower, upper in time_bounds
    ):
        return None, "booked_funding_execution_interval_overlaps_settlement"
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
