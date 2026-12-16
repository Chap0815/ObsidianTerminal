"""Hourly boundary marks from the original isolated CROSS SIM universe read."""

import math


def freeze_boundary_marks(observation, prices, symbols, plan, slot):
    if (observation is None or observation[0] is not prices or observation[1] is not symbols
            or plan["kind"] != "rebalance"):
        return None
    _, _, boundary, requested_after, observed_by, source_marks = observation
    interval = plan["sim_retention"]["schedule_seconds"]
    if boundary != slot * interval * 1000:
        return None
    marks = {
        leg["entry_id"]: source_marks[leg["base"]]
        for leg in plan["retained"] + plan["closes"] if leg["base"] in source_marks
    }
    if not marks:
        return None
    return dict(boundary_ms=boundary, candle_open_ms=boundary - 3_600_000,
                requested_after_ms=requested_after, observed_by_ms=observed_by, marks_by_entry=marks)


def validate_boundary_marks(plan, slot):
    retention = plan["sim_retention"]
    marks = retention.get("boundary_marks")
    if marks is None:
        return None
    if (plan["kind"] != "rebalance" or type(marks) is not dict
            or set(marks) != {"boundary_ms", "candle_open_ms", "requested_after_ms", "observed_by_ms", "marks_by_entry"}):
        raise ValueError("invalid CROSS SIM boundary marks")
    boundary, requested, observed = (marks[key] for key in ("boundary_ms", "requested_after_ms", "observed_by_ms"))
    if (any(type(value) is not int for value in (boundary, requested, observed))
            or boundary != slot * retention["schedule_seconds"] * 1000
            or type(marks["candle_open_ms"]) is not int or marks["candle_open_ms"] != boundary - 3_600_000
            or not 0 < boundary <= requested <= observed < min(boundary + 3_600_000, 253402300799000)):
        raise ValueError("CROSS SIM boundary mark timing differs")
    by_entry = marks["marks_by_entry"]
    prior = {leg["entry_id"]: leg["base"] for leg in plan["retained"] + plan["closes"]}
    if type(by_entry) is not dict or not by_entry or not by_entry.keys() <= prior.keys():
        raise ValueError("CROSS SIM boundary mark generation differs")
    for identity, mark in by_entry.items():
        base = prior[identity]
        if (type(mark) is not dict or set(mark) != {"symbol", "price"} or mark["symbol"] != f"{base}/USDT:USDT"
                or type(mark["price"]) not in (int, float) or not math.isfinite(mark["price"]) or mark["price"] <= 0):
            raise ValueError("CROSS SIM boundary market mark differs")
        if base in plan["signal_prices"] and (not plan["signal_prices"][base]
                or plan["signal_prices"][base][-1] != mark["price"] or plan["symbol_map"][base] != mark["symbol"]):
            raise ValueError("CROSS SIM boundary mark differs from frozen signal")
    return marks


def read_boundary_marks(row, receipt, schedule, schedule_observed_by, cutoff):
    """Return marks bound to the original slot and available by the requested cutoff."""
    from trading.cross_rebalance_journal import _risk

    if row["plan"]["version"] != 3 or row["phase"] != "COMMITTED" or not row["scope"].startswith("SIM:"):
        return None
    marks = validate_boundary_marks(row["plan"], _risk(row["target_risk"])["slot"])
    if (marks is None or receipt is None or schedule is None or schedule_observed_by is None
            or schedule[0] != marks["boundary_ms"]
            or not marks["requested_after_ms"] <= receipt[0] <= receipt[1] < schedule[1]
            or marks["observed_by_ms"] > receipt[1]
            or not receipt[1] <= schedule_observed_by <= cutoff):
        return None
    if marks["observed_by_ms"] > receipt[0]:
        from trading.cross_sim_slot_time import _retention_commit_floor

        # The validated commit receipt binds the frozen plan (including these
        # observations) and the floor stored by the original final transaction.
        if (row["plan"]["sim_retention"].get("receipt_floor_required") is not True
                or _retention_commit_floor(row) != receipt[0]):
            return None
    return marks
