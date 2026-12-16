"""Validate an observed CROSS SIM ranking against its original slot plan."""

import hashlib
import json
import math
import sys
from dataclasses import dataclass


MAX_RANK_BYTES = 65536
RETENTION_BUFFER3 = "retention_buffer3"
_RANK_SIGNAL_ROLES = (
    "compute_target_book", "crash_exposure", "lookback_return", "rank_and_select",
    "retention_buffer3_book", "select_retained_ranked_symbols",
)
_RANK_BUILD_ROLES = ("cross_rebalance", "market_target_call", *_RANK_SIGNAL_ROLES)


@dataclass(frozen=True, slots=True)
class SlotRanking:
    input_count: int
    ordered: tuple
    digest: str
    strategy: str = "baseline"
    process_build: dict | None = None


def cross_rank_targets(owner):
    from trading import original_cross_runtime_capture, xsec_signal

    return (("cross_rebalance", owner, "_rebalance_tick"),
            ("market_target_call", original_cross_runtime_capture, "invoke_original_cross_market_derive"),
            *((name, xsec_signal, name) for name in _RANK_SIGNAL_ROLES))


def bind_cross_rank_build(owner, root, build_info):
    from core.cross_bot import CrossBot
    from trading.futures_sim_entry_build import _bind_manifest_roles

    if owner.BOT_NAME != "CROSS" or not CrossBot._uses_research_slot_evidence(owner):
        return None
    return _bind_manifest_roles(root, build_info, cross_rank_targets(owner))


def _observed_rank_build(owner, target):
    from trading.futures_sim_entry_build import _EntryBuild

    host = owner.host
    pin = getattr(host, "_cross_sim_rank_build", None)
    if type(pin) is not _EntryBuild:
        return None
    owner.check(host)
    invoke = target.f_back
    if invoke is None or invoke.f_back is None:
        return None
    rebalance = invoke.f_back
    roles = {role.name: role for role in pin.roles}
    args = invoke.f_locals.get("args")
    prices = target.f_locals.get("prices_by_symbol")
    if (set(roles) != set(_RANK_BUILD_ROLES)
            or not roles["market_target_call"].matches_frame(invoke)
            or invoke.f_locals.get("host") is not host
            or invoke.f_locals.get("role") != "target"
            or invoke.f_locals.get("function") is not roles["compute_target_book"].function
            or rebalance.f_locals.get("invoke_original_cross_market_derive") is not roles["market_target_call"].function
            or rebalance.f_globals.get("compute_target_book") is not roles["compute_target_book"].function
            or type(args) is not tuple or len(args) != 3
            or args[0] is not prices or rebalance.f_locals.get("prices") is not prices
            or target.f_locals.get("crash_policy") is not roles["crash_exposure"].function
            or target.f_locals.get("return_calculator") is not roles["lookback_return"].function
            or target.f_locals.get("rank_selector") is not roles["rank_and_select"].function
            or target.f_locals.get("retention_selector") is not roles["retention_buffer3_book"].function
            or not roles["compute_target_book"].matches_frame(target)):
        return None
    return pin.observe(host, rebalance, "cross_rebalance")


def remember_original_slot_rank(book):
    from trading import cross_rebalance_journal as journal, xsec_signal

    caller = sys._getframe(1)
    if (caller.f_code is not xsec_signal.compute_target_book.__code__
            or caller.f_globals is not vars(xsec_signal) or caller.f_locals.get("book") is not book):
        return
    owner = journal._ACTIVE_OWNER.get()
    if owner is None or owner.host.simulation is not True:
        return
    ranked = caller.f_locals["ranked"]
    observed = (len(caller.f_locals["prices_by_symbol"]), tuple(ranked))
    previous = caller.f_locals["retention_previous_weights"]
    if previous is not None:
        if getattr(owner.host, "_cross_retention_buffer3", False) is not True:
            return
        observed += ({"strategy": RETENTION_BUFFER3, "previous_weights": dict(sorted(previous.items()))},)
    try:
        process_build = _observed_rank_build(owner, caller)
    except Exception:
        process_build = None
    owner.sim_rank_observation = (book, observed, process_build)


def encode_slot_ranking(value, plan):
    if type(value) not in (list, tuple) or len(value) not in (2, 3):
        raise ValueError("invalid CROSS ranking record")
    count, ranked = value[:2]
    if type(count) is not int or not 2 <= len(ranked) <= min(count, 512):
        raise ValueError("invalid CROSS ranking coverage")
    ordered = []
    for item in ranked:
        symbol, score = item
        if (type(symbol) is not str or not 1 <= len(symbol) <= 64
                or type(score) not in (int, float) or not math.isfinite(score)):
            raise ValueError("invalid CROSS ranked candidate")
        ordered.append(symbol)
    if len(set(ordered)) != len(ordered) or any(a[1] < b[1] for a, b in zip(ranked, ranked[1:])):
        raise ValueError("invalid CROSS ranking order")
    k = min(plan["params"]["k_per_side"], len(ranked) // 2)
    book = plan["book"]
    longs, shorts = ordered[:k], ordered[-k:]
    if len(value) == 3:
        from trading.xsec_signal import retention_buffer3_book

        sides = {"LONG": 1.0, "SHORT": -1.0}
        previous = {leg["base"]: sides[leg["side"]] for leg in plan["retained"] + plan["closes"]}
        policy = value[2]
        if type(policy) is not dict or policy != {"strategy": RETENTION_BUFFER3, "previous_weights": previous}:
            raise ValueError("CROSS retention ranking differs from prior book")
        target = retention_buffer3_book(ordered, previous, k, book["exposure_mult"])
        longs, shorts = target.longs, target.shorts
    if not k or book["exposure_mult"] <= 0 or book["longs"] != longs or book["shorts"] != shorts:
        raise ValueError("CROSS observed ranking differs from selected book")
    canonical = (count, ranked)
    if len(value) == 3:
        canonical += ({"strategy": RETENTION_BUFFER3, "previous_weights": dict(sorted(previous.items()))},)
    raw = json.dumps(canonical, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    if len(raw) > MAX_RANK_BYTES:
        raise ValueError("CROSS ranking exceeds journal budget")
    return raw


def _digest(raw, receipt_digest):
    return hashlib.sha256((receipt_digest + raw).encode("ascii")).hexdigest()


def frozen_research_rank(plan):
    """Read and revalidate the original research rank carried by a v3 plan."""
    evidence = plan["sim_retention"]
    fields = {"strategy", "rank_json", "schedule_seconds"}
    optional = {"receipt_floor_required", "boundary_marks", "rank_process_build"}
    if (type(evidence) is not dict or not fields <= set(evidence) <= fields | optional
            or ((set(evidence) & optional) and evidence.get("receipt_floor_required") is not True)):
        raise ValueError("closed CROSS retention evidence required")
    strategy = evidence["strategy"]
    if (strategy not in (RETENTION_BUFFER3, "baseline")
            or strategy == "baseline" and evidence.get("receipt_floor_required") is not True):
        raise ValueError("unknown CROSS research strategy or missing baseline receipt floor")
    interval = evidence["schedule_seconds"]
    if plan["kind"] == "rebalance":
        if type(interval) is not int or not 21600 <= interval <= 1209600 or interval % 3600:
            raise ValueError("invalid CROSS retention rebalance cadence")
    elif interval is not None:
        raise ValueError("CROSS retention top-up inherits its slot cadence")
    raw = evidence["rank_json"]
    if plan["book"]["exposure_mult"] == 0:
        if raw is not None or "rank_process_build" in evidence or plan["book"]["longs"] or plan["book"]["shorts"]:
            raise ValueError("flat CROSS retention plan requires an empty rank")
        return None
    if type(raw) is not str or not 0 < len(raw) <= MAX_RANK_BYTES:
        raise ValueError("bounded frozen CROSS retention rank required")
    value = json.loads(raw)
    rank_fields = 3 if strategy == RETENTION_BUFFER3 else 2
    if type(value) is not list or len(value) != rank_fields or encode_slot_ranking(value, plan) != raw:
        raise ValueError("frozen CROSS research rank differs from plan")
    if "rank_process_build" in evidence:
        from trading.futures_sim_close_build import _valid_process_build

        if plan["kind"] != "rebalance" or not _valid_process_build(evidence["rank_process_build"], _RANK_BUILD_ROLES):
            raise ValueError("invalid original CROSS rank process build")
    return value


def stage_slot_rank(connection, row, observed, receipt_digest):
    raw = encode_slot_ranking(observed, row["plan"])
    connection.execute("""INSERT INTO main.sim_cross_slot_rank
        (operation_id,ranking_json,proof_sha256) VALUES (?,?,?)""",
        (row["operation_id"], raw, _digest(raw, receipt_digest)))


def read_slot_rank(connection, row, receipt):
    records = connection.execute("""SELECT
        CASE WHEN length(CAST(ranking_json AS BLOB)) BETWEEN 1 AND ? THEN ranking_json END,
        CASE WHEN length(CAST(proof_sha256 AS BLOB))=64 THEN proof_sha256 END
        FROM main.sim_cross_slot_rank WHERE operation_id=? LIMIT 2""",
        (MAX_RANK_BYTES, row["operation_id"])).fetchall()
    if not records:
        return None
    if len(records) != 1:
        raise ValueError("duplicate CROSS slot ranking")
    raw, digest = records[0]
    if type(raw) is not str:
        raise ValueError("invalid CROSS slot ranking payload")
    value = json.loads(raw)
    if raw != encode_slot_ranking(value, row["plan"]) or digest != _digest(raw, receipt[2]):
        raise ValueError("CROSS slot ranking has no matching receipt")
    if row["plan"]["version"] == 3 and raw != row["plan"]["sim_retention"]["rank_json"]:
        raise ValueError("CROSS slot ranking differs from frozen plan")
    strategy = RETENTION_BUFFER3 if len(value) == 3 else "baseline"
    process_build = row["plan"].get("sim_retention", {}).get("rank_process_build")
    return SlotRanking(value[0], tuple(tuple(pair) for pair in value[1]), digest, strategy, process_build)
