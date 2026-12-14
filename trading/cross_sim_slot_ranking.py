"""Validate an observed CROSS SIM ranking against its original slot plan."""

import hashlib
import json
import math
import sys
from dataclasses import dataclass


MAX_RANK_BYTES = 65536


@dataclass(frozen=True, slots=True)
class SlotRanking:
    input_count: int
    ordered: tuple
    digest: str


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
    owner.sim_rank_observation = (book, (len(caller.f_locals["prices_by_symbol"]), tuple(ranked)))


def _encode(value, plan):
    count, ranked = value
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
    if not k or book["exposure_mult"] <= 0 or book["longs"] != ordered[:k] or book["shorts"] != ordered[-k:]:
        raise ValueError("CROSS observed ranking differs from selected book")
    raw = json.dumps(value, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    if len(raw) > MAX_RANK_BYTES:
        raise ValueError("CROSS ranking exceeds journal budget")
    return raw


def _digest(raw, receipt_digest):
    return hashlib.sha256((receipt_digest + raw).encode("ascii")).hexdigest()


def stage_slot_rank(connection, row, observed, receipt_digest):
    raw = _encode(observed, row["plan"])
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
    if raw != _encode(value, row["plan"]) or digest != _digest(raw, receipt[2]):
        raise ValueError("CROSS slot ranking has no matching receipt")
    return SlotRanking(value[0], tuple(tuple(pair) for pair in value[1]), digest)
