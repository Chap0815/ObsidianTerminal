"""Bounded proof for original CROSS SIM depth fills."""

from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import math
import sqlite3
import sys
from threading import local
import time
from weakref import ref

from trading.execution_quality import build_arrival_tca, compute_fill_tca
from trading.futures_sim_close_build import _fragment_identity, _read_receipt, _valid_process_build


_MAX_BYTES = 4096
_ROLES = ("cross_close", "base_depth", "book_clock", "exit_origin")
_PARTIAL_ROLES = ("cross_partial_close", "base_depth", "book_clock", "exit_origin", "partial_depth", "bounded_depth")
_FIELDS = frozenset((
    "venue", "symbol", "entry_id", "buy_time", "sell_time", "side", "amount",
    "timestamp", "received_ms", "filled_ms", "bids", "asks", "price", "entry_fee", "fee_rate",
))
_INSERT_ORIGIN = (
    "INSERT INTO sim_trade_close_origin(fragment_sha256,proof,proof_sha256) VALUES (?,?,?) "
    "ON CONFLICT(fragment_sha256) DO NOTHING"
)
_DEFERRED = local()


@dataclass(frozen=True, slots=True, weakref_slot=True)
class _DeferredExitOrigin:
    key: str
    raw: str
    caller_id: int


def take_deferred_exit_origin(origin, *, is_partial):
    """Accept a one-use handoff from this thread's original close frame."""
    reference = getattr(_DEFERRED, "origin", None)
    if type(origin) is not _DeferredExitOrigin or reference is None or reference() is not origin:
        return None
    from core.database import save_trade_db

    commit = sys._getframe(1)
    if commit.f_code is not save_trade_db.__code__ or commit.f_globals is not save_trade_db.__globals__:
        return None
    caller = commit.f_back
    if is_partial is True:
        from trading.futures_partial_exit_policy import execute_futures_partial_tp as close
        from trading.original_service_port_capture import invoke_original_port

        if (caller.f_code is not invoke_original_port.__code__
                or caller.f_globals is not invoke_original_port.__globals__
                or caller.f_locals.get("service") != "service.save_partial_trade"
                or caller.f_locals.get("function") is not save_trade_db):
            return None
        caller = caller.f_back
    else:
        from core.cross_bot import CrossBot

        close = CrossBot._close_leg_inner
    if (id(caller) != origin.caller_id or caller.f_code is not close.__code__
            or caller.f_globals is not close.__globals__):
        return None
    del _DEFERRED.origin
    return origin


def _encode(value):
    raw = json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":"))
    if len(raw) > _MAX_BYTES:
        raise ValueError("oversized CROSS exit evidence")
    return raw


def _digest(raw):
    return hashlib.sha256(raw.encode("ascii")).hexdigest()


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _costs(q):
    if (type(q) is not dict or set(q) != _FIELDS or q["side"] not in ("sell", "buy")
            or q["venue"] not in ("bitget", "mexc", "binance", "binanceusdm")
            or not all(_finite(q[k]) for k in ("amount", "price", "entry_fee", "fee_rate",
                                               "timestamp", "received_ms", "filled_ms"))
            or q["entry_fee"] < 0 or type(q["timestamp"]) is not int
            or not 0 < q["timestamp"] <= q["received_ms"] <= q["filled_ms"]
            or q["filled_ms"] - q["timestamp"] > 3000
            or q["filled_ms"] - q["received_ms"] > 1000):
        raise ValueError("invalid CROSS exit observation")
    for key in ("bids", "asks"):
        levels = q[key]
        if (type(levels) is not list or not 1 <= len(levels) <= 5
                or any(type(pair) is not list or len(pair) != 2
                       or not all(_finite(x) and x > 0 for x in pair) for pair in levels)):
            raise ValueError("invalid CROSS exit levels")
    arrival = build_arrival_tca(q, side=q["side"], amount=q["amount"], local_time_ms=int(q["received_ms"]))
    if not math.isclose(arrival.depth_coverage, 1., rel_tol=1e-12) or arrival.expected_vwap != q["price"]:
        raise ValueError("CROSS exit depth does not explain the entire fill")
    fill = compute_fill_tca(arrival, average_fill_price=q["price"], fee_rate=q["fee_rate"])
    return dict(spread=arrival.spread_bps, slippage_vs_touch=fill.shortfall_vs_touch_bps,
                shortfall_vs_mid=fill.shortfall_vs_mid_bps, fee=fill.fee_bps)


def exit_targets(owner):
    return ((_ROLES[0], owner, "_close_leg_inner"), (_ROLES[1], owner, "_cross_sim_base_depth"),
            (_ROLES[2], owner, "_cross_sim_book_receipt"), (_ROLES[3], sys.modules[__name__], "publish_exit_depth"))


def partial_exit_targets(owner):
    from core import database
    from trading import futures_partial_exit_policy

    return ((_PARTIAL_ROLES[0], futures_partial_exit_policy, "execute_futures_partial_tp"),
            *exit_targets(owner)[1:],
            ("partial_depth", sys.modules[__name__], "observe_partial_exit_depth"),
            ("bounded_depth", owner, "_cross_sim_shutdown_book"),
            ("cross_partial_recovery", owner, "_retry_pending_partial_accounting"),
            ("trade_commit", database, "save_trade_db"))


def observe_partial_exit_depth(owner, symbol, side, amount):
    from bot_utils.api_budget import ApiCallReservation, record_api_error, try_consume_api_call
    from core.clock import try_exchange_observation_ms

    deadline = time.monotonic() + 1.0
    endpoint = "cross_exit_fetch_order_book"
    reservation = try_consume_api_call(endpoint, return_reservation=True, deadline_monotonic=deadline)
    if not reservation:
        return None
    try:
        book = owner._cross_sim_shutdown_book(symbol, deadline)
        receipt = owner._cross_sim_book_receipt(book, symbol)
        if receipt is None:
            return None
        depth = owner._cross_sim_base_depth(symbol, book, side)
        opposite = tuple(book["asks" if side == "sell" else "bids"][0][:2])
        if len(opposite) != 2 or not all(_finite(value) and value > 0 for value in opposite):
            return None
        arrival = build_arrival_tca({"bids": depth if side == "sell" else [opposite],
                                    "asks": [opposite] if side == "sell" else depth,
                                    "timestamp": int(receipt[0])}, side=side, amount=amount,
                                    local_time_ms=int(receipt[1]))
        filled = try_exchange_observation_ms()
        if (arrival.expected_vwap is not None and math.isclose(arrival.depth_coverage, 1., rel_tol=1e-12)
                and filled is not None and 0 <= filled - receipt[1] <= 1000 and filled - receipt[0] <= 3000
                and time.monotonic() < deadline):
            return arrival.expected_vwap, depth, opposite, receipt, filled
    except Exception:
        if isinstance(reservation, ApiCallReservation):
            record_api_error(endpoint, reservation, reservation_deadline_monotonic=deadline)
    return None


def _origin_key(trade):
    return _digest("CROSS (SIM):" + _fragment_identity(trade))


def publish_exit_depth(owner, trade, *, symbol, side, amount, depth, opposite, receipt, filled_ms, entry_fee, fee_rate):
    """Preserve the fresh close origin for recovery, or hand contention to booking."""
    from core.cross_bot import CrossBot
    from core.database import DB_PATH
    from sqlite_safety import commit_sqlite_before_deadline, execute_sqlite_before_deadline, open_sqlite_rw
    from trading.funding_evidence import serialize_funding_evidence
    from trading.futures_partial_exit_policy import execute_futures_partial_tp
    from trading.futures_sim_close_build import _matched_role
    from trading.futures_sim_entry_build import _EntryBuild

    frame = sys._getframe(1)
    partial = trade.get("is_partial") is True
    caller = execute_futures_partial_tp if partial else CrossBot._close_leg_inner
    local = frame.f_locals
    if (owner.BOT_NAME != "CROSS" or owner.simulation is not True or frame.f_code is not caller.__code__
            or frame.f_globals is not caller.__globals__ or local.get("self") is not owner):
        return
    if partial:
        quote = local.get("cross_partial_depth")
        if (local.get("partial_trade") is not trade or local.get("state_persisted") is not True or quote is None
                or quote[1] is not depth or quote[2] is not opposite or quote[3] is not receipt
                or quote[4] != filled_ms or quote[0] != trade["sell_price"]):
            return
    elif (local.get("trade_row") is not trade or local.get("confirmed_wal") is not True
            or local.get("pending_accounting") is not False or local.get("opposite_touch") is not opposite
            or local.get("depth") is not depth):
        return
    try:
        build = None
        if partial:
            pin = getattr(owner, "_cross_sim_partial_exit_build", None)
            if (type(pin) is _EntryBuild and _matched_role(pin, frame, "cross_partial_close") is not None
                    and all(role.is_current() for role in pin.roles)):
                build = pin.describe(tuple(role for role in pin.roles if role.name in _PARTIAL_ROLES))
        else:
            pin = getattr(owner, "_cross_sim_exit_build", None)
            if type(pin) is _EntryBuild:
                build = pin.observe(owner, frame, "cross_close")
    except Exception:
        build = None  # The depth observation alone does not certify the deployed build.
    funding_json = serialize_funding_evidence(
        trade["funding_evidence"], bot_name="CROSS", mode_is_sim=True, is_futures=True, is_partial=partial,
        **{k: trade[k] for k in ("symbol", "entry_id", "buy_time", "sell_time", "exchange_order_id", "funding_paid")},
    ) if trade["funding_evidence"] is not None else None
    key = _origin_key({**trade, "funding_evidence_json": funding_json})
    if len(opposite) != 2 or not all(_finite(x) and x > 0 for x in opposite):
        raise ValueError("invalid opposite touch")
    # Only the opposite price contributes to spread. Preserve its quoted
    # quantity in native units, never feed it into the executable VWAP.
    top = [list(opposite)]
    levels = [list(pair) for pair in depth]
    q = dict(venue=owner.ex.id, symbol=symbol, entry_id=trade["entry_id"], buy_time=trade["buy_time"],
             sell_time=trade["sell_time"], amount=amount, side=side, price=trade["sell_price"], fee_rate=fee_rate,
             entry_fee=entry_fee, timestamp=int(receipt[0]), received_ms=receipt[1], filled_ms=filled_ms,
             bids=levels if side == "sell" else top, asks=top if side == "sell" else levels)
    _costs(q)
    raw = _encode(dict(observation=q, origin_key=key, process_build=build))
    deadline = time.monotonic() + .05
    try:
        with closing(open_sqlite_rw(DB_PATH, timeout=.05, deadline=deadline)) as conn:
            execute_sqlite_before_deadline(conn, deadline, _INSERT_ORIGIN, (key, raw, _digest(raw))).close()
            commit_sqlite_before_deadline(conn, deadline)
    except (TimeoutError, sqlite3.OperationalError) as error:
        if not isinstance(error, TimeoutError) and getattr(error, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY:
            raise
        origin = _DeferredExitOrigin(key, raw, id(frame))
        _DEFERRED.origin = ref(origin)
        return origin


def _validate(proof, trade):
    q = proof["observation"]
    roles = _PARTIAL_ROLES if trade["is_partial"] else _ROLES
    if (set(proof) != {"observation", "origin_key", "process_build"} or proof["origin_key"] != _origin_key(trade)
            or (proof["process_build"] is not None and not _valid_process_build(proof["process_build"], roles))
            or trade["bot_name"] != "CROSS (SIM)" or trade["exchange_order_id"]
            or q["symbol"] != trade["symbol"] + "/USDT:USDT"
            or any(q[k] != trade[k] for k in ("entry_id", "buy_time", "sell_time"))
            or q["side"] != {"LONG": "sell", "SHORT": "buy"}[trade["position_type"]]
            or q["price"] != trade["sell_price"]):
        raise ValueError("wrong CROSS close generation")
    costs = _costs(q)
    sold = datetime.strptime(q["sell_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    elapsed_ms = q["filled_ms"] - sold.timestamp() * 1000
    matches_second = 0 <= elapsed_ms < 1000 if trade["is_partial"] else -1000 < elapsed_ms < 1000
    if (not matches_second
            or not math.isclose(q["amount"] * trade["buy_price"],
                                trade["invested_usdt"] * trade["leverage"], rel_tol=1e-9)
            or not math.isclose(q["entry_fee"] + q["fee_rate"] * q["price"] * q["amount"],
                                trade["fees_usdt"], rel_tol=1e-12, abs_tol=1e-12)):
        raise ValueError("CROSS exit cost or time conflict")
    return costs


def stage_exit_depth(connection, trade, facts_digest, *, deferred=None):
    """Called only in the original financial INSERT savepoint, never during dedup."""
    key = _origin_key(trade)
    proof = _read_receipt(connection,
        "SELECT CASE WHEN length(CAST(proof AS BLOB))<=? THEN proof END, proof_sha256 "
        "FROM sim_trade_close_origin WHERE fragment_sha256=?", key)
    if (proof is None and type(deferred) is _DeferredExitOrigin and deferred.key == key
            and type(deferred.raw) is str and 0 < len(deferred.raw) <= _MAX_BYTES
            and deferred.raw.isascii()):
        # A readable standalone origin wins after a late commit ACK. Otherwise
        # stage the authenticated quote on this booking's existing connection.
        proof = json.loads(deferred.raw)
    if proof is None:
        return
    _validate(proof, trade)
    raw = _encode(proof)
    connection.execute("INSERT INTO sim_cross_exit_depth(trade_id,proof,proof_sha256) VALUES(?,?,?)",
                       (trade["id"], raw, _digest(facts_digest + raw)))


def _read_exit_depth_evidence(connection, trade, fragment, venue, entry_fill, *, follows_partial=False,
                              maximum_filled_ms=None):
    row = connection.execute("""SELECT
        CASE WHEN length(CAST(proof AS BLOB)) BETWEEN 1 AND ? THEN proof END,
        CASE WHEN length(CAST(proof_sha256 AS BLOB))=64 THEN proof_sha256 END
        FROM main.sim_cross_exit_depth WHERE trade_id=? LIMIT 2""", (_MAX_BYTES, trade["id"])).fetchall()
    if not row:
        return None, "missing_exit_depth"
    try:
        (raw, digest), = row
        if _digest(fragment["facts_sha256"] + raw) != digest:
            raise ValueError("wrong fragment binding")
        proof = json.loads(raw)
        costs = _validate(proof, trade)
        q = proof["observation"]
        if (raw != _encode(proof) or q["venue"] != venue
                or not entry_fill["fill_time_ms"] <= q["timestamp"] <= q["filled_ms"] <= fragment["available_by_ms"]
                or not math.isclose(q["entry_fee"], entry_fill["fee_bps"] * trade["invested_usdt"]
                                    * trade["leverage"] / 10000, rel_tol=1e-9,
                                    abs_tol=(.5e-6 if follows_partial else 0.) + 1e-12)):
            raise ValueError("wrong entry or cutoff")
        if maximum_filled_ms is not None and q["filled_ms"] > maximum_filled_ms:
            return None, "exit_after_slot_commit"
        return (costs, proof), None
    except (KeyError, TypeError, ValueError, ArithmeticError, RecursionError):
        return None, "invalid_exit_depth"


def read_exit_depth(connection, trade, fragment, venue, entry_fill, *, follows_partial=False,
                    maximum_filled_ms=None, slot_window=None):
    evidence, gap = _read_exit_depth_evidence(
        connection, trade, fragment, venue, entry_fill,
        follows_partial=follows_partial, maximum_filled_ms=maximum_filled_ms,
    )
    if evidence is None:
        return None, gap
    costs, proof = evidence
    if slot_window is not None and not slot_window[0] <= proof["observation"]["filled_ms"] < slot_window[1]:
        return None, "exit_fill_outside_original_slot"
    return (costs, proof["process_build"]), None
