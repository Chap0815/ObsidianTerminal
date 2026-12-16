"""Causal availability of booked FUTURES and CROSS LIVE financial fragments."""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json

from trading.sim_trade_fragment_availability import TRADE_FIELDS, read_bounded_trade_fragment_row


LIVE_FRAGMENT_BOTS = frozenset({"FUTURES", "CROSS"})
_FIELDS = (*TRADE_FIELDS, "cross_terminal_close_json")


def read_live_trade_fragment(conn, trade_id):
    row = read_bounded_trade_fragment_row(conn, trade_id, _FIELDS)
    if (row["bot_name"] not in LIVE_FRAGMENT_BOTS or row["is_sim"] != 0
            or row["is_futures"] != 1 or row["is_partial"] not in (0, 1)
            or row["position_type"] not in {"LONG", "SHORT"}
            or not isinstance(row["entry_id"], str) or not row["entry_id"]):
        raise ValueError("unsupported LIVE trade fragment scope")
    return row


def live_trade_fragment_sha256(row):
    payload = json.dumps(row, allow_nan=False, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return sha256(b"live_trade_fragment_financials_v1\x00" + payload.encode("utf-8")).hexdigest()


def _utc_trade_time(value):
    timestamp = datetime.fromisoformat(value)
    return timestamp.replace(tzinfo=timezone.utc) if timestamp.tzinfo is None else timestamp.astimezone(timezone.utc)


def live_trade_fragment_minimum_time(row):
    return max(_utc_trade_time(row[key]) for key in ("buy_time", "sell_time"))


def live_trade_fragment_available_at(conn, trade_id):
    proof = conn.execute("""SELECT facts_sha256,available_by_ms,witness_kind
        FROM main.live_trade_fragment_availability WHERE trade_id=?""", (trade_id,)).fetchone()
    if proof is None or proof[1] is None:
        return None
    try:
        digest, available_ms, witness_kind = proof
        if type(available_ms) is not int or available_ms <= 0 or witness_kind not in {"commit_ack", "recovery_read"}:
            return None
        row = read_live_trade_fragment(conn, trade_id)
        available = datetime.fromtimestamp(available_ms / 1000, tz=timezone.utc)
        if digest != live_trade_fragment_sha256(row) or available < live_trade_fragment_minimum_time(row):
            return None
    except (TypeError, ValueError, OSError, OverflowError):
        return None
    return available
