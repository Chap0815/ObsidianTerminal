"""Durable evidence for an exact, single-order CROSS full close."""
from __future__ import annotations

import json
import math
import re

from bot_utils.order_utils import order_id_text_or_none

FIELD = "cross_terminal_close_v1"


def validate_close_evidence(value, *, symbol, entry_id, buy_time, position_side,
                            exchange_order_id=None, contracts=None, scope=None):
    """Bind stored evidence to its position or terminal trade before using it."""
    if type(value) is not dict or set(value) != {
        "schema", "scope", "symbol", "market", "entry_id", "buy_time",
        "position_side", "close_cid", "close_oid", "contracts",
    } or type(value["schema"]) is not int or value["schema"] != 1:
        raise ValueError("invalid CROSS terminal close evidence")
    for key in ("scope", "symbol", "market", "entry_id", "buy_time", "close_cid", "close_oid"):
        text = value[key]
        if type(text) is not str or not 1 <= len(text) <= 256 or not text.isprintable() or text.strip() != text:
            raise ValueError("invalid CROSS terminal close identity")
    quantity = value["contracts"]
    if (not re.fullmatch(r"LIVE:[0-9a-f]{32}", value["scope"])
            or value["market"].split("/", 1)[0] != value["symbol"]
            or (symbol is not None and value["symbol"] != symbol)
            or value["entry_id"] != entry_id or value["buy_time"] != buy_time
            or position_side not in ("LONG", "SHORT") or value["position_side"] != position_side
            or type(quantity) not in (int, float) or not math.isfinite(quantity) or quantity <= 0
            or (contracts is not None and quantity != contracts)
            or (exchange_order_id is not None and value["close_oid"] != exchange_order_id)
            or (scope is not None and value["scope"] != scope)):
        raise ValueError("CROSS terminal close evidence differs from its generation")
    return value


def encode_trade_close_evidence(value, *, bot_name, is_futures, is_partial, is_sim,
                                symbol, entry_id, buy_time, position_side, exchange_order_id):
    if value is None:
        return None
    if bot_name != "CROSS" or not is_futures or is_partial or is_sim or not exchange_order_id:
        raise ValueError("CROSS terminal close evidence requires a LIVE terminal trade")
    validated = validate_close_evidence(value, symbol=symbol, entry_id=entry_id,
        buy_time=buy_time, position_side=position_side,
        exchange_order_id=order_id_text_or_none(exchange_order_id))
    return json.dumps(validated, sort_keys=True, separators=(",", ":"), allow_nan=False)


def observed_terminal_close(bot, symbol, market, position_side, row, order, evidence):
    """Project the exact original order only after full coverage and flatness."""
    from bot_utils.futures_order import _explicit_client_order_ids, _order_request_conflicts

    cid = order_id_text_or_none(row.get("full_exit_client_order_id"))
    oid = order_id_text_or_none(order.get("id") or order.get("orderId"))
    side = {"LONG": "sell", "SHORT": "buy"}.get(position_side)
    quantity = evidence[0]
    if (not cid or not oid or not side or _explicit_client_order_ids(order) != {cid}
            or order.get("symbol") != market or order.get("side") != side
            or order.get("reduceOnly") is not True or order.get("status") not in ("closed", "filled")
            or type(order.get("filled")) not in (int, float) or order["filled"] != quantity
            or evidence[3] != oid or row.get("amount") != quantity
            or row.get("original_amount", row.get("amount")) != quantity
            or row.get("partial_sold") or row.get("unpriced_external_partials")
            or row.get("entry_price_unverified") is True
            or row.get("full_exit_base_filled_amount") != 0
            or _order_request_conflicts(order, market, side, position_side, getattr(bot.ex, "id", ""),
                                        expected_reduce_only=True, expected_client_id=cid)):
        return None
    try:
        from core.cross_bot import CrossBot

        value = dict(schema=1, scope=CrossBot._cross_risk_scope(bot), symbol=symbol, market=market,
                     entry_id=row.get("entry_id"), buy_time=row.get("buy_time"),
                     position_side=position_side, close_cid=cid, close_oid=oid, contracts=quantity)
        return validate_close_evidence(value, symbol=symbol, entry_id=row.get("entry_id"),
                                       buy_time=row.get("buy_time"), position_side=position_side)
    except (TypeError, ValueError, OverflowError):
        # Incomplete or unscoped evidence adds no recovery authority.
        return None
