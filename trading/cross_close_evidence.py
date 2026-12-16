"""Durable evidence for exact CROSS full closes."""
from __future__ import annotations

import json
import math
import re

from bot_utils.order_utils import order_id_text_or_none

FIELD = "cross_terminal_close_v1"
FLAT_CLOSE_INTENT = "cross_flat_close_intent_v1"
DISASTER_CLOSE_INTENT = "cross_disaster_close_intent_v1"
DISASTER_CLOSE_FILL = "cross_disaster_close_fill_v1"
DISASTER_CLOSE_CHAIN = "cross_disaster_close_chain_v1"
_MAX_DISASTER_FILLS = 24
_CLOSE_IDENTITY = frozenset({"schema", "scope", "symbol", "market", "entry_id", "buy_time",
                            "position_side", "close_cid", "close_oid", "contracts"})


def validate_flat_close_intent(value, row, *, symbol, scope=None):
    """Authorize an exact lookup, without treating the intent as a fill."""
    if (type(value) is not dict or value.keys() != {"scope", "symbol", "entry_id", "buy_time",
                                                  "position_side", "close_cid", "contracts", "contract_size"}
            or not isinstance(value["scope"], str)
            or not re.fullmatch(r"LIVE:[0-9a-f]{32}", value["scope"])
            or (scope is not None and value["scope"] != scope)
            or any(value[key] != row.get(key) for key in ("entry_id", "buy_time"))
            or not value["entry_id"] or order_id_text_or_none(value["entry_id"]) != value["entry_id"]
            or not isinstance(value["close_cid"], str)
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", value["close_cid"])
            or value["symbol"] != symbol
            or value["position_side"] not in ("LONG", "SHORT")
            or value["position_side"] != row.get("position_type")
            or value["close_cid"] != row.get("full_exit_client_order_id")
            or value["position_side"] != row.get("full_exit_position_side")
            or row.get("full_exit_mode") != "LIVE"
            or not row.get("full_exit_created_at") or not row.get("verified_flat_at")
            or row.get("verified_flat_pending_accounting") is not True):
        raise ValueError("CROSS flat close intent differs from its opening")
    quantity, size = value["contracts"], value["contract_size"]
    if (any(type(number) not in (int, float) or not math.isfinite(number) or number <= 0
            for number in (quantity, size))
            or any(type(row.get(key)) not in (int, float) or row[key] != quantity
                   for key in ("amount", "original_amount", "full_exit_requested_amount"))
            or type(row.get("entry_contract_size")) not in (int, float) or row["entry_contract_size"] != size
            or any(type(row.get(key)) not in (int, float) or row[key] != 0 for key in (
                "full_exit_base_filled_amount", "full_exit_base_notional_sum", "full_exit_base_fee",
            ))
            or any(type(row.get(key)) not in (int, float) or not math.isfinite(row[key])
                   for key in ("fees_paid", "funding_paid"))
            or row.get("entry_price_unverified") is not False
            or any(row.get(key) for key in (
                "provisional", "partial_sold", "unpriced_external_partials",
                "pending_close_filled_amount", "pending_close_order_id", "partial_exit_client_order_id",
                "accounting_pending_partials", "entry_basis_pending_closes", "accounting_pending",
                "accounting_already_booked",
                "claim_conflict", "claim_registry_pending", "claim_release_pending", FIELD, DISASTER_CLOSE_CHAIN,
            ))):
        raise ValueError("CROSS flat close intent has an unsupported accounting basis")
    return value


def validate_disaster_close_policy(value):
    if (type(value) is not dict or set(value) != {"client_order_id", "blacklist_hours"}
            or type(value["client_order_id"]) is not str
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", value["client_order_id"])
            or type(value["blacklist_hours"]) is not int
            or not 0 <= value["blacklist_hours"] <= 87_600):
        raise ValueError("invalid CROSS disaster-close policy")
    return value


def disaster_close_hours(row, field, client_order_id=None):
    value = row.get(field)
    if value is None:
        return None
    policy = validate_disaster_close_policy(value)
    if client_order_id is None or policy["client_order_id"] == client_order_id:
        return policy["blacklist_hours"]
    return None


def validate_close_evidence(value, *, symbol, entry_id, buy_time, position_side,
                            exchange_order_id=None, contracts=None, scope=None, market=None):
    """Bind stored evidence to its position or terminal trade before using it."""
    if (type(value) is not dict or value.keys() != _CLOSE_IDENTITY
            or type(value["schema"]) is not int or value["schema"] != 1):
        raise ValueError("invalid CROSS terminal close evidence")
    for key in ("scope", "symbol", "market", "entry_id", "buy_time", "close_cid", "close_oid"):
        text = value[key]
        if type(text) is not str or not 1 <= len(text) <= 256 or not text.isprintable() or text.strip() != text:
            raise ValueError("invalid CROSS terminal close identity")
    quantity = value["contracts"]
    if (not re.fullmatch(r"LIVE:[0-9a-f]{32}", value["scope"])
            or value["market"].split("/", 1)[0] != value["symbol"]
            or (symbol is not None and value["symbol"] != symbol)
            or (market is not None and value["market"] != market)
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
        exchange_order_id=order_id_text_or_none(exchange_order_id), market=f"{symbol}/USDT:USDT")
    return json.dumps(validated, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _matches_close_order(bot, market, position_side, order, cid):
    from bot_utils.futures_order import _explicit_client_order_ids, _mexc_contract_action, _order_request_conflicts

    side = {"LONG": "sell", "SHORT": "buy"}.get(position_side)
    venue = getattr(bot.ex, "id", "")
    native_close = order.get("side") == side and order.get("reduceOnly") is True
    if venue == "mexc" and not native_close:
        # CCXT can leave the raw contract direction in info and omit reduceOnly.
        raw = order.get("info")
        native_close = (type(raw) is dict and side is not None
                        and _mexc_contract_action(raw.get("side")) == (side, position_side.lower(), True))
    return (bool(cid and side) and _explicit_client_order_ids(order) == {cid}
            and order.get("symbol") == market and native_close
            and not _order_request_conflicts(order, market, side, position_side, venue,
                                             expected_reduce_only=True, expected_client_id=cid))


def observed_terminal_close(bot, symbol, market, position_side, row, order, evidence):
    """Project the exact original order only after full coverage and flatness."""
    cid = order_id_text_or_none(row.get("full_exit_client_order_id"))
    oid = order_id_text_or_none(order.get("id") or order.get("orderId"))
    quantity = evidence[0]
    if (not oid or not _matches_close_order(bot, market, position_side, order, cid)
            or order.get("status") not in ("closed", "filled")
            or type(order.get("filled")) not in (int, float) or order["filled"] != quantity
            or evidence[3] != oid or row.get("amount") != quantity
            or row.get("original_amount", row.get("amount")) != quantity
            or row.get("partial_sold") or row.get("unpriced_external_partials")
            or row.get("entry_price_unverified") is True
            or row.get("full_exit_base_filled_amount") != 0):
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


def _close_totals(fills):
    return tuple(math.fsum(fill[key] for fill in fills) for key in ("contracts", "notional", "fee"))


def _same_totals(left, right):
    return all(math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12) for a, b in zip(left, right, strict=True))


def _explicit_usdt_fee_matches(order, expected_fee):
    from bot_utils.futures_order import _finite_fee_cost

    fees = order.get("fees")
    if fees is None or fees == []:
        fees = [order.get("fee")]
    if type(fees) is not list or not fees:
        return False
    totals = []
    for fee in fees:
        if type(fee) is not dict or fee.get("currency") != "USDT":
            return False
        cost = _finite_fee_cost(fee.get("cost"))
        if cost is None:
            return False
        totals.append(cost)
    return math.isclose(math.fsum(totals), expected_fee, rel_tol=1e-9, abs_tol=1e-12)


def disaster_close_replay_fields(row):
    if not row.get(DISASTER_CLOSE_CHAIN, {}).get("complete"):
        return {}
    keys = (DISASTER_CLOSE_CHAIN, DISASTER_CLOSE_FILL, "verified_flat_pending_accounting",
            "pending_close_filled_amount", "pending_close_notional_sum", "pending_close_fee", "pending_close_order_id")
    return {key: row[key] for key in keys if key in row}


def validate_disaster_close_chain(value, row, *, market=None, scope=None):
    if (type(value) is not dict or value.keys() != _CLOSE_IDENTITY | {"fills", "complete", "blacklist_hours"}
            or type(value["complete"]) is not bool or type(value["fills"]) is not list
            or not 1 <= len(value["fills"]) <= _MAX_DISASTER_FILLS):
        raise ValueError("invalid CROSS disaster-close chain")
    validate_close_evidence({key: value[key] for key in _CLOSE_IDENTITY}, symbol=None, entry_id=row.get("entry_id"),
        buy_time=row.get("buy_time"), position_side=row.get("position_type"), scope=scope, market=market)
    fills = value["fills"]
    client_ids, order_ids = set(), set()
    for fill in fills:
        if (type(fill) is not dict or fill.keys() != {"client_order_id", "order_id", "contracts", "notional", "fee"}
                or any(type(fill[key]) not in (int, float) or not math.isfinite(fill[key])
                       for key in ("contracts", "notional", "fee"))
                or fill["contracts"] <= 0 or fill["notional"] <= 0
                or type(fill["order_id"]) is not str or not 1 <= len(fill["order_id"]) <= 128
                or not fill["order_id"].isprintable() or fill["order_id"].strip() != fill["order_id"]):
            raise ValueError("invalid CROSS disaster-close fill")
        validate_disaster_close_policy({"client_order_id": fill["client_order_id"], "blacklist_hours": value["blacklist_hours"]})
        client_ids.add(fill["client_order_id"])
        order_ids.add(fill["order_id"])
    contracts, notional, fee = _close_totals(fills)
    if (len(client_ids) != len(fills) or len(order_ids) != len(fills)
            or fills[-1]["client_order_id"] != value["close_cid"] or fills[-1]["order_id"] != value["close_oid"]
            or not math.isclose(contracts, value["contracts"], rel_tol=1e-9)
            or not all(math.isfinite(item) for item in (notional, fee))):
        raise ValueError("CROSS disaster-close chain totals or identities differ")
    return contracts, notional, fee


def observed_disaster_close_chain(bot, symbol, market, position_side, row, order, evidence, *, filled, price, fee, complete):
    """Extend the durable prefix only with this terminal, price-verified order."""
    cid = row.get("full_exit_client_order_id")
    oid = evidence[3]
    if (not cid or not oid or not _matches_close_order(bot, market, position_side, order, cid)
            or row.get("partial_sold") or row.get("unpriced_external_partials")
            or row.get("entry_price_unverified") is True or row.get("original_amount", row.get("amount")) != row.get("amount")):
        return None
    try:
        from core.cross_bot import CrossBot

        hours = disaster_close_hours(row, DISASTER_CLOSE_INTENT, cid)
        if hours is None or not _explicit_usdt_fee_matches(order, fee):
            return None
        scope = CrossBot._cross_risk_scope(bot)
        previous = row.get(DISASTER_CLOSE_CHAIN)
        fills = []
        if previous is not None:
            validate_disaster_close_chain(previous, row, market=market, scope=scope)
            if previous["complete"] or len(previous["fills"]) >= _MAX_DISASTER_FILLS or previous["blacklist_hours"] != hours:
                return None
            fills = previous["fills"]
        if complete and not fills:
            return None  # An exact single-order receipt has its own contract.
        baseline = tuple(row.get(key, 0.0) for key in ("full_exit_base_filled_amount", "full_exit_base_notional_sum", "full_exit_base_fee"))
        if not _same_totals(_close_totals(fills), baseline):
            return None
        chain = dict(schema=1, scope=scope, symbol=symbol, market=market, entry_id=row.get("entry_id"),
            buy_time=row.get("buy_time"), position_side=position_side, close_cid=cid, close_oid=oid,
            contracts=evidence[0], complete=complete, blacklist_hours=hours,
            fills=[*fills, dict(client_order_id=cid, order_id=oid, contracts=filled, notional=filled * price, fee=fee)])
        totals = validate_disaster_close_chain(chain, row, market=market, scope=scope)
        if _same_totals(totals, (evidence[0], evidence[0] * evidence[1], evidence[2])):
            return chain
    except (TypeError, ValueError, OverflowError):
        pass  # Missing exact order-chain evidence never authorizes offline booking.
    return None
