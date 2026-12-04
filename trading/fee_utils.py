"""
fee_utils.py  Shared fee-extraction utilities.

Bitget liefert bei Market-Orders oft eine erste Response ohne Fee-Info; eine
zweite fetch_order(id) hat dann die Details (siehe
extract_or_estimate_with_refetch).
"""
from __future__ import annotations
import math
from typing import Optional

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
)

try:
    from core.constants import STABLECOIN_EQUIVALENTS, DEFAULT_TAKER_FEE
except ImportError:
    STABLECOIN_EQUIVALENTS = frozenset(
        {"USDT", "USD", "USDC", "FDUSD", "TUSD", "DAI"}
    )
    DEFAULT_TAKER_FEE = 0.001


DISCOUNT_TOKEN_FALLBACK_RATE = DEFAULT_TAKER_FEE


class FinalSpotTradeFeeOrder(dict):
    """Internal authenticated trade aggregate with complete final fee rows.

    A plain create/fetch-order payload, including a zero-fee ACK, never has
    this provenance.  Only the validated trade aggregator constructs it.
    """


def _finite_float_or_none(value):
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except Exception:
        return None
    return parsed if math.isfinite(parsed) else None


def _safe_positive_float(value) -> float:
    parsed = _finite_float_or_none(value)
    return parsed if parsed is not None and parsed > 0 else 0.0


def fee_to_usdt(fee_dict: dict, order_dict: dict,
                base_override: str = "") -> float:
    """Convert a single CCXT fee dict to USDT.

    Rules in order:
      1. Stablecoin currency  return cost directly.
      2. Currency matches base coin  cost  fill price.
      3. Unknown discount token  conservative estimate.
    """
    fee, _known = _fee_to_usdt_known(fee_dict, order_dict, base_override)
    return fee


def _fee_to_usdt_known(fee_dict: dict, order_dict: dict,
                       base_override: str = "") -> tuple[float, bool]:
    if not isinstance(fee_dict, dict):
        return 0.0, False
    parsed_cost = _finite_float_or_none(fee_dict.get("cost"))
    if parsed_cost is None:
        return 0.0, False
    cost = parsed_cost
    if cost == 0:
        return 0.0, True

    raw_currency = fee_dict.get("currency")
    if raw_currency is not None and not isinstance(raw_currency, str):
        return 0.0, False
    currency = (raw_currency or "").upper()

    if currency in STABLECOIN_EQUIVALENTS:
        return cost, True

    base = (
        base_override.upper()
        if isinstance(base_override, str) and base_override
        else ""
    )
    if not base and isinstance(order_dict, dict):
        symbol = order_dict.get("symbol")
        if isinstance(symbol, str) and "/" in symbol:
            base = symbol.split("/")[0].upper()
        elif isinstance(symbol, str) and symbol.endswith("USDT"):
            base = symbol[:-4].upper()

    if currency == base:
        fill_price = _safe_fill_price(order_dict)
        if fill_price > 0:
            converted = cost * fill_price
            return (converted, True) if math.isfinite(converted) else (0.0, False)

    if cost < 0:
        return 0.0, False
    fallback = _discount_fallback(order_dict)
    # A notional-rate fallback is conservative, but it is not exchange proof
    # of the discount-token fee.  Keep ``known`` false so callers may refetch
    # final fee truth and never combine a proved subtotal with an inferred
    # second full-order fee as though the plural list were complete.
    return fallback, False


def extract_fee_usdt(order: dict, base_override: str = "") -> float:
    """Extract total fees from a CCXT order dict, in USDT.
    Avoids double-counting by using `fees` list only when non-empty
    with valid entries (else falls back to singular `fee`)."""
    fee, _known = extract_fee_usdt_known(order, base_override)
    return fee


def extract_fee_usdt_known(
    order: dict,
    base_override: str = "",
) -> tuple[float, bool]:
    """Return the fee and whether the exchange payload proves that value."""
    if not isinstance(order, dict):
        return 0.0, False

    fees_list = order.get("fees") or []
    if isinstance(fees_list, list):
        valid_entries = [
            f for f in fees_list
            if isinstance(f, dict)
            and _finite_float_or_none(f.get("cost")) is not None
        ]
        if valid_entries:
            total = 0.0
            # A plural fee array is complete only when every component is a
            # structurally usable fee row.  Silently dropping one malformed
            # component and declaring the remaining subtotal authoritative
            # can understate money accounting and suppress a valid singular
            # exchange summary or final refetch.
            all_known = len(valid_entries) == len(fees_list)
            for fee_dict in valid_entries:
                fee, known = _fee_to_usdt_known(
                    fee_dict, order, base_override)
                all_known = all_known and known
                total += fee
            if math.isfinite(total):
                if all_known:
                    return total, True
                singular_fee, singular_known = _fee_to_usdt_known(
                    order.get("fee"), order, base_override
                )
                if singular_known:
                    return singular_fee, True
                return total, False
            return 0.0, False

    return _fee_to_usdt_known(order.get("fee"), order, base_override)


def _has_negative_fee_evidence(order: dict) -> bool:
    """Whether the authoritative fee payload proves a rebate."""
    if not isinstance(order, dict):
        return False
    fees_list = order.get("fees") or []
    sources = []
    if isinstance(fees_list, list):
        sources = [
            fee for fee in fees_list
            if isinstance(fee, dict)
            and _finite_float_or_none(fee.get("cost")) is not None
        ]
    if not sources and isinstance(order.get("fee"), dict):
        sources = [order["fee"]]
    return any(
        (cost := _finite_float_or_none(fee.get("cost"))) is not None
        and cost < 0
        for fee in sources
    )


def estimate_fee_usdt(amount_coins: float, fill_price: float,
                      taker_rate: Optional[float] = None) -> float:
    """Estimate the USDT fee when the exchange didn't return one."""
    if taker_rate is None:
        taker_rate = DEFAULT_TAKER_FEE
    amt = _safe_positive_float(amount_coins)
    px = _safe_positive_float(fill_price)
    rate = _safe_positive_float(taker_rate)
    if amt <= 0 or px <= 0 or rate <= 0:
        return 0.0
    estimated = amt * px * rate
    return round(estimated, 6) if math.isfinite(estimated) else 0.0


def extract_or_estimate(order: dict, fill_price: float,
                        taker_rate: Optional[float] = None,
                        base_override: str = "") -> float:
    """Return a known exchange fee, otherwise estimate as fallback."""
    real, known = extract_fee_usdt_known(order, base_override)
    if known and (real != 0 or isinstance(order, FinalSpotTradeFeeOrder)):
        return real
    if _has_negative_fee_evidence(order):
        return real if known else 0.0
    filled = _first_positive_order_value(order, "filled", "amount")
    if taker_rate is None:
        taker_rate = DEFAULT_TAKER_FEE
    return estimate_fee_usdt(filled, fill_price, taker_rate)


def extract_or_estimate_with_refetch(ex, order: dict, symbol_full: str,
                                      fill_price: float,
                                      taker_rate: Optional[float] = None,
                                      base_override: str = "",
                                      max_attempts: int = 2,
                                      retry_delay: float = 0.4, *,
                                      booked_fill: Optional[float] = None) -> float:
    """
    Wenn `extract_fee_usdt(order) == 0`, ldt das Order via `fetch_order(id)`
    neu bevor geschtzt wird. Bitget liefert bei Market-Orders erste Response
    ohne Fee-Info; nach ~300-500ms hat die Order finale Fee-Daten.

    Args:
        ex: ccxt exchange
        order: das CCXT order dict aus create_order/create_market_*
        symbol_full: e.g. "BTC/USDT:USDT"
        fill_price: actual fill price for estimate fallback
        taker_rate: optional override
        base_override: e.g. "BTC"
        max_attempts: re-fetches versucht
        retry_delay: Sekunden zwischen Re-Fetches
        booked_fill: Bind exit fees and the fallback estimate to this fill.

    Returns:
        Fee in USDT (real when extractable, otherwise estimated).
    """
    import time as _time

    if booked_fill is None:
        estimate_filled = _first_positive_order_value(order, "filled", "amount")
    else:
        estimate_filled = _safe_positive_float(booked_fill)
        if estimate_filled == 0.0:
            return 0.0
    if booked_fill is None or _first_positive_order_value(order, "filled") == estimate_filled:
        real, known = extract_fee_usdt_known(order, base_override)
        if known and (real != 0 or isinstance(order, FinalSpotTradeFeeOrder)):
            return real
        if _has_negative_fee_evidence(order):
            return real if known else 0.0

    # Re-fetch once the exchange has had time to attach fee details.
    order_id = (
        order_id_text_or_none(order.get("id"))
        or order_id_text_or_none(order.get("orderId"))
    )
    if order_id and ex is not None and symbol_full:
        for _attempt in range(max_attempts):
            _time.sleep(retry_delay)
            try:
                reservation = try_consume_api_call(
                    "spot_fee_quote_fetch_order",
                    critical=True,
                    return_reservation=True,
                )
            except Exception:
                break
            if not reservation:
                break
            try:
                refreshed = ex.fetch_order(order_id, symbol_full)
                if not isinstance(refreshed, dict) or not refreshed:
                    raise TypeError(
                        "spot fee quote refetch returned no order object"
                    )
                raw_order_ids = []
                for source in (
                    refreshed,
                    refreshed.get("info")
                    if isinstance(refreshed.get("info"), dict)
                    else {},
                ):
                    for key in ("id", "orderId", "order_id", "orderID"):
                        raw_value = source.get(key)
                        if raw_value not in (None, ""):
                            raw_order_ids.append(
                                order_id_text_or_none(raw_value)
                            )
                if any(value is None for value in raw_order_ids):
                    raise ValueError(
                        "spot fee quote refetch returned invalid order id"
                    )
                refreshed_order_ids = set(raw_order_ids)
                if (refreshed_order_ids or booked_fill is not None) and refreshed_order_ids != {order_id}:
                    raise ValueError(
                        "spot fee quote refetch changed order id"
                    )
                if not explicit_trade_symbol_matches(refreshed, symbol_full):
                    raise ValueError(
                        "spot fee quote refetch changed order symbol"
                    )
                if booked_fill is not None:
                    if _first_positive_order_value(refreshed, "filled") != estimate_filled:
                        continue  # Fees belong to a different or unproven fill amount.
                else:
                    refreshed_filled = _first_positive_order_value(refreshed, "filled", "amount")
                    if refreshed_filled > 0:
                        estimate_filled = refreshed_filled
                real, known = extract_fee_usdt_known(
                    refreshed, base_override
                )
                if known and real != 0:
                    return real
                if _has_negative_fee_evidence(refreshed):
                    return real if known else 0.0
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error(
                            "spot_fee_quote_fetch_order", reservation
                        )
                    except Exception:
                        pass
                continue

    # Letzter Resort: estimate
    if taker_rate is None:
        taker_rate = DEFAULT_TAKER_FEE
    return estimate_fee_usdt(estimate_filled, fill_price, taker_rate)


def base_currency_fee_amount(order: dict, base_currency: str) -> float:
    """Return total fee amount paid in the BASE currency (z.B. PEPE).
    Was Bots subtrahieren um real coin balance nach Trade zu berechnen."""
    if not isinstance(order, dict) or not isinstance(base_currency, str):
        return 0.0

    base_upper = base_currency.upper()
    if not base_upper:
        return 0.0
    total = 0.0

    sources = []
    fees_list = order.get("fees") or []
    if isinstance(fees_list, list):
        valid = [f for f in fees_list if isinstance(f, dict)]
        if valid:
            sources = valid

    if not sources:
        single = order.get("fee")
        if isinstance(single, dict):
            sources = [single]

    for fee in sources:
        try:
            raw_currency = fee.get("currency")
            if raw_currency is not None and not isinstance(raw_currency, str):
                continue
            currency = (raw_currency or "").upper()
            if currency == base_upper:
                cost = _finite_float_or_none(fee.get("cost"))
                if cost is not None and cost != 0:
                    total += cost
        except Exception:
            continue

    return total if math.isfinite(total) else 0.0


def _safe_fill_price(order_dict: dict) -> float:
    """Read fill price from order dict, preferring `average`."""
    if not isinstance(order_dict, dict):
        return 0.0
    for key in ("average", "price"):
        val = order_dict.get(key)
        fv = _safe_positive_float(val)
        if fv > 0:
            return fv
    cost = _safe_positive_float(order_dict.get("cost"))
    filled = _safe_positive_float(order_dict.get("filled"))
    if cost > 0 and filled > 0:
        price = cost / filled
        return price if math.isfinite(price) else 0.0
    return 0.0


def _first_positive_order_value(order_dict: dict, *keys: str) -> float:
    if not isinstance(order_dict, dict):
        return 0.0
    for key in keys:
        parsed = _safe_positive_float(order_dict.get(key))
        if parsed > 0:
            return parsed
    return 0.0


def _discount_fallback(order_dict: dict) -> float:
    """Conservative fee estimate when currency is unknown discount token."""
    if not isinstance(order_dict, dict):
        return 0.0
    filled = _first_positive_order_value(order_dict, "filled", "amount")
    price  = _safe_fill_price(order_dict)
    if filled > 0 and price > 0:
        return estimate_fee_usdt(filled, price, DISCOUNT_TOKEN_FALLBACK_RATE)
    return 0.0
