"""
bot_utils/futures_order.py  Futures-specific order helpers.

Extracted from main_bot_futures.py:
  create_order_with_retry  fail-closed entry / bounded reduce-only placement
  classify_order_state  CCXT status  bot state machine
  is_terminal_order_state
  convert_fee_to_usdt_futures  futures fees handle inverse contracts
  extract_order_fee_futures
  verify_position_closed  confirm contracts==0 after close
  get_maintenance_margin_rate
  get_exchange_liq_price
  Adaptive retry backoff (module-level)
"""
from __future__ import annotations

from trading.original_close_capture import (
    NATIVE_CALL_NOT_DISPATCHED, invoke_native_close_leaf, observe_native_close_call,
    _active as _active_native_close_capture,
    observes_mexc_close_recovery_budget,
    replay_protective_create_clock, uses_recorded_mexc_close_wire,
)
import json
import math
import re
import threading
import time
from decimal import Decimal
from typing import Tuple, Optional

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.network_retry import RetryForbiddenError
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
    strict_order_snapshot_equal,
)


def _utc_now_str() -> str:
    """Lazy UTC timestamp helper (avoids circular import)."""
    from core.logger import _date
    return _date()


#  Order state machine 

ORDER_STATE_CREATED = "created"
ORDER_STATE_SUBMITTED = "submitted"
ORDER_STATE_ACKNOWLEDGED = "acknowledged"
ORDER_STATE_PARTIALLY_FILLED = "partially_filled"
ORDER_STATE_FILLED = "filled"
ORDER_STATE_FAILED = "failed"
ORDER_STATE_CANCELED = "canceled"
ORDER_STATE_EXPIRED = "expired"

# Fraction of the order amount that must be filled to count as FILLED.
# Conservative default: 0.9999 (1bp tolerance).
ORDER_FILL_THRESHOLD = 0.9999
_MAX_NUMERIC_TEXT_CHARS = 128
_MAX_ORDER_ATTEMPTS = 5
_MAX_FEE_REFETCH_DELAY_SECONDS = 5.0
_ASCII_NUMBER_TEXT_RE = re.compile(
    r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?\Z",
    re.ASCII,
)


def _finite_nonnegative_order_value(value) -> float:
    if type(value) not in (int, float, str):
        return 0.0
    if type(value) is str:
        if (
            len(value) > _MAX_NUMERIC_TEXT_CHARS
            or not value.isascii()
            or not value.isprintable()
            or _ASCII_NUMBER_TEXT_RE.fullmatch(value) is None
        ):
            return 0.0
    try:
        parsed = float(value)
    except Exception:
        return 0.0
    return parsed if math.isfinite(parsed) and parsed >= 0 else 0.0


def _finite_order_telemetry_value(value, *, positive: bool = False):
    if type(positive) is not bool:
        return None
    if value is None or type(value) not in (int, float, str):
        return None
    exact_text_value = None
    if type(value) is str:
        if (
            len(value) > _MAX_NUMERIC_TEXT_CHARS
            or not value.isascii()
            or not value.isprintable()
            or _ASCII_NUMBER_TEXT_RE.fullmatch(value) is None
        ):
            return None
        try:
            exact_text_value = Decimal(value)
        except (ArithmeticError, ValueError):
            return None
        if not exact_text_value.is_finite():
            return None
    try:
        parsed = float(value)
    except Exception:
        return None
    if not math.isfinite(parsed) or parsed < 0:
        return None
    if exact_text_value is not None and parsed == 0.0 and not exact_text_value.is_zero():
        return None
    if positive and parsed <= 0:
        return None
    return parsed


def _normalize_order_symbol(symbol_full) -> str:
    if type(symbol_full) is not str:
        return ""
    normalized = symbol_full.strip()
    if (
        not normalized
        or not normalized.isascii()
        or not normalized.isprintable()
        or any(char.isspace() for char in normalized)
    ):
        return ""
    return normalized


def _normalize_order_side(side, exchange_id: str = "") -> str:
    if type(side) is not str or type(exchange_id) is not str:
        return ""
    normalized = side.strip().lower()
    if exchange_id == "mexc":
        if normalized in {"1", "2"}:
            return "buy"
        if normalized in {"3", "4"}:
            return "sell"
    return normalized if normalized in {"buy", "sell"} else ""


def _normalize_order_position_side(position_side) -> str:
    if type(position_side) is not str:
        return ""
    normalized = position_side.strip().lower()
    return normalized if normalized in {"long", "short"} else ""


def _normalize_order_bool(value) -> Optional[bool]:
    if type(value) is bool:
        return value
    if type(value) in (int, float) and value in (0, 1):
        return bool(value)
    if type(value) is str:
        normalized = value.strip().lower()
        if normalized in {"1", "true", "yes"}:
            return True
        if normalized in {"0", "false", "no"}:
            return False
    return None


def _mexc_contract_action(side) -> tuple[str, str, bool] | None:
    return {
        "1": ("buy", "long", False),
        "2": ("buy", "short", True),
        "3": ("sell", "short", False),
        "4": ("sell", "long", True),
    }.get(_order_id_text(side))


def _mexc_close_mode_conflicts(order, expected_mode: str) -> bool:
    info = order.get('info') if isinstance(order, dict) else None
    mode = info.get('positionMode') if type(info) is dict else None
    # Historical order rows can omit the field or report zero (unknown).
    if mode is None or (type(mode) is str and mode in ('', '0')) or (type(mode) is int and mode == 0):
        return False
    return _order_id_text(mode) != expected_mode


def _trade_info_for_order_evidence(
    trade: dict,
    exchange_id: str = "",
) -> tuple[dict, bool]:
    """Return trade info safe to validate with order-response semantics."""
    if type(trade) is not dict:
        return {}, False
    raw_info = dict.get(trade, "info")
    info = dict(raw_info) if isinstance(raw_info, dict) else {}
    if type(exchange_id) is not str:
        return info, False
    if exchange_id.strip().lower() != "mexc":
        return info, True
    raw_side = dict.get(info, "side")
    if raw_side is None or (type(raw_side) is str and raw_side == ""):
        return info, True
    if type(raw_side) not in (str, int):
        return info, False
    # MEXC contract deal rows use the same 1..4 action codes as orders:
    # 1=open long, 2=close short, 3=open short, 4=close long. Verify the
    # resulting order direction against CCXT's unified side. Retain numeric
    # action evidence so later validation can also prove leg and reduce-only.
    mexc_action = _mexc_contract_action(raw_side)
    trade_side = (
        mexc_action[0]
        if mexc_action is not None
        else _normalize_order_side(raw_side)
    )
    unified_side = _normalize_order_side(dict.get(trade, "side"))
    if not trade_side or unified_side != trade_side:
        return info, False
    if mexc_action is None:
        # Some adapters expose only a second unified side string in ``info``;
        # it carries no leg/action evidence and must not be parsed as 1..4.
        info.pop("side", None)
    return info, True


def _normalize_order_status(status) -> str:
    if type(status) is not str:
        return ""
    return status.strip().lower()


def _normalize_max_attempts(max_attempts) -> int:
    if type(max_attempts) is not int:
        return 0
    return max_attempts if 0 < max_attempts <= _MAX_ORDER_ATTEMPTS else 0


def _normalize_order_params(params):
    if params is None:
        return {}
    if not isinstance(params, dict):
        return None
    return dict(params)


def classify_order_state(order) -> str:
    """Map a CCXT order dict to a bot state-machine string."""
    if type(order) is not dict:
        return ORDER_STATE_FAILED
    status = _normalize_order_status(dict.get(order, "status"))
    filled = _finite_nonnegative_order_value(dict.get(order, "filled"))
    amount = _finite_nonnegative_order_value(dict.get(order, "amount"))

    # Some venue/native recovery payloads use ``filled`` instead of CCXT's
    # canonical ``closed``.  Require physical fill evidence before accepting
    # that alias as terminal; status text alone must not create a phantom fill.
    if status == "filled" and filled > 0:
        return ORDER_STATE_FILLED
    if status == "closed":
        return ORDER_STATE_FILLED
    if status in ("canceled", "cancelled"):
        return ORDER_STATE_CANCELED
    if status == "expired":
        return ORDER_STATE_EXPIRED
    if status == "rejected":
        return ORDER_STATE_FAILED
    if status == "open":
        if amount > 0 and filled >= amount * ORDER_FILL_THRESHOLD:
            return ORDER_STATE_FILLED
        if filled > 0 and amount > 0 and filled < amount:
            return ORDER_STATE_PARTIALLY_FILLED
        return ORDER_STATE_ACKNOWLEDGED

    if amount > 0 and filled >= amount * ORDER_FILL_THRESHOLD:
        return ORDER_STATE_FILLED
    if filled > 0:
        return ORDER_STATE_PARTIALLY_FILLED
    return ORDER_STATE_SUBMITTED


def is_terminal_order_state(state: str) -> bool:
    return state in (ORDER_STATE_FILLED, ORDER_STATE_FAILED,
                     ORDER_STATE_CANCELED, ORDER_STATE_EXPIRED)


#  Adaptive retry backoff 

_RETRY_FAIL_WINDOW = 60.0
_retry_fail_log: list = []
_retry_fail_lock = threading.Lock()


def _record_retry_failure() -> None:
    with _retry_fail_lock:
        _retry_fail_log.append(time.monotonic())


def _retry_backoff_multiplier() -> float:
    """1-8 multiplier based on transient-failure density in last 60s."""
    now = time.monotonic()
    with _retry_fail_lock:
        cutoff = now - _RETRY_FAIL_WINDOW
        _retry_fail_log[:] = [t for t in _retry_fail_log if t >= cutoff]
        n = len(_retry_fail_log)
    if n <= 2:
        return 1.0
    if n <= 4:
        return 2.0
    if n <= 6:
        return 4.0
    return 8.0


# Permanent (non-retryable) order-error patterns, compiled once at module
# load into a single regex.
_PERMANENT_PATTERN_STRINGS = (
    r"insufficient\s+balance",
    r"insufficient\s+funds",
    r"insufficient\s+margin",
    r"invalid\s+symbol",
    r"symbol\s+not",
  r"market\s+not\s+(?:found|exist)",
    r"does\s+not\s+exist",
    r"min\s+notional",
    r"below\s+min",
    r"precision",
    r"lot\s+size",
    r"exceeds\s+maximum",
    r"reduce[-\s]only",
    r"position\s+not\s+exist",
    r"position\s+is\s+nonexistent",
    r"nonexistent\s+or\s+closed",
    r"no\s+open\s+position",
  # MEXC 8823  pair being DELISTED, "new positions cannot be opened".
    # Retrying never helps (exchange-side block); fail fast and skip the leg.
    r"\b8823\b",
    r"will\s+be\s+delisted",
    r"new\s+positions\s+cannot\s+be\s+opened",
)
_PERMANENT_PATTERN_RE = re.compile(
    "|".join(f"(?:{p})" for p in _PERMANENT_PATTERN_STRINGS),
    re.IGNORECASE
)


def _is_permanent_error(err_str: str) -> bool:
    """True if the error message matches a non-retryable pattern."""
    return bool(_PERMANENT_PATTERN_RE.search(err_str))


_NO_POSITION_PATTERN_RE = re.compile(
    r"position\s+(?:does\s+not\s+exist|not\s+exist|not\s+found)"
    r"|position\s+is\s+nonexistent"
    r"|nonexistent\s+or\s+closed"
    r"|no\s+(?:open\s+)?position\b(?!\s+(?:mode|side|size)\b)"
    r"|zero\s+position",
    re.IGNORECASE,
)

_RATE_LIMIT_CODE_RE = re.compile(
    r'(?:["\']?code["\']?\s*[:=]\s*510\b|\bcode\s+510\b)',
    re.IGNORECASE,
)


class _InvalidOrderResponse(RuntimeError):
    pass


def is_no_position_error(exc_or_text) -> bool:
    """True only for exchange errors that imply the position is already flat.

    This is narrower than the generic permanent-order classifier: precision,
    min-notional, balance, or symbol errors are permanent too, but must not
    trigger local close accounting/cleanup.
    """
    return bool(_NO_POSITION_PATTERN_RE.search(str(exc_or_text or "")))


def _is_rate_limit_error(err_str: str) -> bool:
    """MEXC code 510 / 429 / 'too frequent' - transient; needs a longer wait."""
    try:
        from bot_utils.network_retry import is_rate_limited
        return is_rate_limited(Exception(err_str))
    except Exception:
        s = err_str.lower()
        return ("too frequent" in s or "too many request" in s
                or "rate limit" in s or "ratelimit" in s or "429" in s
                or bool(_RATE_LIMIT_CODE_RE.search(s)))


# Exchange-specific keys that carry the client order id inside the raw
# ``info`` payload. CCXT normalises most into top-level ``clientOrderId``, but
# not every exchange/version does  when it doesn't, matching only the
# top-level key silently fails and the retry can open a SECOND position. We
# also scan these nested aliases so the idempotency guard holds on more venues.
_CLIENT_ID_INFO_KEYS = (
    "clientOrderId", "clientOid", "client_oid", "newClientOrderId",
    "origClientOrderId", "clientOrderID", "cl_ord_id", "clOrdId",
    "externalOid", "external_oid", "orderLinkId", "order_link_id",
)


def _order_id_text(value) -> str:
    return order_id_text_or_none(value) or ""


class FuturesOrderOutcomeUnknown(RetryForbiddenError):
    """A Futures order may exist, but its create response was not recovered."""

    def __init__(self, client_order_id):
        cid = _order_id_text(client_order_id) or "[invalid]"
        self.client_order_id = cid
        super().__init__(
            "futures order outcome unknown "
            f"(clientOrderId={cid})"
        )


class FuturesOrderNotSubmitted(RuntimeError):
    """The order was not accepted: blocked locally or explicitly rejected."""


class FuturesOrderDeadlineExpired(FuturesOrderNotSubmitted):
    """A single-attempt close expired locally before the SDK was called."""


class FuturesEntryDispatchNotAdmitted(FuturesOrderNotSubmitted):
    """The entry admission check did not authorize the local SDK call."""


class FuturesOpeningRestricted(FuturesOrderNotSubmitted):
    """MEXC explicitly rejected this opening request with regional code 8950."""


class FuturesAccountOpeningRestricted(FuturesOrderNotSubmitted):
    """MEXC explicitly rejected an opening request under account risk control."""

    reason = "MEXC 6009: account risk control blocks opening positions"


def _mexc_exchange_error_response(error: Exception) -> dict | None:
    """Decode the MEXC response body carried by CCXT's ExchangeError."""
    from ccxt import ExchangeError

    if not isinstance(error, ExchangeError):
        return None
    text = str(error)
    if not text.startswith("mexc ") or len(text) > 4096:
        return None

    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate response field")
            result[key] = value
        return result

    try:
        response = json.loads(text[5:], object_pairs_hook=unique_object)
    except (TypeError, ValueError, RecursionError):
        return None
    return response if type(response) is dict else None


def _mexc_opening_restriction(exchange_id: str, error: Exception) -> FuturesOrderNotSubmitted | None:
    """Accept only the complete, unambiguous venue rejection response."""
    if exchange_id != "mexc":
        return None
    response = _mexc_exchange_error_response(error)
    if (
        response is None
        or response.get("success") is not False
        or type(response.get("code")) is not int
        or set(response) - {"success", "code", "message", "data"}
        or response.get("data") is not None
    ):
        return None
    code, message = response["code"], response.get("message")
    if code == 8950 and message == (
        "For risk management reasons, opening positions for this trading "
        "pair is unavailable in your country or region. You may only "
        "close existing positions."
    ):
        return FuturesOpeningRestricted("MEXC 8950: regional opening restriction; closing remains allowed")
    if code == 6009 and message == (
        "Position opening is currently unavailable for your account. "
        "Please go to Help Center to submit information for risk control removal."
    ):
        return FuturesAccountOpeningRestricted(FuturesAccountOpeningRestricted.reason)
    return None


class _TradeRecoveryOrder(dict):
    """Order-shaped snapshot created only from internally aggregated trades."""


def _first_order_id_text(*values) -> str:
    for value in values:
        text = _order_id_text(value)
        if text:
            return text
    return ""


def _explicit_order_ids(order: dict) -> set[str]:
    """Return every explicit venue order id carried by an order snapshot."""
    if type(order) not in (dict, _TradeRecoveryOrder):
        return set()
    info = dict.get(order, "info")
    if type(info) is not dict:
        info = {}
    info_id = None if type(order) is _TradeRecoveryOrder else info.get("id")
    return {
        value
        for value in (
            _order_id_text(dict.get(order, "id")),
            _order_id_text(dict.get(order, "orderId")),
            _order_id_text(dict.get(order, "order_id")),
            _order_id_text(dict.get(order, "orderID")),
            _order_id_text(info_id),
            _order_id_text(info.get("orderId")),
            _order_id_text(info.get("order_id")),
            _order_id_text(info.get("orderID")),
            _order_id_text(info.get("ordId")),
        )
        if value
    }


def _explicit_client_order_ids(order: dict) -> set[str]:
    """Return every explicit client order id carried by an order snapshot."""
    if type(order) not in (dict, _TradeRecoveryOrder):
        return set()
    info = dict.get(order, "info")
    if type(info) is not dict:
        info = {}
    return {
        value
        for value in (
            _order_id_text(dict.get(order, "clientOrderId")),
            *(_order_id_text(info.get(key)) for key in _CLIENT_ID_INFO_KEYS),
        )
        if value
    }


def _order_client_id_matches(o: dict, cid: str) -> bool:
    """True if order dict ``o`` carries client id ``cid`` - top-level first,
    then the raw ``info`` payload under known per-exchange aliases."""
    if type(o) not in (dict, _TradeRecoveryOrder):
        return False
    cid_text = _order_id_text(cid)
    if not cid_text:
        return False
    if _order_id_text(dict.get(o, "clientOrderId")) == cid_text:
        return True
    info = dict.get(o, "info")
    if type(info) is dict:
        for k in _CLIENT_ID_INFO_KEYS:
            if _order_id_text(info.get(k)) == cid_text:
                return True
    return False


def _order_client_id_conflicts(o: dict, cid: str) -> bool:
    """True when any explicit client-id evidence differs from the request."""
    if not isinstance(o, dict):
        return False
    expected = _order_id_text(cid)
    if not expected:
        return False
    observed = _explicit_client_order_ids(o)
    return bool(observed) and observed != {expected}


def _order_request_conflicts(
    order: dict,
    expected_symbol: str,
    expected_side: str,
    expected_position_side: str = "",
    exchange_id: str = "",
    expected_reduce_only: Optional[bool] = None,
    allow_one_way_position_side: bool = False,
    expected_client_id: Optional[str] = None,
    expected_amount: Optional[float] = None,
) -> bool:
    """Reject explicit response evidence that contradicts the request."""
    if type(order) not in (dict, _TradeRecoveryOrder):
        return False
    if type(expected_symbol) is not str:
        return True
    if type(expected_side) is not str:
        return True
    if type(expected_position_side) is not str:
        return True
    if (
        expected_reduce_only is not None
        and type(expected_reduce_only) is not bool
    ):
        return True
    if type(allow_one_way_position_side) is not bool:
        return True
    if type(exchange_id) is not str:
        return True
    if (
        expected_client_id is not None
        and type(expected_client_id) not in (str, int)
    ):
        return True
    if order.get("_bot_recovery_conflict") is True:
        return True
    if len(_explicit_order_ids(order)) > 1:
        return True
    if expected_client_id and _order_client_id_conflicts(
        order, expected_client_id
    ):
        return True
    if expected_amount is not None:
        requested = _finite_order_telemetry_value(
            expected_amount, positive=True
        )
        if requested is None:
            return True
        tolerance = max(1e-12, requested * 1e-9)
        raw_amount = order.get("amount")
        if raw_amount is not None and not (
            type(raw_amount) is str and raw_amount == ""
        ):
            observed_amount = _finite_order_telemetry_value(
                raw_amount, positive=True
            )
            if observed_amount is None:
                return True
            if isinstance(order, _TradeRecoveryOrder):
                if observed_amount > requested + tolerance:
                    return True
            elif abs(observed_amount - requested) > tolerance:
                return True
        raw_filled = order.get("filled")
        if raw_filled is not None and not (
            type(raw_filled) is str and raw_filled == ""
        ):
            observed_filled = _finite_order_telemetry_value(raw_filled)
            if (
                observed_filled is None
                or observed_filled > requested + tolerance
            ):
                return True
    status = _normalize_order_status(order.get("status"))
    raw_filled = order.get("filled")
    raw_filled_present = raw_filled is not None and not (
        type(raw_filled) is str and raw_filled == ""
    )
    if status in ("closed", "filled") and raw_filled_present:
        terminal_filled = _finite_order_telemetry_value(raw_filled)
        if terminal_filled is None or terminal_filled <= 0:
            return True
    if status == "rejected" and _order_response_has_fill_evidence(order):
        return True
    raw_symbol = order.get("symbol")
    if raw_symbol not in (None, ""):
        observed_symbol = _normalize_order_symbol(raw_symbol)
        if not observed_symbol or observed_symbol != expected_symbol:
            return True
    expected_leg = _normalize_order_position_side(expected_position_side)
    raw_info = order.get("info")
    if raw_info is None or (type(raw_info) is str and raw_info == ""):
        info = {}
    elif type(raw_info) is not dict:
        return True
    else:
        info = raw_info
    raw_side = order.get("side")
    mexc_action = None
    if exchange_id == "mexc":
        raw_venue_side = info.get("side")
        if raw_venue_side not in (None, ""):
            venue_side = _order_id_text(raw_venue_side)
            if venue_side not in {"1", "2", "3", "4"}:
                return True
            raw_side = venue_side
            mexc_action = _mexc_contract_action(venue_side)
    if exchange_id == "mexc" and mexc_action is None:
        mexc_action = _mexc_contract_action(raw_side)
    if exchange_id == "mexc":
        position_type = info.get("positionType")
        if position_type not in (None, ""):
            position_type_leg = {"1": "long", "2": "short"}.get(
                _order_id_text(position_type)
            )
            if position_type_leg is None:
                return True
            if expected_leg and position_type_leg != expected_leg:
                return True
            if mexc_action is not None and position_type_leg != mexc_action[1]:
                return True
    if mexc_action is not None:
        observed_side, observed_leg, observed_reduce_only = mexc_action
        if observed_side != expected_side:
            return True
        if expected_leg and observed_leg != expected_leg:
            return True
        if (
            expected_reduce_only is not None
            and observed_reduce_only is not expected_reduce_only
        ):
            return True
    if raw_side not in (None, ""):
        observed_side = _normalize_order_side(raw_side, exchange_id)
        if not observed_side or observed_side != expected_side:
            return True
    sources = (order, info)
    if expected_reduce_only is not None:
        okx_raw_reduce_evidence = exchange_id != "okx" or any(
            key in info
            and info.get(key) is not None
            and not (
                isinstance(info.get(key), str)
                and not info.get(key).strip()
            )
            for key in ("reduceOnly", "reduce_only")
        )
        for source in sources:
            for key in ("reduceOnly", "reduce_only"):
                if key not in source:
                    continue
                raw_reduce_only = source.get(key)
                if raw_reduce_only is None or (
                    isinstance(raw_reduce_only, str)
                    and not raw_reduce_only.strip()
                ):
                    continue
                observed_reduce_only = _normalize_order_bool(raw_reduce_only)
                if (
                    source is order
                    and exchange_id == "okx"
                    and raw_reduce_only is False
                    and not okx_raw_reduce_evidence
                ):
                    # CCXT synthesizes top-level False for OKX place-order
                    # acknowledgements even though the venue ACK contains no
                    # reduce-only evidence.  Only raw info is authoritative.
                    continue
                if observed_reduce_only is None:
                    return True
                if observed_reduce_only is not expected_reduce_only:
                    return True
    for source in sources:
        for key in ("positionSide", "posSide", "holdSide"):
            raw_leg = source.get(key)
            if raw_leg in (None, ""):
                continue
            observed_leg = _normalize_order_position_side(raw_leg)
            raw_leg_text = str(raw_leg).strip().lower()
            if expected_leg:
                if (
                    not observed_leg
                    and allow_one_way_position_side
                    and raw_leg_text in {"both", "net"}
                ):
                    continue
                # Bitget Classic one-way responses report the physical leg as
                # net. Admit only this exact raw source form with an explicit
                # reduce-only request, raw YES/yes and consistent closing side.
                if (exchange_id == "bitget" and source is info and key == "posSide"
                        and type(raw_leg) is str and raw_leg == "net"
                        and type(info.get("posMode")) is str
                        and info["posMode"] == "one_way_mode"
                        and expected_reduce_only is True
                        and type(info.get("reduceOnly")) is str
                        and info["reduceOnly"] in ("YES", "yes")
                        and type(info.get("side")) is str
                        and type(raw_side) is str
                        and info["side"] == raw_side == expected_side
                        and ((expected_leg == "long" and expected_side == "sell")
                             or (expected_leg == "short" and expected_side == "buy"))):
                    continue
                if not observed_leg or observed_leg != expected_leg:
                    return True
            elif raw_leg_text not in {"both", "net"}:
                return True
    return False


def _order_refresh_conflicts(
    original_order: dict,
    refreshed_order: dict,
    expected_symbol: str,
    expected_side: str,
    expected_position_side: str = "",
    exchange_id: str = "",
    expected_reduce_only: Optional[bool] = None,
    allow_one_way_position_side: bool = False,
    expected_client_id: Optional[str] = None,
    expected_amount: Optional[float] = None,
) -> bool:
    """Reject a refresh that cannot be bound to its original request."""
    if not isinstance(original_order, dict) or not isinstance(
        refreshed_order, dict
    ):
        return True
    original_ids = _explicit_order_ids(original_order)
    refreshed_ids = _explicit_order_ids(refreshed_order)
    if len(original_ids) != 1 or len(refreshed_ids) > 1:
        return True
    refresh_can_release_state = (
        _order_response_has_fill_evidence(refreshed_order)
        or _order_confirmed_terminal_zero_fill(refreshed_order)
    )
    if refresh_can_release_state and refreshed_ids != original_ids:
        return True
    if refreshed_ids and refreshed_ids != original_ids:
        return True
    if exchange_id == 'mexc':
        original_info = original_order.get('info')
        if type(original_info) is dict:
            mode = _order_id_text(original_info.get('positionMode'))
            if mode in ('1', '2') and _mexc_close_mode_conflicts(refreshed_order, mode):
                return True
    request = (
        expected_symbol,
        expected_side,
        expected_position_side,
        exchange_id,
    )
    request_options = {
        "expected_reduce_only": expected_reduce_only,
        "allow_one_way_position_side": allow_one_way_position_side,
        "expected_client_id": expected_client_id,
        "expected_amount": expected_amount,
    }
    return _order_request_conflicts(
        original_order,
        *request,
        **request_options,
    ) or _order_request_conflicts(
        refreshed_order,
        *request,
        **request_options,
    )


def _requested_position_side(params: dict) -> str:
    """Return a normalized explicit hedge leg from outbound order params."""
    if type(params) is not dict:
        return ""
    for key in ("positionSide", "posSide", "holdSide"):
        raw_leg = dict.get(params, key)
        if raw_leg not in (None, ""):
            return _normalize_order_position_side(raw_leg)
    return ""


def _order_response_has_evidence(order: dict) -> bool:
    """True when a create_order response contains minimal exchange evidence."""
    if type(order) is not dict:
        return False
    if _explicit_order_ids(order):
        return True
    status = _normalize_order_status(dict.get(order, "status"))
    if status in (
        "open", "new", "partially_filled",
        "partiallyfilled", "canceled", "cancelled", "expired", "rejected",
    ):
        return True
    return (
        _finite_nonnegative_order_value(dict.get(order, "filled")) > 0
        or _finite_nonnegative_order_value(dict.get(order, "cost")) > 0
    )


def _order_response_has_fill_evidence(order: dict) -> bool:
    if type(order) not in (dict, _TradeRecoveryOrder):
        return False
    return (
        _finite_nonnegative_order_value(dict.get(order, "filled")) > 0
        or _finite_nonnegative_order_value(dict.get(order, "cost")) > 0
    )


def _order_landed(o: dict) -> bool:
    """True if a recovered order should be treated as already placed.

    Accept it when it has physical fill evidence, is live/accepted, or carries
    a real exchange id. A terminal canceled/expired/rejected status only proves
    no placement when there is no fill: exchanges can cancel the unfilled
    remainder after a partial execution."""
    if type(o) not in (dict, _TradeRecoveryOrder):
        return False
    order_ids = _explicit_order_ids(o)
    if len(order_ids) > 1:
        return False
    status = _normalize_order_status(dict.get(o, "status"))
    if status == "rejected":
        return False
    if _order_response_has_fill_evidence(o):
        return True
    if status in ("canceled", "cancelled", "expired"):
        return False
    if status in ("open", "new", "partially_filled", "partiallyfilled"):
        return True
    return bool(order_ids)


def _order_confirmed_terminal_zero_fill(order: dict) -> bool:
    """Require explicit terminal zero fill without contradictory execution data."""
    if type(order) not in (dict, _TradeRecoveryOrder):
        return False
    if _normalize_order_status(dict.get(order, "status")) not in (
        "canceled",
        "cancelled",
        "expired",
        "rejected",
    ):
        return False
    filled = _finite_order_telemetry_value(dict.get(order, "filled"))
    if filled != 0:
        return False
    info = dict.get(order, "info")
    if info is not None and type(info) is not dict:
        return False
    for source in (order, info):
        if source is None:
            continue
        for key in ("trades", "fills"):
            related = dict.get(source, key)
            if related is not None and (type(related) not in (list, tuple) or related):
                return False
    raw_remaining = dict.get(order, "remaining")
    if raw_remaining is not None and not (type(raw_remaining) is str and raw_remaining == ""):
        remaining = _finite_order_telemetry_value(raw_remaining)
        amount = _finite_order_telemetry_value(dict.get(order, "amount"))
        if remaining is None or amount is None or remaining != amount:
            return False
    if type(info) is dict:
        for key in (
            "baseVolume",
            "dealVol",
            "dealSize",
            "executedQty",
            "filledSize",
            "filledQty",
            "filled_qty",
            "filled_amount",
            "cumExecQty",
            "cumQty",
            "accFillSz",
        ):
            if key not in info:
                continue
            raw_value = info.get(key)
            if raw_value in (None, ""):
                continue
            observed = _finite_order_telemetry_value(raw_value)
            if observed is None or observed > 0:
                return False
        for key in (
            "dealMoney",
            "cumQuote",
            "cumExecValue",
            "executedValue",
            "fillNotional",
            "filledValue",
            "filled_total",
            "quoteVolume",
            "quoteSize",
        ):
            if key not in info:
                continue
            raw_value = info.get(key)
            if raw_value in (None, ""):
                continue
            observed = _finite_order_telemetry_value(raw_value)
            if observed is None or observed > 0:
                return False
        gate_totals = []
        for source in (
            info,
            info.get("put"),
            info.get("initial"),
        ):
            if source is None:
                continue
            if not isinstance(source, dict):
                return False
            for key in ("amount", "size"):
                raw_value = source.get(key)
                if raw_value in (None, ""):
                    continue
                parsed = _finite_order_telemetry_value(raw_value)
                if parsed is None:
                    return False
                gate_totals.append(parsed)
        raw_left = info.get("left")
        if gate_totals and raw_left not in (None, ""):
            left = _finite_order_telemetry_value(raw_left)
            if left is None:
                return False
            for total in gate_totals:
                tolerance = max(1e-12, total * 1e-9)
                if left > total + tolerance or total - left > tolerance:
                    return False
    raw_cost = dict.get(order, "cost")
    if raw_cost in (None, ""):
        return True
    cost = _finite_order_telemetry_value(raw_cost)
    return cost == 0


def _order_from_recovery_trades(
    trades: list[dict],
    cid: str,
    symbol_full: str,
    expected_amount: Optional[float] = None,
    exchange_id: str = "",
) -> dict:
    """Build one order-shaped snapshot from matching CCXT trade fills."""
    order_ids: set[str] = set()
    symbols: set[str] = set()
    sides: set[str] = set()
    fees: list[dict] = []
    filled = 0.0
    cost = 0.0
    cost_known = True
    price_notional = 0.0
    malformed = False
    first_info = {}
    unique_trades: list[dict] = []
    trades_by_id: dict[str, dict] = {}

    for trade in trades:
        info = trade.get("info")
        if not isinstance(info, dict):
            info = {}
        trade_ids = {
            value
            for value in (
                _order_id_text(trade.get("id")),
                _order_id_text(trade.get("tradeId")),
                _order_id_text(info.get("tradeId")),
                _order_id_text(info.get("trade_id")),
                _order_id_text(info.get("execId")),
                _order_id_text(info.get("fillId")),
            )
            if value
        }
        if len(trade_ids) != 1:
            malformed = True
            unique_trades.append(trade)
            continue
        trade_id = next(iter(trade_ids))
        previous = trades_by_id.get(trade_id)
        if previous is not None:
            if not strict_order_snapshot_equal(previous, trade):
                malformed = True
            continue
        trades_by_id[trade_id] = trade
        unique_trades.append(trade)

    for trade in unique_trades:
        info, trade_side_valid = _trade_info_for_order_evidence(
            trade, exchange_id
        )
        if not trade_side_valid:
            malformed = True
        if not first_info:
            first_info = dict(info)
        observed_order_ids = {
            value
            for value in (
                _order_id_text(trade.get("order")),
                _order_id_text(trade.get("orderId")),
                _order_id_text(trade.get("order_id")),
                _order_id_text(trade.get("orderID")),
                _order_id_text(info.get("orderId")),
                _order_id_text(info.get("order_id")),
                _order_id_text(info.get("orderID")),
                _order_id_text(info.get("ordId")),
            )
            if value
        }
        if len(observed_order_ids) == 1:
            order_ids.update(observed_order_ids)
        else:
            malformed = True
        if _order_client_id_conflicts(trade, cid):
            malformed = True

        raw_symbol = trade.get("symbol")
        if raw_symbol not in (None, ""):
            normalized_symbol = _normalize_order_symbol(raw_symbol)
            if normalized_symbol:
                symbols.add(normalized_symbol)
            else:
                malformed = True

        raw_side = trade.get("side")
        if raw_side not in (None, ""):
            normalized_side = _normalize_order_side(raw_side)
            if normalized_side:
                sides.add(normalized_side)
            else:
                malformed = True

        amount = _finite_order_telemetry_value(
            trade.get("amount"), positive=True
        )
        if amount is None:
            malformed = True
            continue
        filled += amount
        price = _finite_order_telemetry_value(
            trade.get("price"), positive=True
        )
        if price is None:
            malformed = True
        else:
            price_notional += amount * price
        raw_cost = trade.get("cost")
        explicit_cost = "cost" in trade and raw_cost not in (None, "")
        trade_cost = _finite_order_telemetry_value(raw_cost)
        if explicit_cost and trade_cost is None:
            malformed = True
        elif trade_cost is None:
            # Derivative trade cost includes contractSize.  Without an
            # explicit venue/CCXT cost it cannot be inferred from contracts.
            cost_known = False
        if trade_cost is not None:
            cost += trade_cost

        trade_fees = trade.get("fees")
        valid_trade_fees = (
            [dict(fee) for fee in trade_fees if isinstance(fee, dict)]
            if isinstance(trade_fees, list)
            else []
        )
        if valid_trade_fees:
            fees.extend(valid_trade_fees)
        elif isinstance(trade.get("fee"), dict):
            fees.append(dict(trade["fee"]))

    if len(order_ids) != 1 or len(symbols) > 1 or len(sides) > 1:
        malformed = True
    if symbols and symbol_full not in symbols:
        malformed = True
    if not math.isfinite(filled) or filled <= 0:
        malformed = True
    if expected_amount is not None:
        expected = _finite_order_telemetry_value(
            expected_amount, positive=True
        )
        if expected is None:
            malformed = True
        else:
            tolerance = max(1e-12, expected * 1e-9)
            if filled > expected + tolerance:
                malformed = True
    if not math.isfinite(cost):
        malformed = True
    if not math.isfinite(price_notional):
        malformed = True
    total_cost = cost if cost_known and not malformed else None
    average = (
        price_notional / filled
        if not malformed and filled > 0
        else None
    )
    return _TradeRecoveryOrder({
        "id": next(iter(order_ids), None),
        "clientOrderId": cid,
        "symbol": next(iter(symbols), symbol_full),
        "side": next(iter(sides), None),
        "status": "closed",
        "filled": filled if filled > 0 and math.isfinite(filled) else None,
        "amount": filled if filled > 0 and math.isfinite(filled) else None,
        "cost": total_cost,
        "average": average,
        "price": average,
        "fee": fees[0] if len(fees) == 1 else None,
        "fees": fees,
        "trades": [dict(trade) for trade in unique_trades],
        "info": first_info,
        "_bot_recovery_from_trades": True,
        "_bot_recovery_conflict": malformed,
    })


def _find_order_by_client_id(
    ex,
    symbol_full: str,
    cid: str,
    log_event=None,
    lookup_status: Optional[dict] = None,
    expected_amount: Optional[float] = None,
    expected_side: Optional[str] = None,
    expected_position_side: str = "",
    exchange_id: str = "",
    expected_reduce_only: Optional[bool] = None,
    lookup_since_ms: Optional[int] = None,
    *,
    startup_entry_recovery: bool = False,
):
    """Locate an order by clientOrderId - open orders first, then recent
    history. Used to recover from a lost-response timeout so a retry doesn't
    open a SECOND position. Best-effort; never raises. Returns dict or None.

    Matches both the CCXT-normalised ``clientOrderId`` and the raw ``info``
    aliases (``clOrdId``, ``newClientOrderId``, ...) so the guard works on
    exchanges that don't surface the id at the top level.

    A failed lookup is logged (when ``log_event`` is supplied) and recorded in
    ``lookup_status``. The order wrapper is stricter still: any unresolved
    non-reduce-only create outcome is blocked because an instant market fill
    may legitimately be absent from open-order results."""
    source_status: dict[str, str] = {}
    source_complete: dict[str, bool] = {}
    if type(lookup_status) is dict:
        lookup_status.pop("mexc_exact_entry_envelope", None)
    if isinstance(lookup_status, dict):
        lookup_status["complete_negative"] = False

    def _set_source(source: str, state: str) -> None:
        source_status[source] = state
        if isinstance(lookup_status, dict):
            lookup_status["sources"] = dict(source_status)

    def _set_result(state: str) -> None:
        if isinstance(lookup_status, dict):
            lookup_status["result"] = state

    def _mark_unavailable(source: str = "request") -> None:
        _set_source(source, "unavailable")
        if isinstance(lookup_status, dict):
            lookup_status["unavailable"] = True

    if not cid:
        _mark_unavailable()
        return None
    if (
        isinstance(lookup_since_ms, bool)
        or not isinstance(lookup_since_ms, int)
        or lookup_since_ms <= 0
    ):
        lookup_since_ms = None

    source_requests: dict[str, tuple[str, object]] = {}
    observe_budget = exchange_id == 'mexc' and observes_mexc_close_recovery_budget()

    def _record_source_error(source: str) -> None:
        # Consume this request's reservation once. A retry registers a new one.
        request = source_requests.pop(source, None)
        if request is None:
            return
        endpoint, reservation = request
        if not isinstance(reservation, ApiCallReservation):
            return
        try:
            if observe_budget:
                observe_native_close_call('service.record_api_error', record_api_error, (endpoint, reservation))
            else:
                record_api_error(endpoint, reservation)
        except Exception:
            pass

    def _budgeted(endpoint: str, source: str, fn):
        try:
            options = dict(critical=True, return_reservation=True)
            if observe_budget:
                reservation = observe_native_close_call('service.try_consume_api_call', try_consume_api_call,
                                                        (endpoint,), options)
            else:
                reservation = try_consume_api_call(endpoint, **options)
        except Exception:
            _mark_unavailable(source)
            return None
        if not reservation:
            _mark_unavailable(source)
            if isinstance(lookup_status, dict):
                lookup_status["budget_denied"] = True
            return None
        source_requests[source] = (endpoint, reservation)
        try:
            return fn()
        except Exception:
            _record_source_error(source)
            raise

    def _recovery_rows(raw, source: str, *, page_limit: int | None = None):
        if not isinstance(raw, list):
            _record_source_error(source)
            _mark_unavailable(source)
            source_complete[source] = False
            return ()
        source_complete[source] = bool(
            page_limit is None or len(raw) < page_limit
        )
        rows = []
        for row in raw:
            if not isinstance(row, dict):
                _record_source_error(source)
                _mark_unavailable(source)
                continue
            rows.append(row)
        if source_status.get(source) != "unavailable":
            _set_source(source, "empty")
        return rows

    terminal_zero_fill = None
    observed_order_ids: set[str] = set()

    def _defer_terminal_zero_fill(order: dict) -> bool:
        return (
            isinstance(order, dict)
            and order.get("_bot_recovery_conflict") is not True
            and _normalize_order_status(order.get("status"))
            in ("canceled", "cancelled", "expired")
            and not _order_response_has_fill_evidence(order)
        )

    def _select_recovery_candidate(order: dict):
        nonlocal terminal_zero_fill, observed_order_ids
        current_ids = _explicit_order_ids(order)
        if (
            len(current_ids) > 1
            or (
                observed_order_ids
                and current_ids
                and observed_order_ids != current_ids
            )
        ):
            conflict = dict(order)
            conflict["_bot_recovery_conflict"] = True
            return conflict
        observed_order_ids.update(current_ids)
        if expected_side and _order_request_conflicts(
            order,
            symbol_full,
            expected_side,
            expected_position_side,
            exchange_id,
            expected_reduce_only=expected_reduce_only,
            expected_client_id=cid,
            expected_amount=expected_amount,
        ):
            conflict = dict(order)
            conflict["_bot_recovery_conflict"] = True
            return conflict
        if not _defer_terminal_zero_fill(order):
            return order
        terminal_zero_fill = order
        return None

    def _select_recovery_batch(rows):
        selected = None
        for order in rows:
            if not _order_client_id_matches(order, cid):
                continue
            candidate = _select_recovery_candidate(order)
            if candidate is None:
                continue
            if candidate.get("_bot_recovery_conflict") is True:
                return candidate
            if selected is None:
                selected = candidate
            elif not strict_order_snapshot_equal(selected, candidate):
                conflict = dict(candidate)
                conflict["_bot_recovery_conflict"] = True
                return conflict
        return selected

    # MEXC exposes an exact, venue-native lookup by externalOid. It is both
    # faster and safer than scanning a short recent-order window, so use it
    # before unified fallbacks.
    if _exchange_id(ex) == "mexc":
        native = getattr(
            ex, "contractPrivateGetOrderExternalSymbolExternalOid", None
        )
        market = (getattr(ex, "markets", None) or {}).get(symbol_full) or {}
        market_id = market.get("id")
        if callable(native) and market_id:
            exact_not_found = object()

            def _fetch_mexc_exact():
                try:
                    return invoke_native_close_leaf(
                        "exchange.contractPrivateGetOrderExternalSymbolExternalOid",
                        native, ({"symbol": market_id, "external_oid": cid},),
                    )
                except Exception as error:
                    if (
                        startup_entry_recovery
                        and expected_reduce_only is not True
                        and lookup_since_ms is not None
                    ):
                        response = _mexc_exchange_error_response(error)
                        code = response.get("code") if response is not None else None
                        if (
                            response is not None
                            and response.get("success") is False
                            and ((type(code) is int and code == 2040)
                                 or (type(code) is str and code == "2040"))
                            and set(response) <= {"success", "code", "message", "data"}
                            and response.get("data") in (None, [])
                        ):
                            return exact_not_found
                    raise

            try:
                # This venue lookup can fail transiently while the other
                # authenticated recovery endpoints succeed. Each retry gets
                # its own API reservation; an exhausted/denied budget remains
                # unavailable and can never count as negative evidence.
                for exact_attempt in range(3):
                    try:
                        raw = _budgeted(
                            "order_recovery_mexc_external_oid",
                            "mexc_exact",
                            _fetch_mexc_exact,
                        )
                        break
                    except Exception:
                        if exact_attempt == 2:
                            raise
                        time.sleep(2.0)
                # Some MEXC accounts receive a success envelope without a data
                # field. That is not negative evidence. Confirm through the
                # documented single-ID use of the read-only batch query.
                if (startup_entry_recovery and lookup_since_ms is not None
                        and expected_reduce_only is not True and type(raw) is dict
                        and raw.get("success") is True and str(raw.get("code")) == "0"
                        and "data" not in raw):
                    from ccxt import mexc

                    receiver = getattr(native, "__self__", None)
                    if type(receiver) is mexc:
                        batch = _budgeted(
                            "order_recovery_mexc_external_oid",
                            "mexc_exact",
                            lambda: receiver.contractPrivatePostOrderBatchQueryWithExternal(
                                [{"symbol": market_id, "externalOid": cid}],
                            ),
                        )
                        rows = batch.get("data") if type(batch) is dict else None
                        if (type(rows) is list and len(rows) <= 1
                                and batch.get("success") is True and str(batch.get("code")) == "0"
                                and all(type(row) is dict and row.get("symbol") == market_id
                                        and row.get("externalOid") == cid for row in rows)):
                            raw = {**batch, "data": rows[0] if rows else []}
                # CCXT can return contradictory success/code combinations.
                # Such a response proves neither a fill nor a missing order.
                code = raw.get("code") if isinstance(raw, dict) else None
                code_ok = (type(code) is int and code == 0) or (type(code) is str and code == "0")
                valid_envelope = (isinstance(raw, dict) and raw.get("success") is True
                                  and ("code" not in raw or code_ok) and "data" in raw)
                data = raw.get("data") if isinstance(raw, dict) else None
                if isinstance(data, dict):
                    expected_cid = _order_id_text(cid)
                    external_ids = {
                        value
                        for value in (
                            _order_id_text(data.get("externalOid")),
                            _order_id_text(data.get("external_oid")),
                        )
                        if value
                    }
                    raw_state = _order_id_text(data.get("state"))
                    status = {
                        "2": "open",
                        "3": "closed",
                        "4": "canceled",
                        "5": "rejected",
                    }.get(raw_state)
                    filled = _finite_order_telemetry_value(
                        data.get("dealVol")
                    )
                    amount = _finite_order_telemetry_value(data.get("vol"))
                    average = _finite_order_telemetry_value(
                        data.get("dealAvgPrice"), positive=True
                    )
                    order_ids = {
                        value
                        for value in (
                            _order_id_text(data.get("orderId")),
                            _order_id_text(data.get("id")),
                        )
                        if value
                    }
                    order_id = next(iter(order_ids), "")
                    raw_symbol = _order_id_text(data.get("symbol"))
                    expected_native_symbols = {
                        _order_id_text(market_id),
                        _order_id_text(symbol_full),
                    }
                    malformed = (
                        not valid_envelope
                        or status is None
                        or external_ids != {expected_cid}
                        or len(order_ids) != 1
                        or (
                            bool(raw_symbol)
                            and raw_symbol not in expected_native_symbols
                        )
                        or ("dealVol" in data and filled is None)
                        or (
                            "vol" in data
                            and _finite_order_telemetry_value(
                                data.get("vol"), positive=True
                            ) is None
                        )
                    )
                    if filled is not None and amount is not None:
                        tolerance = max(1e-12, amount * 1e-9)
                        if filled > amount + tolerance:
                            malformed = True
                        if status == "closed" and abs(filled - amount) > tolerance:
                            malformed = True
                    expected = _finite_order_telemetry_value(
                        expected_amount, positive=True
                    )
                    if expected is not None:
                        tolerance = max(1e-12, expected * 1e-9)
                        if (
                            (amount is not None and amount > expected + tolerance)
                            or (filled is not None and filled > expected + tolerance)
                        ):
                            malformed = True
                    native_order = {
                        "id": order_id,
                        "clientOrderId": cid,
                        "symbol": symbol_full,
                        "side": data.get("side"),
                        "status": status,
                        "filled": filled,
                        "amount": amount,
                        "average": average,
                        "info": data,
                        "_bot_recovery_conflict": malformed,
                    }
                    selected = _select_recovery_candidate(native_order)
                    if selected is not None:
                        state = (
                            "conflict"
                            if selected.get("_bot_recovery_conflict") is True
                            else "found"
                        )
                        _set_source("mexc_exact", state)
                        _set_result(state)
                        if (type(lookup_status) is dict and expected_side in ("buy", "sell")
                                and expected_reduce_only is False and state == "found"
                                and type(raw) is dict):
                            lookup_status["mexc_exact_entry_envelope"] = code_ok
                        return selected
                    _set_source("mexc_exact", "found")
                elif raw is exact_not_found or (valid_envelope and data in (None, [])):
                    _set_source("mexc_exact", "empty")
                    source_complete["mexc_exact"] = True
                elif source_status.get("mexc_exact") != "unavailable":
                    _mark_unavailable("mexc_exact")
            except Exception as e:
                _mark_unavailable("mexc_exact")
                if log_event:
                    try:
                        log_event(
                            "MEXC externalOid lookup failed for "
                            f"{symbol_full}: {type(e).__name__}",
                            "WARN",
                        )
                    except Exception:
                        pass
    is_anchored_mexc_lookup = (
        _exchange_id(ex) == "mexc" and lookup_since_ms is not None
    )
    history_limit = 100 if is_anchored_mexc_lookup else 20
    mexc_receiver = None
    history_by_id = {}
    if startup_entry_recovery and is_anchored_mexc_lookup and expected_reduce_only is not True:
        from ccxt import mexc
        from core import clock

        receiver = getattr(native, "__self__", None)
        if type(receiver) is mexc:
            mexc_receiver = receiver
            recovery_until = int(clock.now_ms())

    def _fetch_recovery_rows(endpoint, source, legacy, *, states=None):
        open_orders = source == "open_orders"
        if mexc_receiver is None:
            return _recovery_rows(
                _budgeted(endpoint, source, legacy), source,
                page_limit=None if open_orders else history_limit,
            )
        trades = source == "my_trades"
        if open_orders:
            native_page = mexc_receiver.contractPrivateGetOrderListOpenOrders
        elif trades:
            native_page = mexc_receiver.contractPrivateGetOrderListOrderDealsV3
        else:
            native_page = mexc_receiver.contractPrivateGetOrderListHistoryOrders

        def read(page, header, seen_ids):
            return _budgeted(endpoint, source, lambda: _mexc_entry_recovery_page(
                native_page, symbol_full, history_limit, page=page, previous_header=header,
                seen_ids=seen_ids, since_ms=None if open_orders else lookup_since_ms,
                until_ms=recovery_until, states=states, trades=trades,
            ))

        rows = []
        seen_ids = set()
        header = None
        for page in range(1, 4):
            result = read(page, header, seen_ids)
            if result is None:
                return ()
            batch, header, complete = result
            if page == 1:
                first_batch = batch
            rows.extend(batch)
            if complete:
                # Current open orders have no time anchor. Recheck page one
                # before trusting a multi-page traversal of this moving list.
                if open_orders and page > 1:
                    recheck = read(1, header, set())
                    _mark_unavailable(source)
                    if recheck is None or recheck[0] != first_batch:
                        return ()
                    # Page numbers cannot prove absence in a moving book.
                    # The validated rows can still identify an observed order.
                    return rows
                _set_source(source, "empty")
                source_complete[source] = True
                return rows
        _mark_unavailable(source)
        return () if trades else rows

    try:
        selected = _select_recovery_batch(_fetch_recovery_rows(
            "order_recovery_fetch_open_orders",
            "open_orders",
            lambda: invoke_native_close_leaf('exchange.fetch_open_orders', ex.fetch_open_orders, (symbol_full, )),
        ))
        if selected is not None:
            state = (
                "conflict"
                if selected.get("_bot_recovery_conflict") is True
                else "found"
            )
            _set_source("open_orders", state)
            _set_result(state)
            return selected
    except Exception as e:
        _mark_unavailable("open_orders")
        if log_event:
            try:
                log_event(f"clientOrderId lookup (open orders) failed for "
                          f"{symbol_full}: {type(e).__name__} - relying on "
                          f"server-side dedup", "WARN")
            except Exception:
                pass
    has = getattr(ex, "has", {}) or {}

    def _fetch_history(method, role):
        if is_anchored_mexc_lookup:
            return invoke_native_close_leaf(role, method, (symbol_full, ), {'since': lookup_since_ms, 'limit': history_limit})
        return invoke_native_close_leaf(role, method, (symbol_full, ), {'limit': history_limit})

    try:
        if has.get("fetchOrders"):
            rows = _fetch_recovery_rows(
                "order_recovery_fetch_orders",
                "orders",
                lambda: _fetch_history(ex.fetch_orders, 'exchange.fetch_orders'),
                states="1,2,3,4,5",
            )
            if mexc_receiver is not None and source_complete.get("orders") and source_status.get("orders") == "empty":
                history_by_id.update((int(order["id"]), order) for order in rows)
            selected = _select_recovery_batch(rows)
            if selected is not None:
                state = (
                    "conflict"
                    if selected.get("_bot_recovery_conflict") is True
                    else "found"
                )
                _set_source("orders", state)
                _set_result(state)
                return selected
    except Exception as e:
        _mark_unavailable("orders")
        if log_event:
            try:
                log_event(f"clientOrderId lookup (history) failed for "
                          f"{symbol_full}: {type(e).__name__}", "WARN")
            except Exception:
                pass
    # A just-filled MARKET order is no longer "open", and several supported
    # venues do not expose the unified fetchOrders. Such a fill surfaces in
    # closed orders / my-trades, so consult those before giving up; otherwise
    # the lost-response retry can fire a second entry in the fill/no-ack window.
    try:
        if has.get("fetchClosedOrders"):
            selected = _select_recovery_batch(_fetch_recovery_rows(
                "order_recovery_fetch_closed_orders",
                "closed_orders",
                lambda: _fetch_history(ex.fetch_closed_orders, 'exchange.fetch_closed_orders'),
                states="3",
            ))
            if selected is not None:
                state = (
                    "conflict"
                    if selected.get("_bot_recovery_conflict") is True
                    else "found"
                )
                _set_source("closed_orders", state)
                _set_result(state)
                return selected
    except Exception as e:
        _mark_unavailable("closed_orders")
        if log_event:
            try:
                log_event(f"clientOrderId lookup (closed orders) failed for "
                          f"{symbol_full}: {type(e).__name__}", "WARN")
            except Exception:
                pass
    try:
        if has.get("fetchCanceledOrders"):
            selected = _select_recovery_batch(_fetch_recovery_rows(
                "order_recovery_fetch_canceled_orders",
                "canceled_orders",
                lambda: _fetch_history(ex.fetch_canceled_orders, 'exchange.fetch_canceled_orders'),
                states="4",
            ))
            if selected is not None:
                state = (
                    "conflict"
                    if selected.get("_bot_recovery_conflict") is True
                    else "found"
                )
                _set_source("canceled_orders", state)
                _set_result(state)
                return selected
    except Exception as e:
        _mark_unavailable("canceled_orders")
        if log_event:
            try:
                log_event(f"clientOrderId lookup (canceled orders) failed for "
                          f"{symbol_full}: {type(e).__name__}", "WARN")
            except Exception:
                pass
    try:
        if has.get("fetchMyTrades"):
            trades = _fetch_recovery_rows(
                "order_recovery_fetch_my_trades",
                "my_trades",
                lambda: _fetch_history(ex.fetch_my_trades, 'exchange.fetch_my_trades'),
            )
            matching_trades = []
            for trade in trades:
                matches = _order_client_id_matches(trade, cid)
                if mexc_receiver is not None:
                    order = history_by_id.get(int(trade["order"]))
                    history_ids = _explicit_client_order_ids(order) if order is not None else set()
                    deal_ids = _explicit_client_order_ids(trade)
                    if len(deal_ids | history_ids) > 1:
                        _set_source("my_trades", "conflict")
                        _set_result("conflict")
                        return None
                    if not matches and (not history_ids or cid in history_ids):
                        _mark_unavailable("my_trades")
                if matches:
                    matching_trades.append(trade)
            if matching_trades:
                recovered = _order_from_recovery_trades(
                    matching_trades,
                    cid,
                    symbol_full,
                    expected_amount=expected_amount,
                    exchange_id=exchange_id or _exchange_id(ex),
                )
                selected = _select_recovery_candidate(recovered)
                if selected is not None:
                    state = (
                        "conflict"
                        if selected.get("_bot_recovery_conflict") is True
                        else "found"
                    )
                    _set_source("my_trades", state)
                    _set_result(state)
                    return selected
    except Exception as e:
        _mark_unavailable("my_trades")
        if log_event:
            try:
                log_event(f"clientOrderId lookup (my trades) failed for "
                          f"{symbol_full}: {type(e).__name__}", "WARN")
            except Exception:
                pass
    if terminal_zero_fill is not None and (
        mexc_receiver is None
        or (
            source_status.get("my_trades") == "empty"
            and source_status.get("mexc_exact") in {"empty", "found"}
            and all(
                state == "empty" and source_complete.get(source)
                for source, state in source_status.items() if source != "mexc_exact"
            )
            and (not isinstance(lookup_status, dict) or lookup_status.get("budget_denied") is not True)
        )
    ):
        _set_result("found")
        return terminal_zero_fill
    result = "unavailable" if any(
        state == "unavailable" for state in source_status.values()
    ) else "empty"
    if isinstance(lookup_status, dict):
        # Automatic absence recovery is intentionally MEXC-only.  A complete
        # negative quorum requires the venue-native exact lookup, the live
        # order book, at least one supported order-history endpoint, and the
        # trade ledger.  Every source that was attempted must be conclusively
        # empty; unsupported, denied, malformed, conflicting, or positive
        # evidence can therefore never be mistaken for absence.
        lookup_status["complete_negative"] = bool(
            _exchange_id(ex) == "mexc"
            and terminal_zero_fill is None
            and source_status.get("mexc_exact") == "empty"
            and source_status.get("open_orders") == "empty"
            and source_status.get("my_trades") == "empty"
            and (
                source_status.get("orders") == "empty"
                or source_status.get("closed_orders") == "empty"
            )
            and bool(source_status)
            and all(state == "empty" for state in source_status.values())
            and lookup_since_ms is not None
            and all(source_complete.get(source) is True for source in source_status)
            and lookup_status.get("budget_denied") is not True
        )
    _set_result(result)
    return None


def _mexc_entry_recovery_page(native, symbol, limit, *, page, previous_header, seen_ids,
                              since_ms, until_ms, states, trades):
    """Verify the MEXC page before converting its rows to unified orders or trades."""
    def unsigned(value):
        text = _order_id_text(value)
        if not (0 < len(text) <= 19 and text.isascii() and text.isdecimal()):
            raise ValueError("MEXC entry history integer unavailable")
        return int(text)

    receiver = native.__self__
    market = receiver.market(symbol)
    market_id = market["id"]
    params = {"symbol": market_id, "page_num": page, "page_size": limit}
    if since_ms is not None:
        if not 0 < until_ms - since_ms < 90 * 86_400_000:
            raise ValueError("MEXC entry history interval unavailable")
        params.update(start_time=since_ms, end_time=until_ms)
    if states is not None:
        params["states"] = states
    response = native(params)
    code = response.get("code") if type(response) is dict else None
    if (
        type(response) is not dict
        or response.get("success") is not True
        or not ((type(code) is int and code == 0) or (type(code) is str and code == "0"))
    ):
        raise ValueError("MEXC entry history response unavailable")
    data = response.get("data")
    if type(data) is dict:
        rows = data.get("resultList")
        current, size, total, pages = (
            unsigned(data.get(key)) for key in ("currentPage", "pageSize", "totalCount", "totalPage")
        )
        pages = max(1, pages) if total == 0 else pages
        header = size, total, pages
        if (
            current != page or size != limit or page > pages
            or pages != max(1, (total + limit - 1) // limit)
            or type(rows) is not list or len(rows) != min(limit, total - (page - 1) * limit)
        ):
            raise ValueError("MEXC entry history pagination conflicts")
        complete = page == pages
    else:
        rows = data
        header = ()
        complete = type(rows) is list and len(rows) < limit
    if previous_header is not None and header != previous_header:
        raise ValueError("MEXC entry recovery pagination changed")
    if type(rows) is not list or len(rows) > limit:
        raise ValueError("MEXC entry history page unavailable")
    parsed = []
    allowed_states = set((states or "1,2").split(","))
    for row in rows:
        if type(row) is not dict or row.get("symbol") != market_id:
            raise ValueError("MEXC entry recovery row symbol unavailable")
        row_id = unsigned(row.get("id") if trades else row.get("orderId"))
        if not row_id or row_id in seen_ids:
            raise ValueError("MEXC entry recovery row identity conflicts")
        seen_ids.add(row_id)
        order_id = unsigned(row.get("orderId"))
        if not order_id:
            raise ValueError("MEXC entry recovery order ID unavailable")
        timestamp = unsigned(row.get("timestamp" if trades else "createTime"))
        if since_ms is not None and not since_ms <= timestamp <= until_ms:
            raise ValueError("MEXC entry recovery row outside interval")
        if trades:
            parsed.append(receiver.parse_trade(row, market))
        else:
            if _order_id_text(row.get("state")) not in allowed_states:
                raise ValueError("MEXC entry order state conflicts")
            cid = row.get("externalOid")
            if "externalOid" not in row or (cid not in (None, "") and not _order_id_text(cid)):
                raise ValueError("MEXC entry order external ID unavailable")
            parsed.append(receiver.parse_order(row, market))
    return parsed, header, complete


def _mexc_market_close_receiver(ex):
    """Select the SDK receiver used by the ordinary create path, including clones."""
    import ccxt
    from bot_utils.thread_exchange import ThreadLocalExchange

    base = ex.base if type(ex) is ThreadLocalExchange else ex
    if type(base) is not ccxt.mexc:
        return None
    receiver = ex.create_order.__self__
    from config.native_tls_policy import _PinnedSession

    if (ccxt.__version__ != "4.5.64" or type(receiver) is not ccxt.mexc
            or type(receiver.session) is not _PinnedSession):
        raise FuturesOrderNotSubmitted("MEXC close requires the pinned native SDK transport")
    return receiver


def _prepare_native_mexc_close(receiver, symbol, side, amount, params, deadline):
    import ccxt
    from config.exchange_config import _mexc_admin_acknowledged
    from config.native_tls_policy import bound_public_read_transport

    leg = _requested_position_side(params)
    if leg != ("long" if side == "sell" else "short"):
        raise FuturesOrderNotSubmitted("MEXC close side and position leg disagree")
    market = receiver.markets.get(symbol)
    margin = params.get("marginMode")
    cid = params.get("clientOrderId")
    leverage = params.get("leverage")
    if (not market or market.get("swap") is not True or market.get("linear") is not True
            or not _normalize_order_symbol(market.get("id")) or margin not in ("isolated", "cross")
            or not _order_id_text(cid) or params.get("externalOid", cid) != cid
            or (margin == "isolated" and (type(leverage) is not int or leverage <= 0))):
        raise FuturesOrderNotSubmitted("MEXC close request is missing required market or margin data")
    quantity = float(receiver.amount_to_precision(symbol, amount))
    if not 0 < quantity <= amount:
        raise FuturesOrderNotSubmitted("MEXC close amount is unavailable at market precision")
    endpoint = "mexc_contract_close_position_mode"
    reservation = None
    try:
        reservation = observe_native_close_call(
            'service.try_consume_api_call', try_consume_api_call, (endpoint,),
            dict(critical=True, return_reservation=True, deadline_monotonic=deadline),
        )
        if not reservation:
            raise FuturesOrderNotSubmitted("MEXC close position mode budget unavailable")
        fetch = ccxt.mexc.fetch2.__get__(receiver, type(receiver))
        with bound_public_read_transport(receiver, deadline):
            reply = invoke_native_close_leaf(
                'exchange.mexc_close_position_mode', fetch,
                ("position/position_mode", ["contract", "private"], "GET", {"maxRetriesOnFailure": 0}),
            )
        mode = reply.get("data") if _mexc_admin_acknowledged(reply) else None
        if type(mode) is str and mode in ("1", "2"):
            mode = int(mode)
        if type(mode) is not int or mode not in (1, 2):
            raise FuturesOrderNotSubmitted("MEXC did not confirm the close position mode")
    except Exception as error:
        if isinstance(reservation, ApiCallReservation):
            try:
                observe_native_close_call('service.record_api_error', record_api_error, (endpoint, reservation))
            except Exception:
                pass
        if time.monotonic() >= deadline:
            raise FuturesOrderDeadlineExpired("MEXC close expired while confirming position mode") from error
        if isinstance(error, FuturesOrderNotSubmitted):
            raise
        raise FuturesOrderNotSubmitted("MEXC close could not confirm position mode") from error
    request = dict(
        symbol=market['id'], price=0, vol=quantity, type=5,
        side=4 if side == "sell" else 2, openType=1 if margin == "isolated" else 2,
        externalOid=cid, positionMode=mode, maxRetriesOnFailure=0,
    )
    if mode == 2:
        request['reduceOnly'] = True
    if type(leverage) is int and leverage > 0:
        request['leverage'] = leverage
    return fetch, request


def create_order_with_retry(ex,
                              symbol_full: str,
                              side: str,
                              amount: float,
                              params: dict,
                              shutdown_event: threading.Event,
                              max_attempts: int = 3,
                              action_label: str = "order",
                              log_event=None,
                              log_struct=None,
                              abort_on_shutdown: bool = True, *,
                              submission_deadline: float | None = None,
                              entry_deadline_monotonic: float | None = None,
                              return_terminal_zero_fill: bool = False,
                              admit_reduce_submission=None,
                              admit_entry_submission=None) -> dict | None:
    """Place a market order without blindly re-firing ambiguous entries.

    Reduce-only orders may retry with bounded exponential backoff because they
    cannot increase or reverse the venue position. A non-reduce-only create
    exception is reconciled once by client id and otherwise surfaced as
    ``FuturesOrderOutcomeUnknown``.

    An optional reduce-only admission check runs before each SDK submission.
    A first veto returns None; a veto after a prior attempt leaves its CID unresolved.
    Standalone entries may also check admission before the SDK call. A veto
    or unavailable check raises FuturesOrderNotSubmitted.
    """
    last_err = None
    t_start = time.monotonic()
    order_symbol = _normalize_order_symbol(symbol_full)
    if not order_symbol:
        raise ValueError(
            f"invalid order symbol for {action_label}: {symbol_full!r}")
    order_side = _normalize_order_side(side)
    if not order_side:
        raise ValueError(f"invalid order side for {action_label}: {side!r}")
    order_amount = _finite_nonnegative_order_value(amount)
    if order_amount <= 0:
        raise ValueError(f"invalid order amount for {action_label}: {amount!r}")
    attempts_limit = _normalize_max_attempts(max_attempts)
    if attempts_limit <= 0:
        raise ValueError(
            f"invalid max_attempts for {action_label}: {max_attempts!r}")
    order_params = _normalize_order_params(params)
    if order_params is None:
        raise ValueError(f"invalid order params for {action_label}: {params!r}")
    supplied_client_id = order_params.get("clientOrderId")
    order_position_side = _requested_position_side(order_params)
    exchange_id = _exchange_id(ex)
    # Idempotency for EVERY caller: ensure a clientOrderId so the lost-response
    # recovery below also protects the close/emergency paths (which pass
    # reduce_only_params and supply no cid). Without one, a transient timeout
    # that hid a fill makes the retry double the action (over-close / phantom
    # size). Copy the dict so the caller's is untouched; stable across THIS
    # call's internal retries.
    if not order_params.get("clientOrderId"):
        import uuid as _uuid
        order_params["clientOrderId"] = "obx-" + invoke_native_close_leaf('source.uuid4', _uuid.uuid4, ()).hex[:20]
    reduce_only = False
    raw_reduce = order_params.get("reduceOnly")
    reduce_only = (
        raw_reduce is True
        or str(raw_reduce).strip().lower() in ("1", "true", "yes")
    )
    if (type(return_terminal_zero_fill) is not bool
            or (return_terminal_zero_fill and (not reduce_only or attempts_limit != 1
                                               or not supplied_client_id))):
        raise ValueError("terminal zero-fill response requires one reduce-only attempt with clientOrderId")
    if admit_reduce_submission is not None and (
        not callable(admit_reduce_submission) or not reduce_only
        or not supplied_client_id or submission_deadline is not None
    ):
        raise ValueError("submission admission requires reduce-only with clientOrderId and no deadline mode")
    if admit_entry_submission is not None and (
        not callable(admit_entry_submission) or reduce_only or not supplied_client_id
    ):
        raise ValueError("entry submission admission requires a non-reduce order with clientOrderId")
    admit_submission = admit_reduce_submission if reduce_only else admit_entry_submission
    budget_options = {}
    if submission_deadline is not None:
        if (type(submission_deadline) is not float or not math.isfinite(submission_deadline)
                or not reduce_only or attempts_limit != 1):
            raise ValueError("submission deadline requires one reduce-only attempt")
        budget_options["deadline_monotonic"] = submission_deadline
    entry_veto = None
    if entry_deadline_monotonic is not None:
        if (type(entry_deadline_monotonic) not in (float, int)
                or not math.isfinite(entry_deadline_monotonic)
                or reduce_only or submission_deadline is not None):
            raise ValueError("entry deadline requires a non-reduce-only order")
        budget_options["deadline_monotonic"] = entry_deadline_monotonic
        entry_veto = FuturesOrderNotSubmitted("entry scan deadline expired before order dispatch")
    endpoint = f"create_order:{action_label or 'order'}"
    mexc_receiver = (_mexc_market_close_receiver(ex)
                     if reduce_only and _is_mexc_swap_symbol(ex, order_symbol)
                     and uses_recorded_mexc_close_wire() else None)
    submission_attempted = False
    for attempt in range(1, attempts_limit + 1):
        if entry_veto is not None and time.monotonic() >= entry_deadline_monotonic:
            raise entry_veto
        if submission_deadline is not None:
            before_budget = observe_native_close_call('clock.protective_before_budget', time.monotonic, ())
            if before_budget >= submission_deadline:
                raise FuturesOrderDeadlineExpired("protective close expired before API reservation")
        try:
            options = dict(critical=reduce_only, return_reservation=True, **budget_options)
            if submission_deadline is None and mexc_receiver is None:
                reservation = try_consume_api_call(endpoint, **options)
            else:
                reservation = observe_native_close_call(
                    'service.try_consume_api_call', try_consume_api_call, (endpoint,), options,
                )
        except Exception as exc:
            if submission_deadline is not None and observe_native_close_call(
                    'clock.protective_budget_failed', time.monotonic, (),
            ) >= submission_deadline:
                raise FuturesOrderDeadlineExpired("protective close expired at API reservation") from exc
            error = f"API budget gate unavailable before {action_label}"
            if not submission_attempted:
                raise FuturesOrderNotSubmitted(error) from exc
            raise RuntimeError(error) from exc
        if not reservation:
            if submission_deadline is not None and observe_native_close_call(
                    'clock.protective_budget_denied', time.monotonic, (),
            ) >= submission_deadline:
                raise FuturesOrderDeadlineExpired("protective close expired at API reservation")
            error = f"API budget exhausted before {action_label}"
            if not submission_attempted:
                raise FuturesOrderNotSubmitted(error)
            raise RuntimeError(error)

        def _record_create_error() -> None:
            if isinstance(reservation, ApiCallReservation):
                try:
                    if submission_deadline is None and mexc_receiver is None:
                        record_api_error(endpoint, reservation)
                    else:
                        observe_native_close_call('service.record_api_error', record_api_error, (endpoint, reservation))
                except Exception:
                    pass

        # Attribute resolution precedes the final clock check on the bounded path.
        create = None
        if submission_deadline is not None:
            try:
                create = ex.create_order
            except Exception as error:
                failed_at = observe_native_close_call('clock.protective_resolve_failed', time.monotonic, ())
                if failed_at >= submission_deadline:
                    _record_create_error()
                    raise FuturesOrderDeadlineExpired("protective close expired resolving SDK method") from error
                raise
            resolved_at = observe_native_close_call('clock.protective_method_resolved', time.monotonic, ())
            if resolved_at >= submission_deadline:
                _record_create_error()
                raise FuturesOrderDeadlineExpired("protective close expired before SDK submission")
        if entry_veto is not None:
            if time.monotonic() >= entry_deadline_monotonic:
                raise entry_veto
            try:
                create = ex.create_order
            except Exception as error:
                raise FuturesOrderNotSubmitted("entry SDK method unavailable") from error

        def approve_entry():
            nonlocal submission_attempted
            if time.monotonic() >= entry_deadline_monotonic:
                raise entry_veto
            submission_attempted = True

        def approve_native():
            nonlocal submission_attempted
            replay_sample = replay_protective_create_clock()
            observed = time.monotonic() if replay_sample is None else replay_sample
            if observed >= submission_deadline:
                expiry = FuturesOrderDeadlineExpired("protective close expired at SDK dispatch")
                expiry._protective_dispatch_sample = (observed, submission_deadline)
                raise expiry
            submission_attempted = True
            return observed, submission_deadline

        admission_rejected = False
        admission_error = None

        def approve_native_submission():
            nonlocal submission_attempted, admission_rejected, admission_error
            if entry_veto is not None and time.monotonic() >= entry_deadline_monotonic:
                raise entry_veto
            try:
                admitted = (
                    order_params.get("clientOrderId") == supplied_client_id
                    and admit_submission() is True
                )
            except Exception as error:
                admission_error = error
                admitted = False
            if entry_veto is not None and time.monotonic() >= entry_deadline_monotonic:
                raise entry_veto
            admission_rejected = not admitted
            if admitted:
                submission_attempted = True
            return admitted

        try:
            try:
                order_args = (order_symbol, "market", order_side, order_amount)
                if admit_entry_submission is not None and _active_native_close_capture() is not None:
                    raise FuturesEntryDispatchNotAdmitted("entry dispatch requires a standalone SDK call")
                if mexc_receiver is not None:
                    from config.exchange_config import _mexc_admin_acknowledged
                    from config.native_tls_policy import bound_entry_order_transport, bound_public_read_transport

                    deadline = submission_deadline
                    if deadline is None:
                        deadline = time.monotonic() + mexc_receiver.timeout / 1000
                    fetch, request = _prepare_native_mexc_close(
                        mexc_receiver, order_symbol, order_side, order_amount, order_params, deadline,
                    )
                    # This owner guard checks the logical order, independently
                    # of how the final exchange request is encoded.
                    from trading.cross_rebalance_journal import before_mutation

                    try:
                        before_mutation('exchange.create_order', order_args, {'params': order_params})
                    except Exception as error:
                        raise FuturesOrderNotSubmitted("MEXC close ownership admission failed") from error
                    if time.monotonic() >= deadline:
                        raise FuturesOrderDeadlineExpired("MEXC close expired before order dispatch")
                    if submission_deadline is not None:
                        approve_native()
                    if admit_reduce_submission is not None and not approve_native_submission():
                        order = NATIVE_CALL_NOT_DISPATCHED
                    else:
                        prewrite = FuturesOrderNotSubmitted("MEXC close expired before TLS dispatch")
                        unknown = FuturesOrderOutcomeUnknown(request['externalOid'])
                        try:
                            with (bound_entry_order_transport(fetch, deadline, prewrite, unknown),
                                  bound_public_read_transport(mexc_receiver, deadline, method='POST')):
                                reply = invoke_native_close_leaf(
                                    'exchange.mexc_close_market_order', fetch,
                                    ("order/create", ["contract", "private"], "POST", request),
                                )
                        except FuturesOrderNotSubmitted:
                            raise
                        except Exception:
                            # A native POST has at most one dispatch. Unclear
                            # acknowledgements enter the common CID lookup below.
                            reply = None
                        data = reply.get('data') if _mexc_admin_acknowledged(reply) else None
                        oid = _order_id_text(data.get('orderId')) if type(data) is dict else ''
                        stamp = _order_id_text(data.get('ts')) if type(data) is dict else ''
                        order = None
                        if oid.isascii() and oid.isdigit() and stamp.isascii() and stamp.isdigit() and int(stamp) > 0:
                            order = dict(id=oid, info={'positionMode': request['positionMode']})
                elif entry_veto is not None:
                    from config.native_tls_policy import bound_entry_order_transport

                    unknown = FuturesOrderOutcomeUnknown(order_params.get("clientOrderId"))
                    with bound_entry_order_transport(create, entry_deadline_monotonic, entry_veto, unknown):
                        hook = ({"admit_native": approve_native_submission} if admit_entry_submission is not None
                                else {"before_native": approve_entry})
                        order = invoke_native_close_leaf('exchange.create_order', create, order_args,
                                                         {'params': order_params}, **hook)
                elif admit_submission is not None:
                    order = invoke_native_close_leaf(
                        'exchange.create_order', ex.create_order, order_args, {'params': order_params},
                        admit_native=approve_native_submission,
                    )
                elif submission_deadline is None:
                    submission_attempted = True
                    order = invoke_native_close_leaf('exchange.create_order', ex.create_order, order_args,
                                                     {'params': order_params})
                else:
                    order = invoke_native_close_leaf('exchange.create_order', create, order_args,
                                                     {'params': order_params}, before_native=approve_native)
            except FuturesOrderDeadlineExpired as expiry:
                if submission_attempted:
                    _record_create_error()
                    raise RuntimeError("deadline exception after SDK dispatch") from expiry
                _record_create_error()
                raise
            except Exception as create_error:
                if admission_rejected:
                    admission_error = create_error
                    order = NATIVE_CALL_NOT_DISPATCHED
                else:
                    if create_error is entry_veto:
                        raise
                    if (admit_submission is not None and not submission_attempted
                            and isinstance(create_error, FuturesOrderNotSubmitted)):
                        raise
                    _record_create_error()
                    if not reduce_only:
                        restriction = _mexc_opening_restriction(exchange_id, create_error)
                        if restriction is not None:
                            raise restriction from create_error
                    raise
            if admit_submission is not None and order is NATIVE_CALL_NOT_DISPATCHED:
                if submission_attempted:
                    raise FuturesOrderOutcomeUnknown(supplied_client_id) from last_err
                if admit_entry_submission is not None:
                    if admission_error is not None:
                        raise FuturesEntryDispatchNotAdmitted("entry dispatch admission unavailable") from admission_error
                    raise FuturesEntryDispatchNotAdmitted("entry dispatch vetoed")
                if admission_error is not None:
                    raise FuturesOrderNotSubmitted("reduce-only dispatch admission unavailable") from admission_error
                return None
            cid = supplied_client_id if admit_reduce_submission is not None else order_params.get("clientOrderId")
            client_id_conflict = _order_client_id_conflicts(order, cid)
            request_conflict = _order_request_conflicts(
                order,
                order_symbol,
                order_side,
                order_position_side,
                exchange_id,
                expected_reduce_only=reduce_only,
                expected_client_id=cid,
                expected_amount=order_amount,
            )
            if (
                not _order_response_has_evidence(order)
                or client_id_conflict
                or request_conflict
            ):
                _record_create_error()
                lookup_status = {}
                existing = _find_order_by_client_id(
                    ex,
                    order_symbol,
                    cid,
                    log_event=log_event,
                    lookup_status=lookup_status,
                    expected_amount=order_amount,
                    expected_side=order_side,
                    expected_position_side=order_position_side,
                    exchange_id=exchange_id,
                    expected_reduce_only=reduce_only,
                ) if cid else None
                recovered_request_conflict = _order_request_conflicts(
                    existing,
                    order_symbol,
                    order_side,
                    order_position_side,
                    exchange_id,
                    expected_reduce_only=reduce_only,
                    expected_client_id=cid,
                    expected_amount=order_amount,
                )
                if mexc_receiver is not None:
                    recovered_request_conflict |= _mexc_close_mode_conflicts(existing, str(request['positionMode']))
                if (
                    existing is not None
                    and _order_landed(existing)
                    and not recovered_request_conflict
                ):
                    if log_event:
                        try:
                            log_event(
                                f"{action_label}: recovered already-landed order "
                                "after malformed exchange response  NOT retrying",
                                "WARN")
                        except Exception:
                            pass
                    if exchange_id == "mexc" and not reduce_only:
                        return {**existing, "_bot_mexc_exact_entry_envelope":
                                lookup_status.get("mexc_exact_entry_envelope") is True}
                    return existing
                if request_conflict or recovered_request_conflict:
                    raise FuturesOrderOutcomeUnknown(cid)
                if not reduce_only or mexc_receiver is not None:
                    raise FuturesOrderOutcomeUnknown(cid)
                detail = (
                    "conflicting clientOrderId evidence"
                    if client_id_conflict
                    else (
                        "conflicting symbol/side evidence"
                        if request_conflict
                        else "missing order id/status/fill evidence"
                    )
                )
                raise _InvalidOrderResponse(
                    f"{action_label}: invalid exchange order response "
                    f"{type(order).__name__}; {detail}; not retrying to "
                    "avoid duplicate market order"
                )
            order_state = classify_order_state(order)
            if (
                order_state in (
                    ORDER_STATE_FAILED,
                    ORDER_STATE_CANCELED,
                    ORDER_STATE_EXPIRED,
                )
                and not _order_response_has_fill_evidence(order)
            ):
                _record_create_error()
                # Only the fresh, request-checked SDK response can close the
                # caller's intent without later fill recovery.
                if (return_terminal_zero_fill and len(_explicit_order_ids(order)) == 1
                        and _order_confirmed_terminal_zero_fill(order)):
                    return order
                raise _InvalidOrderResponse(
                    f"{action_label}: exchange returned terminal order state "
                    f"{order_state}; not treating it as placed"
                )
            if isinstance(order, dict):
                order["_bot_state"] = order_state
                order["_bot_attempts"] = attempt
                order["_bot_placed_at"] = invoke_native_close_leaf('service.utc_time_str', _utc_now_str, ())
            if log_struct:
                try:
                    latency_ms = int((time.monotonic() - t_start) * 1000)
                    log_struct(
                        "order_placed",
                        symbol=order_symbol, side=order_side,
                        amount=order_amount,
                        attempts=attempt, latency_ms=latency_ms,
                        state=order_state,
                        order_id=(
                            _first_order_id_text(
                                order.get("id"),
                                order.get("orderId"),
                                order.get("order_id"),
                                order.get("orderID"),
                            ) or None
                        ) if isinstance(order, dict) else None,
                        filled=_finite_order_telemetry_value(
                            order.get("filled")
                        ) if isinstance(order, dict) else None,
                        avg_price=_finite_order_telemetry_value(
                            order.get("average"), positive=True
                        ) if isinstance(order, dict) else None,
                        action=action_label,
                    )
                except Exception:
                    pass
            return order
        except FuturesOrderDeadlineExpired:
            raise
        except Exception as e:
            last_err = e
            err_str = str(e).lower()
            if isinstance(e, (FuturesOrderNotSubmitted,
                              FuturesOrderOutcomeUnknown,
                              _InvalidOrderResponse)):
                if log_struct:
                    try:
                        latency_ms = int((time.monotonic() - t_start) * 1000)
                        log_struct(
                            "order_failed",
                            symbol=order_symbol, side=order_side,
                            amount=order_amount,
                            attempts=attempt, latency_ms=latency_ms,
                            error_type=type(e).__name__,
                            error_msg=str(e)[:200],
                            permanent=True, action=action_label,
                        )
                    except Exception:
                        pass
                raise
            is_permanent = _is_permanent_error(err_str)
            if is_permanent:
                if log_struct:
                    try:
                        latency_ms = int((time.monotonic() - t_start) * 1000)
                        log_struct(
                            "order_failed",
                            symbol=order_symbol, side=order_side,
                            amount=order_amount,
                            attempts=attempt, latency_ms=latency_ms,
                            error_type=type(e).__name__,
                            error_msg=str(e)[:200],
                            permanent=True, action=action_label,
                        )
                    except Exception:
                        pass
                raise
            # Reconcile whether the order actually LANDED under our
            # clientOrderId. A clean empty open-order result is not proof of
            # absence: an instant MARKET fill is already closed. Therefore an
            # unresolved entry is never re-fired; only reduce-only work may use
            # the bounded retry loop below.
            cid = supplied_client_id if admit_reduce_submission is not None else order_params.get("clientOrderId")
            if cid:
                lookup_status = {}
                existing = _find_order_by_client_id(
                    ex,
                    order_symbol,
                    cid,
                    log_event=log_event,
                    lookup_status=lookup_status,
                    expected_amount=order_amount,
                    expected_side=order_side,
                    expected_position_side=order_position_side,
                    exchange_id=exchange_id,
                    expected_reduce_only=reduce_only,
                )
                recovered_request_conflict = _order_request_conflicts(
                    existing,
                    order_symbol,
                    order_side,
                    order_position_side,
                    exchange_id,
                    expected_reduce_only=reduce_only,
                    expected_client_id=cid,
                    expected_amount=order_amount,
                )
                if (
                    existing is not None
                    and _order_landed(existing)
                    and not recovered_request_conflict
                ):
                    if log_event:
                        try:
                            log_event(
                                f"{action_label}: recovered already-landed order "
  f"via clientOrderId after {type(e).__name__}  "
                                f"NOT retrying (prevents duplicate position)",
                                "WARN")
                        except Exception:
                            pass
                    if exchange_id == "mexc" and not reduce_only:
                        return {**existing, "_bot_mexc_exact_entry_envelope":
                                lookup_status.get("mexc_exact_entry_envelope") is True}
                    return existing
                if recovered_request_conflict:
                    raise FuturesOrderOutcomeUnknown(cid) from e
                if not reduce_only:
                    raise FuturesOrderOutcomeUnknown(cid) from e
            if attempt < attempts_limit:
                _record_retry_failure()
                multiplier = _retry_backoff_multiplier()
                wait = 0.5 * (2 ** (attempt - 1)) * multiplier
                if _is_rate_limit_error(err_str):
                    wait = max(wait, 1.5 * (2 ** (attempt - 1)))
                if log_event:
                    try:
                        log_event(
                            f"{action_label} attempt {attempt}/{attempts_limit} "
  f"failed: {e}  retry in {wait:.1f}s "
  f"(backoff {multiplier:.0f})",
                            "WARN"
                        )
                    except Exception:
                        pass
                if abort_on_shutdown and shutdown_event is not None:
                    if shutdown_event.wait(timeout=wait):
                        raise last_err
                else:
                    time.sleep(wait)
    if log_struct:
        try:
            latency_ms = int((time.monotonic() - t_start) * 1000)
            log_struct(
                "order_failed",
                symbol=order_symbol, side=order_side, amount=order_amount,
                attempts=attempts_limit, latency_ms=latency_ms,
                error_type=type(last_err).__name__ if last_err else "Unknown",
                error_msg=str(last_err)[:200] if last_err else "",
                permanent=False, action=action_label,
            )
        except Exception:
            pass
    raise last_err


#  Fee extraction (futures variant  fees in USDT, not base) 

_FUTURES_DISCOUNT_TOKENS = ("MX", "BNB", "BGB", "OKB", "HT", "KCS", "GT")


def _finite_fee_cost(value) -> Optional[float]:
    if value is None or type(value) not in (int, float, str):
        return None
    exact_text_value = None
    if type(value) is str:
        if (
            len(value) > _MAX_NUMERIC_TEXT_CHARS
            or not value.isascii()
            or not value.isprintable()
            or _ASCII_NUMBER_TEXT_RE.fullmatch(value) is None
        ):
            return None
        try:
            exact_text_value = Decimal(value)
        except (ArithmeticError, ValueError):
            return None
        if not exact_text_value.is_finite():
            return None
    try:
        cost = float(value)
    except Exception:
        return None
    if not math.isfinite(cost):
        return None
    if exact_text_value is not None and cost == 0.0 and not exact_text_value.is_zero():
        return None
    return cost


def _positive_float(value) -> float:
    if type(value) not in (int, float, str):
        return 0.0
    if type(value) is str:
        if (
            len(value) > _MAX_NUMERIC_TEXT_CHARS
            or not value.isascii()
            or not value.isprintable()
            or _ASCII_NUMBER_TEXT_RE.fullmatch(value) is None
        ):
            return 0.0
    try:
        parsed = float(value)
    except Exception:
        return 0.0
    return parsed if math.isfinite(parsed) and parsed > 0 else 0.0


def _first_positive_float(*values) -> float:
    for value in values:
        parsed = _positive_float(value)
        if parsed > 0:
            return parsed
    return 0.0


def _position_contracts_abs(pos: dict) -> Optional[float]:
    """Parse exchange position size; malformed payload means untrusted state."""
    if type(pos) is not dict:
        return None
    observed: list[float] = []
    for key in ("contracts", "size"):
        raw = dict.get(pos, key)
        exact_text_value = None
        if raw is None:
            continue
        if type(raw) not in (int, float, str):
            return None
        if type(raw) is str:
            if not raw:
                continue
            if (
                len(raw) > _MAX_NUMERIC_TEXT_CHARS
                or not raw.isascii()
                or not raw.isprintable()
            ):
                return None
            stripped = raw.strip()
            if _ASCII_NUMBER_TEXT_RE.fullmatch(stripped) is None:
                return None
            try:
                exact_text_value = Decimal(stripped)
            except (ArithmeticError, ValueError):
                return None
            if not exact_text_value.is_finite():
                return None
            if raw != stripped and not exact_text_value.is_zero():
                return None
            raw = stripped
        try:
            parsed = float(raw)
        except Exception:
            return None
        if not math.isfinite(parsed):
            return None
        if (
            exact_text_value is not None
            and parsed == 0.0
            and not exact_text_value.is_zero()
        ):
            return None
        observed.append(parsed)
    if not observed:
        return None
    nonzero = [abs(value) for value in observed if value != 0.0]
    if not nonzero:
        return 0.0
    contracts = nonzero[0]
    for alias_value in nonzero[1:]:
        tolerance = max(1e-12, max(contracts, alias_value) * 1e-9)
        if abs(alias_value - contracts) > tolerance:
            return None
    return contracts


def _upper_currency_text(value) -> str:
    return value.strip().upper() if type(value) is str else ""


def _order_with_fee_context(order, ex=None, symbol_full: str = "",
                            contract_size: Optional[float] = None) -> dict:
    payload = dict(order) if type(order) in (dict, _TradeRecoveryOrder) else {}
    if not payload:
        return payload
    if contract_size is not None:
        payload["_fee_contract_size"] = contract_size
    if symbol_full:
        payload["_fee_symbol_full"] = symbol_full
    if ex is not None:
        payload["_bot_ex"] = ex
    return payload


def _convert_fee_to_usdt_futures_known(
    fee_dict,
    order_dict,
    *,
    allow_discount_estimate: bool = True,
) -> tuple[float, bool]:
    if type(fee_dict) is not dict or dict.get(fee_dict, "cost") is None:
        return 0.0, False
    cost = _finite_fee_cost(dict.get(fee_dict, "cost"))
    if cost is None:
        return 0.0, False

    raw_currency = dict.get(fee_dict, "currency")
    if raw_currency is not None and type(raw_currency) is not str:
        return 0.0, False
    currency = _upper_currency_text(raw_currency)
    if not currency:
        return 0.0, False
    if cost == 0:
        return 0.0, True
    if currency in ("USDT", "USD", "BUSD", "USDC", "FDUSD"):
        return cost, True
    if currency in _FUTURES_DISCOUNT_TOKENS:
        converted = _discount_token_fee_to_usdt(
            currency,
            cost,
            order_dict,
            allow_estimate=allow_discount_estimate,
        )
        if converted != 0 and math.isfinite(converted):
            return converted, True
        if cost < 0:
            return 0.0, True
        return converted, False
    return 0.0, False


def convert_fee_to_usdt_futures(fee_dict, order_dict) -> float:
    """Futures fees are typically quoted in USDT directly.

  Discount-token fees (MEXC MX, Binance BNB, ) are paid in a non-USDT coin;
    rather than discard them, best-effort convert to USDT via that token's
    current price, falling back to a notional-based estimate (mirrors the spot
  path's discount fallback). Any failure  notional estimate.
    """
    fee, _known = _convert_fee_to_usdt_futures_known(fee_dict, order_dict)
    return fee


def _discount_token_fee_to_usdt(currency: str, cost: float,
                                order_dict, *,
                                allow_estimate: bool = True) -> float:
    """Convert a fee paid in a discount token to USDT (best-effort).

    Prefers the token's current price (``ex.fetch_ticker('<TOKEN>/USDT')`` via
    the exchange stashed on the order); falls back to a notional-based estimate
    using the order's own fill. Returns 0.0 only when nothing is usable."""
    if type(order_dict) is not dict:
        return 0.0
    ex = dict.get(order_dict, "_bot_ex")
    if ex is not None:
        try:
            reservation = try_consume_api_call(
                "futures_fee_conversion_fetch_ticker",
                critical=True,
                return_reservation=True,
            )
        except Exception:
            reservation = False
        if reservation:
            try:
                try:
                    symbol = f"{currency}/USDT"
                    ticker = invoke_native_close_leaf('exchange.fetch_ticker', ex.fetch_ticker, (symbol, ))
                    if not explicit_trade_symbol_matches(ticker, symbol):
                        raise ValueError(
                            "futures fee ticker returned a symbol mismatch"
                        )
                    px = _first_positive_float(
                        (ticker or {}).get("last"),
                        (ticker or {}).get("close"),
                    )
                    if px <= 0:
                        raise ValueError(
                            "futures fee ticker returned no positive price"
                        )
                except Exception:
                    if isinstance(reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "futures_fee_conversion_fetch_ticker",
                                reservation,
                            )
                        except Exception:
                            pass
                    raise
                converted = round(cost * px, 6)
                if math.isfinite(converted):
                    return converted
            except Exception:
                pass
    if cost < 0 or not allow_estimate:
        return 0.0
    return _estimate_futures_order_fee_from_payload(order_dict)


def _estimate_futures_order_fee_from_payload(order_dict: dict) -> float:
    """Estimate the whole order fee once from fill notional."""
    if type(order_dict) is not dict:
        return 0.0
    ex = order_dict.get("_bot_ex")
    try:
        filled = _first_positive_float(
            order_dict.get("filled"),
            order_dict.get("amount"),
        )
        fp = _first_positive_float(order_dict.get("average"), order_dict.get("price"))
        cs = _first_positive_float(
            order_dict.get("_fee_contract_size"),
            order_dict.get("contract_size"),
            order_dict.get("contractSize"),
        )
        if cs <= 0:
            symbol_full = order_dict.get("_fee_symbol_full") or order_dict.get("symbol")
            if ex is not None and isinstance(symbol_full, str) and symbol_full:
                try:
                    cs = futures_contract_size(ex, symbol_full)
                except Exception:
                    cs = 0.0
        if cs <= 0:
            cs = 1.0
        if filled > 0 and fp > 0:
            estimated = round(filled * cs * fp * FUTURES_DEFAULT_TAKER_FEE, 6)
            if math.isfinite(estimated):
                return estimated
    except (TypeError, ValueError, OverflowError):
        pass
    return 0.0


def extract_order_fee_futures(order) -> float:
    """Total fee paid for a futures order in USDT.

    Uses ``is not None`` for the cost-present check so legitimate cost=0
    maker rebates aren't silently dropped.
    """
    fee, _known = _extract_order_fee_futures_known(order)
    return fee


def _singular_discount_rebate_needs_refetch(order: dict) -> bool:
    if not isinstance(order, dict):
        return False
    fees = order.get("fees")
    if isinstance(fees, list) and fees:
        return False
    fee = order.get("fee")
    if not isinstance(fee, dict):
        return False
    cost = _finite_fee_cost(fee.get("cost"))
    return (
        cost is not None
        and cost < 0
        and _upper_currency_text(fee.get("currency"))
        in _FUTURES_DISCOUNT_TOKENS
    )


def _extract_order_fee_futures_known(order) -> tuple[float, bool]:
    """Return ``(fee_usdt, known)`` for futures order fee extraction.

    ``fee_usdt == 0`` can mean either a real exchange-reported zero fee or no
    usable fee data. Callers that refetch/estimate need the distinction.
    """
    if not isinstance(order, dict):
        return 0.0, False
    fees_list = order.get("fees") or []
    if isinstance(fees_list, list):
        saw_fee = False
        saw_known = False
        saw_unknown = False
        total = 0.0
        for fee_dict in fees_list:
            if not isinstance(fee_dict, dict):
                saw_fee = True
                saw_unknown = True
                continue
            if "cost" not in fee_dict or fee_dict.get("cost") is None:
                saw_fee = True
                saw_unknown = True
                continue
            saw_fee = True
            fee, known = _convert_fee_to_usdt_futures_known(
                fee_dict,
                order,
                allow_discount_estimate=False,
            )
            if known:
                saw_known = True
                total += fee
            else:
                saw_unknown = True
        if saw_fee:
            if saw_unknown:
                singular_fee, singular_known = _convert_fee_to_usdt_futures_known(
                    order.get("fee") or {}, order
                )
                if singular_known:
                    return singular_fee, True
                # A notional fallback describes the whole order, not one fee
                # row. Apply it once and never add it per discount-token item.
                estimate = _estimate_futures_order_fee_from_payload(order)
                best = max(total, estimate)
                return (
                    best if math.isfinite(best) else 0.0,
                    False,
                )
            if saw_known:
                return total if math.isfinite(total) else 0.0, math.isfinite(total)
            singular_fee, singular_known = _convert_fee_to_usdt_futures_known(
                order.get("fee") or {}, order)
            if singular_known:
                return singular_fee, True
            return 0.0, False
    return _convert_fee_to_usdt_futures_known(order.get("fee") or {}, order)


FUTURES_DEFAULT_TAKER_FEE = 0.001


def futures_contract_size_or_none(ex, symbol_full: str) -> float | None:
    """Return a positive contract size only when market metadata proves it."""
    try:
        markets = getattr(ex, "markets", None) or {}
        market = markets.get(symbol_full) or {}
        info = market.get("info") or {}
        if not isinstance(info, dict):
            info = {}
        for candidate in (
            market.get("contractSize"),
            market.get("contract_size"),
            info.get("contractSize"),
            info.get("contract_size"),
        ):
            if candidate is None or isinstance(candidate, bool):
                continue
            try:
                value = float(candidate)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(value) and value > 0:
                return value
    except (TypeError, ValueError, OverflowError, AttributeError):
        pass
    return None


def futures_contract_size(ex, symbol_full: str) -> float:
    """Contract size for general futures calculations (legacy default 1.0).

    USDT-M perpetuals are usually 1, but some contracts (1000SATS, MEME, Bybit
  inverse, ) use 100/1000/etc. Any fee/notional math MUST multiply by this,
    otherwise the value is wrong by the contractSize factor.
    """
    return futures_contract_size_or_none(ex, symbol_full) or 1.0


def _exchange_id(ex) -> str:
    return str(getattr(ex, "id", None) or getattr(ex, "name", None) or "").lower()


def _is_mexc_swap_symbol(ex, symbol_full: str) -> bool:
    if _exchange_id(ex) != "mexc":
        return False
    try:
        market = (getattr(ex, "markets", None) or {}).get(symbol_full) or {}
        if market.get("swap"):
            return True
    except Exception:
        pass
    return ":USDT" in str(symbol_full)


def _order_id_is_fetchable(ex, symbol_full: str, order_id) -> bool:
    """MEXC swap fetch_order only accepts the numeric exchange order id."""
    oid = _order_id_text(order_id)
    if not oid:
        return False
    if _is_mexc_swap_symbol(ex, symbol_full):
        return oid.isdigit()
    return True


def _order_id_for_fee_refetch(ex, symbol_full: str, order: dict):
    """Return an exchange order id that is safe for ``fetch_order``.

    MEXC swap responses can carry our clientOrderId in the top-level ``id``;
    its ``fetch_order`` endpoint rejects that with code 600. Prefer a numeric
    exchange id when available and otherwise skip the refetch.
    """
    if not isinstance(order, dict):
        return None
    candidates = [order.get("id"), order.get("orderId")]
    info = order.get("info")
    if isinstance(info, dict):
        candidates.extend((
            info.get("orderId"),
            info.get("order_id"),
            info.get("orderID"),
            info.get("id"),
        ))
    if _is_mexc_swap_symbol(ex, symbol_full):
        for candidate in candidates:
            oid = _order_id_text(candidate)
            if oid.isdigit():
                return oid
        return None
    for candidate in candidates:
        oid = _order_id_text(candidate)
        if oid:
            return oid
    return None


def filled_margin_usdt(amount: float,
                       contract_size: float,
                       fill_price: float,
                       leverage: float,
                       fallback_margin: float = 0.0) -> tuple[float, bool]:
    """Return margin implied by the actual filled futures position.

    Futures PnL math uses ``margin * leverage`` as notional. After a partial
    entry fill, storing the intended margin would overstate open PnL and risk
    gates. The exchange truth is contracts * contractSize * fill / leverage.
    """
    try:
        if any(isinstance(v, bool) for v in (
            amount, contract_size, fill_price, leverage
        )):
            raise ValueError("boolean margin input")
        amt = float(amount)
        cs = float(contract_size)
        px = float(fill_price)
        lev = float(leverage)
        if not all(math.isfinite(v) for v in (amt, cs, px, lev)):
            raise ValueError("non-finite margin input")
        raw = (amt * cs * px) / lev if lev > 0 else 0.0
        if math.isfinite(raw) and raw > 0:
            return raw, True
    except Exception:
        pass
    try:
        if isinstance(fallback_margin, bool):
            raise ValueError("boolean fallback margin")
        fallback = float(fallback_margin or 0.0)
        if math.isfinite(fallback):
            return fallback, False
    except Exception:
        pass
    return 0.0, False


def extract_or_estimate_futures_fee(ex,
                                      order: dict,
                                      symbol_full: str,
                                      fill_price: float,
                                      taker_rate: float = FUTURES_DEFAULT_TAKER_FEE,
                                      amount: Optional[float] = None,
                                      contract_size: Optional[float] = None,
                                      max_attempts: int = 2,
                                      retry_delay: float = 0.4,
                                      shutdown_event: Optional[threading.Event] = None,
                                      *,
                                      confirmed_filled: Optional[float] = None,
                                      ) -> float:
    """Futures equivalent of spot's `extract_or_estimate_with_refetch`.

    The optional ``shutdown_event`` aborts the refetch loop early when the bot
    is shutting down (otherwise the sleep would block SIGTERM).

    The estimate fallback
      (a) multiplies by contractSize, so contract_size != 1 coins (1000SATS,
          MEME, ...) are priced by that factor; and
      (b) falls back to the caller-supplied ``amount`` when the order dict has no
          ``filled``. MEXC/Bitget routinely return filled=0 on the immediate
          market-order response (the fill settles a few hundred ms later).
    ``contract_size`` is auto-derived from ``ex`` when not provided, so even
          callers that don't pass it are correct.
    When accounting already has a confirmed cumulative fill, a later order
    snapshot can price its fee only if its quantity and execution price match
    the confirmed fill. The estimate also uses the confirmed quantity.
    """
    match_confirmed_fill = confirmed_filled is not None
    confirmed_fill_price = None
    if match_confirmed_fill:
        confirmed_filled = _finite_order_telemetry_value(confirmed_filled, positive=True)
        confirmed_fill_price = _finite_order_telemetry_value(fill_price, positive=True)
        if confirmed_filled is None:
            raise ValueError("invalid confirmed fee fill")

    attempts_limit = (
        min(max_attempts, _MAX_ORDER_ATTEMPTS)
        if (
            isinstance(max_attempts, int)
            and not isinstance(max_attempts, bool)
            and max_attempts > 0
        )
        else 0
    )
    parsed_retry_delay = _finite_order_telemetry_value(retry_delay)
    retry_delay_seconds = min(
        parsed_retry_delay or 0.0,
        _MAX_FEE_REFETCH_DELAY_SECONDS,
    )
    order_payload = _order_with_fee_context(
        order, ex=ex, symbol_full=symbol_full, contract_size=contract_size
    )
    real, fee_known = _extract_order_fee_futures_known(order_payload)
    discount_rebate_refetch = (
        fee_known
        and real == 0
        and _singular_discount_rebate_needs_refetch(order_payload)
    )
    if fee_known and not discount_rebate_refetch:
        return real
    estimate_payload = order_payload

    order_id = _order_id_for_fee_refetch(ex, symbol_full, order)
    if (
        order_id
        and ex is not None
        and symbol_full
        and _order_id_is_fetchable(ex, symbol_full, order_id)
    ):
        for _ in range(attempts_limit):
            # Cancellable sleep
            if shutdown_event is not None:
                if shutdown_event.wait(timeout=retry_delay_seconds):
                    break  # shutting down - accept estimate
            else:
                time.sleep(retry_delay_seconds)
            try:
                reservation = try_consume_api_call(
                    "futures_fee_fetch_order",
                    critical=True,
                    return_reservation=True,
                )
            except Exception:
                break
            if not reservation:
                break
            try:
                refreshed = invoke_native_close_leaf('exchange.fetch_order', ex.fetch_order, (str(order_id), symbol_full, ))
                if not isinstance(refreshed, dict) or not refreshed:
                    raise TypeError(
                        "futures fee refetch returned no order object"
                    )
                refreshed_order_ids = _explicit_order_ids(refreshed)
                if len(refreshed_order_ids) > 1 or (
                    refreshed_order_ids
                    and refreshed_order_ids != {str(order_id)}
                ):
                    raise ValueError(
                        "futures fee refetch changed order id"
                    )
                raw_refreshed_symbol = refreshed.get("symbol")
                if raw_refreshed_symbol not in (None, "") and (
                    _normalize_order_symbol(raw_refreshed_symbol)
                    != _normalize_order_symbol(symbol_full)
                ):
                    raise ValueError(
                        "futures fee refetch changed order symbol"
                    )
                if match_confirmed_fill:
                    refreshed_filled = _finite_order_telemetry_value(refreshed.get("filled"), positive=True)
                    if (
                        refreshed_order_ids != {str(order_id)}
                        or raw_refreshed_symbol in (None, "")
                        or refreshed_filled is None
                        or not math.isclose(refreshed_filled, confirmed_filled, rel_tol=1e-9)
                    ):
                        continue
                    from bot_utils.futures_exits import _extract_fill_from_order, _mexc_close_catalog_size

                    refreshed_price = _extract_fill_from_order(
                        refreshed,
                        contract_size=contract_size,
                        mexc_catalog_size=_mexc_close_catalog_size(ex, symbol_full),
                    )
                    if confirmed_fill_price is None or refreshed_price is None or not math.isclose(
                        refreshed_price, confirmed_fill_price, rel_tol=1e-8, abs_tol=1e-12
                    ):
                        continue
                refreshed_payload = _order_with_fee_context(
                    refreshed,
                    ex=ex,
                    symbol_full=symbol_full,
                    contract_size=contract_size,
                )
                if not match_confirmed_fill and _first_positive_float(
                    refreshed_payload.get("filled"),
                    refreshed_payload.get("amount"),
                ) > 0:
                    estimate_payload = refreshed_payload
                real, fee_known = _extract_order_fee_futures_known(
                    refreshed_payload
                )
                if fee_known:
                    return real
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    try:
                        record_api_error(
                            "futures_fee_fetch_order", reservation
                        )
                    except Exception:
                        pass
                continue

    if discount_rebate_refetch:
        return real

    # Estimate fallback
    # Prefer the order's own fill; fall back to what the CALLER actually traded
    # when the response carries no fill yet. Notional ALWAYS includes contractSize.
    filled = 0.0
    for candidate in (
        estimate_payload.get("filled"),
        estimate_payload.get("amount"),
    ):
        if isinstance(candidate, bool):
            continue
        try:
            filled_candidate = float(candidate)
        except Exception:
            continue
        if math.isfinite(filled_candidate) and filled_candidate > 0:
            filled = filled_candidate
            break
    if (not math.isfinite(filled) or filled <= 0) and amount is not None:
        try:
            if isinstance(amount, bool):
                raise ValueError("boolean amount")
            filled = float(amount)
        except Exception:
            filled = 0.0
    if match_confirmed_fill:
        filled = confirmed_filled
    if not math.isfinite(filled):
        filled = 0.0
    if contract_size is None:
        contract_size = futures_contract_size(ex, symbol_full)
    try:
        if isinstance(contract_size, bool):
            raise ValueError("boolean contract size")
        cs = float(contract_size)
        if not math.isfinite(cs) or cs <= 0:
            cs = 1.0
    except Exception:
        cs = 1.0
    try:
        if isinstance(fill_price, bool):
            raise ValueError("boolean fill price")
        fp = float(fill_price)
    except Exception:
        fp = 0.0
    if not math.isfinite(fp) or filled <= 0 or fp <= 0:
        return 0.0
    if _is_mexc_swap_symbol(ex, symbol_full):
        try:
            from trading.execution_quality import mexc_private_fee_quote

            taker_rate = mexc_private_fee_quote(
                ex, symbol_full, "taker"
            ).rate
        except Exception:
            taker_rate = FUTURES_DEFAULT_TAKER_FEE
    try:
        if isinstance(taker_rate, bool):
            raise ValueError("boolean taker rate")
        rate = float(taker_rate)
    except Exception:
        rate = FUTURES_DEFAULT_TAKER_FEE
    if not math.isfinite(rate) or rate < 0:
        rate = FUTURES_DEFAULT_TAKER_FEE
    try:
        estimated = round(filled * cs * fp * rate, 6)
    except OverflowError:
        return 0.0
    return estimated if math.isfinite(estimated) else 0.0


#  Position verification 

def position_row_side(pos: object) -> tuple[str, bool]:
    """Return (long|short|unknown, contradictory) for a position row."""
    if type(pos) is not dict:
        return "", True
    raw_info = dict.get(pos, "info")
    info = raw_info if type(raw_info) is dict else {}
    observed: set[str] = set()
    unknown_explicit = False
    for key in ("side", "positionSide", "posSide", "holdSide", "direction"):
        for raw in (dict.get(pos, key), dict.get(info, key)):
            if raw is None:
                continue
            if type(raw) is not str:
                unknown_explicit = True
                continue
            if not raw:
                continue
            normalized = raw.strip().lower()
            if normalized in {"long", "buy"}:
                observed.add("long")
            elif normalized in {"short", "sell"}:
                observed.add("short")
            elif normalized not in {"", "both", "net", "oneway"}:
                unknown_explicit = True
    if unknown_explicit or len(observed) > 1:
        return "", True

    signed_directions: set[int] = set()
    for key in ("contracts", "size"):
        raw = dict.get(pos, key)
        exact_text_value = None
        if raw is None:
            continue
        if type(raw) not in (int, float, str):
            return "", True
        if type(raw) is str:
            if not raw:
                continue
            if (
                len(raw) > _MAX_NUMERIC_TEXT_CHARS
                or raw != raw.strip()
                or not raw.isascii()
                or not raw.isprintable()
            ):
                return "", True
            if _ASCII_NUMBER_TEXT_RE.fullmatch(raw) is None:
                return "", True
            try:
                exact_text_value = Decimal(raw)
            except (ArithmeticError, ValueError):
                return "", True
            if not exact_text_value.is_finite():
                return "", True
        try:
            parsed = float(raw)
        except Exception:
            return "", True
        if not math.isfinite(parsed):
            return "", True
        if (
            exact_text_value is not None
            and parsed == 0.0
            and not exact_text_value.is_zero()
        ):
            return "", True
        if parsed != 0.0:
            signed_directions.add(-1 if parsed < 0 else 1)
    if len(signed_directions) > 1:
        return "", True
    signed_short = -1 in signed_directions
    if observed:
        side = next(iter(observed))
        if signed_short and side != "short":
            return "", True
        return side, False
    return ("short", False) if signed_short else ("", False)


def _validated_position_rows(raw) -> Optional[list[dict]]:
    """Return a trusted CCXT position list or ``None`` for malformed data."""
    if type(raw) not in (list, tuple):
        return None
    rows: list[dict] = []
    for row in raw:
        if type(row) is not dict:
            return None
        symbol = dict.get(row, "symbol")
        if (
            type(symbol) is not str
            or not symbol
            or symbol != symbol.strip()
            or not symbol.isascii()
            or not symbol.isprintable()
            or " " in symbol
        ):
            return None
        rows.append(row)
    return rows


def fetch_open_position(
    ex,
    symbol_full: str,
    *,
    expected_position_side: Optional[str] = None,
    _api_endpoint_prefix: str = "fetch_positions:",
    _api_critical: bool = False,
    _deadline_monotonic: Optional[float] = None,
) -> Tuple[Optional[dict], bool]:
    """Return the open exchange position for ``symbol_full``.

    MEXC/CCXT can occasionally return an empty list for symbol-scoped
    ``fetch_positions([symbol])`` while the global positions endpoint still
    contains the just-filled position. Entry paths must treat that as
    "verification incomplete", not "no position", otherwise a live order can
    become an unmanaged orphan.

    Returns ``(position, unavailable)``. ``unavailable=True`` means the
    exchange position endpoint could not be trusted and callers should keep or
    create provisional state instead of deleting claims/state.

    The private endpoint options let reconciliation use its dedicated critical
    API-budget namespace while reusing this exact position-selection contract.
    Close verification shares its deadline across both position reads.
    """
    if (
        not isinstance(symbol_full, str)
        or not symbol_full.strip()
        or symbol_full != symbol_full.strip()
    ):
        return None, True
    try:
        from config.exchange_config import safe_fetch_positions
    except Exception:
        return None, True

    expected_side = ""
    if expected_position_side not in (None, ""):
        if (
            not isinstance(expected_position_side, str)
            or expected_position_side != expected_position_side.strip()
        ):
            return None, True
        expected_side = _normalize_order_position_side(expected_position_side)
        if not expected_side:
            return None, True

    deadline_options = {} if _deadline_monotonic is None else {"deadline_monotonic": _deadline_monotonic}
    try:
        if _deadline_monotonic is not None and time.monotonic() >= _deadline_monotonic:
            return None, True
        scoped_raw = safe_fetch_positions(
            ex,
            [symbol_full],
            endpoint=f"{_api_endpoint_prefix}scoped",
            critical=_api_critical,
            raise_on_budget_denied=True,
            **deadline_options,
        )
        if _deadline_monotonic is not None and time.monotonic() >= _deadline_monotonic:
            return None, True
        if scoped_raw is None:
            positions = None
        else:
            positions = _validated_position_rows(scoped_raw)
            if positions is None:
                return None, True
        scoped_has_symbol = False
        scoped_unavailable = False
        if positions is not None:
            for candidate in positions:
                if not explicit_trade_symbol_matches(candidate, symbol_full):
                    continue
                scoped_contracts = _position_contracts_abs(candidate)
                if scoped_contracts is None:
                    scoped_unavailable = True
                    continue
                if scoped_contracts <= 1e-8:
                    continue
                if not expected_side:
                    scoped_has_symbol = True
                    continue
                observed_side, contradictory = position_row_side(candidate)
                if contradictory or not observed_side:
                    scoped_unavailable = True
                    continue
                if observed_side == expected_side:
                    scoped_has_symbol = True
        if positions is None or not scoped_has_symbol:
            if _deadline_monotonic is not None and time.monotonic() >= _deadline_monotonic:
                return None, True
            global_raw = safe_fetch_positions(
                ex,
                endpoint=f"{_api_endpoint_prefix}global",
                critical=_api_critical,
                raise_on_budget_denied=True,
                **deadline_options,
            )
            if _deadline_monotonic is not None and time.monotonic() >= _deadline_monotonic:
                return None, True
            if global_raw is None:
                return None, True
            positions = _validated_position_rows(global_raw)
            if positions is None:
                return None, True
        if scoped_unavailable:
            return None, True
    except Exception:
        return None, True

    matching: list[dict] = []
    unknown_matching_leg = False
    for pos in positions:
        if not explicit_trade_symbol_matches(pos, symbol_full):
            continue
        contracts = _position_contracts_abs(pos)
        if contracts is None:
            return None, True
        if contracts > 1e-8:
            if not expected_side:
                matching.append(pos)
                continue
            observed_side, contradictory = position_row_side(pos)
            if contradictory or not observed_side:
                unknown_matching_leg = True
                continue
            if observed_side == expected_side:
                matching.append(pos)
    if unknown_matching_leg or len(matching) > 1:
        return None, True
    if _deadline_monotonic is not None and time.monotonic() >= _deadline_monotonic:
        return None, True
    if matching:
        return matching[0], False
    return None, False


def verify_position_closed(
    ex,
    symbol_full: str,
    timeout: float = 5.0,
    *,
    expected_position_side: Optional[str] = None,
) -> Tuple[bool, float]:
    """Confirm via fetch_positions that contracts == 0 after a close.

    One monotonic deadline covers both reads and any retry. If a synchronous
    SDK call returns late, its result cannot verify either flatness or size.

    Returns (closed, remaining_contracts).
    remaining_contracts == -1.0 indicates verification itself failed
  (auth/network/timeout)  caller should keep state and retry. When
    ``safe_fetch_positions`` returns None (auth/network glitch), return
  ``(False, -1.0)``  same pessimistic signal as an exception.
    """
    if (
        not isinstance(symbol_full, str)
        or not symbol_full.strip()
        or symbol_full != symbol_full.strip()
    ):
        return False, -1.0
    if expected_position_side not in (None, ""):
        if (
            not isinstance(expected_position_side, str)
            or expected_position_side != expected_position_side.strip()
        ):
            return False, -1.0
        normalized_side = _normalize_order_position_side(expected_position_side)
        if not normalized_side:
            return False, -1.0
        expected_position_side = normalized_side
    if isinstance(timeout, bool):
        return False, -1.0
    try:
        timeout_value = float(timeout)
    except (TypeError, ValueError, OverflowError):
        return False, -1.0
    if not math.isfinite(timeout_value) or timeout_value < 0.0:
        return False, -1.0
    deadline = time.monotonic() + timeout_value
    # Do at most 2 attempts within the window, with a small gap. If both
    # exceed the deadline, report "not verified" so the caller keeps state.
    last_remaining = -1.0
    for attempt in range(2):
        if time.monotonic() >= deadline:
            return False, -1.0
        try:
            pos, unavailable = fetch_open_position(
                ex,
                symbol_full,
                expected_position_side=expected_position_side,
                _api_critical=True,
                _deadline_monotonic=deadline,
            )
            if time.monotonic() >= deadline:
                return False, -1.0
            if unavailable:
                pass
            elif pos is None:
                return True, 0.0
            else:
                parsed_remaining = _position_contracts_abs(pos)
                if parsed_remaining is None:
                    last_remaining = -1.0
                else:
                    last_remaining = parsed_remaining
        except Exception:
            pass

        if attempt == 1:
            break
        # Small backoff between retries, capped by remaining deadline
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False, -1.0
        delay = min(0.5, max(0.05, remaining / 2))
        if delay >= remaining:
            break
        time.sleep(delay)

    if time.monotonic() >= deadline:
        return False, -1.0
    if last_remaining > 0:
        return False, last_remaining
    return False, -1.0


def get_maintenance_margin_rate(ex, symbol_full: str,
                                  default: float = 0.01) -> float:
    """Try to read the exchange's actual maintenance margin rate."""
    safe_default = 0.01
    if not isinstance(default, bool):
        try:
            parsed_default = float(default)
        except (TypeError, ValueError, OverflowError):
            pass
        else:
            if math.isfinite(parsed_default) and 0 < parsed_default < 0.5:
                safe_default = parsed_default
    try:
        markets = getattr(ex, "markets", None) or {}
        m = markets.get(symbol_full) or {}
        info = m.get("info") if isinstance(m, dict) else None
        info = info if isinstance(info, dict) else {}
        rates = []
        for key in ("maintenanceMarginRate", "maintMarginRate",
                     "maintenance_margin", "mm"):
            for source in (m, info):
                v = source.get(key)
                if v is None or isinstance(v, bool):
                    continue
                try:
                    fv = float(v)
                except (TypeError, ValueError, OverflowError):
                    continue
                if math.isfinite(fv) and 0 < fv < 0.5:
                    rates.append(fv)
        rate = rates[0] if rates else safe_default
        for alias_rate in rates[1:]:
            tolerance = max(1e-12, max(rate, alias_rate) * 1e-9)
            if abs(alias_rate - rate) > tolerance:
                return safe_default
        return rate
    except Exception:
        return safe_default


def get_exchange_liq_price(
    ex,
    symbol_full: str,
    *,
    expected_position_side: Optional[str] = None,
) -> float:
    """Fetch the liquidation price of one unambiguous open position leg."""
    if (
        not isinstance(symbol_full, str)
        or not symbol_full.strip()
        or symbol_full != symbol_full.strip()
    ):
        return 0.0
    try:
        from config.exchange_config import safe_fetch_positions
        expected_side = ""
        if expected_position_side not in (None, ""):
            if (
                not isinstance(expected_position_side, str)
                or expected_position_side != expected_position_side.strip()
            ):
                return 0.0
            expected_side = _normalize_order_position_side(
                expected_position_side
            )
            if not expected_side:
                return 0.0
        positions = safe_fetch_positions(
            ex,
            endpoint="futures_liquidation_fetch_positions",
            critical=True,
        )
        positions = _validated_position_rows(positions)
        if positions is None:
            return 0.0
        candidates = []
        for p in positions:
            if p["symbol"] != symbol_full:
                continue
            quantity_present = any(
                p.get(key) not in (None, "") for key in ("contracts", "size")
            )
            if not quantity_present:
                return 0.0
            contracts = _position_contracts_abs(p)
            if contracts is None:
                return 0.0
            if contracts <= 1e-8:
                continue
            observed_side, contradictory = position_row_side(p)
            if contradictory:
                return 0.0
            liq_prices = []
            info = p.get("info") if isinstance(p.get("info"), dict) else {}
            for k in ("liquidationPrice", "liquidation_price"):
                for source in (p, info):
                    v = source.get(k)
                    if v is None:
                        continue
                    if isinstance(v, bool):
                        continue
                    try:
                        fv = float(v)
                        if math.isfinite(fv) and fv > 0:
                            liq_prices.append(fv)
                    except (TypeError, ValueError, OverflowError):
                        continue
            liq_price = liq_prices[0] if liq_prices else 0.0
            for alias_price in liq_prices[1:]:
                tolerance = max(1e-12, max(liq_price, alias_price) * 1e-9)
                if abs(alias_price - liq_price) > tolerance:
                    return 0.0
            candidates.append((observed_side, liq_price))
        if expected_side:
            matching = [
                price
                for side, price in candidates
                if side == expected_side
            ]
            unknown = [price for side, price in candidates if not side]
            if len(matching) == 1 and not unknown:
                return matching[0]
            # One-way venues commonly omit an explicit position side.  Such a
            # row is safe only when it is the sole open symbol candidate.
            if not matching and len(candidates) == 1 and len(unknown) == 1:
                return unknown[0]
            return 0.0
        return candidates[0][1] if len(candidates) == 1 else 0.0
    except Exception:
        return 0.0
