"""
bot_utils/balance.py  Robust USDT balance fetch.

Handles the wide variation in how exchanges expose balances. Returns None
(never a wrong 0.0) when the payload schema is unrecognized so the caller
retries instead of treating the wallet as empty.
"""
from __future__ import annotations

import math
import time
from contextlib import contextmanager
from itertools import islice
from typing import Optional, Callable

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)


# Common balance paths tried in priority order. Each path is walked
# safely with isinstance() so a missing intermediate node doesn't
# trigger AttributeError.
_PATHS = (
    # Standard CCXT spot/futures structures
    ("USDT", "free"),
    ("USDT", "available"),
    ("free", "USDT"),
    # Bitget unified-account variants
    ("USDT-FUTURES", "free"),
    ("USDT-FUTURES", "available"),
    # Sub-account / margin-account nested layouts
    ("spot", "USDT", "free"),
    ("spot", "USDT", "available"),
    ("future", "USDT", "free"),
    ("swap", "USDT", "free"),
)

_INFO_KEYS = (
    "availableBalance", "availableMargin", "freeBalance",
    "free", "available", "withdrawable",
)

_USDT_IDENTITIES = {"USDT"}
_MAX_BALANCE_TEXT_CHARS = 128
_MAX_CURRENCY_ID_CHARS = 32


def _finite_nonnegative_float(value) -> Optional[float]:
    if isinstance(value, bool):
        return None
    if isinstance(value, str) and len(value) > _MAX_BALANCE_TEXT_CHARS:
        return None
    try:
        parsed = float(value)
    except Exception:
        return None
    if math.isfinite(parsed) and parsed >= 0:
        return parsed
    return None


@contextmanager
def _balance_transport_timeout(exchange, fetch_balance, deadline_monotonic):
    if deadline_monotonic is None:
        yield True
        return
    from bot_utils.funding_schedule import _native_receiver

    receiver, local, _ = _native_receiver(exchange)
    remaining_ms = int((deadline_monotonic - time.monotonic()) * 1000)
    if remaining_ms <= 0:
        yield False
        return
    if local is None:
        # Only the calling thread's owned clone may be changed.
        yield True
        return
    if getattr(fetch_balance, '__self__', None) is not receiver:
        raise ValueError('balance receiver changed before dispatch')
    timeout = receiver.timeout
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError('balance receiver timeout unavailable')
    receiver.timeout = min(timeout, remaining_ms)
    try:
        yield True
    finally:
        receiver.timeout = timeout


def safe_fetch_balance_usdt(ex,
                             error_logger: Optional[Callable] = None,
                             *, deadline_monotonic: float | None = None,
                             ) -> Optional[float]:
    """Robust USDT free-balance fetch.

    Parameters
    ----------
    ex : ccxt.Exchange
        Connected exchange instance.
    error_logger : callable(context, exception) | None
        Optional callback for diagnostic logging (e.g. bot_utils.errors.log_error
        bound to a bot name).
    deadline_monotonic : float | None
        Bounds API-ledger waits, caps the owned thread clone's transport
        timeout for the fetch, and discards late responses. Shared receivers
        retain their transport settings.

    Returns
    -------
    float | None
        float  actual free USDT balance (may be 0.0)
        None  API failed or payload schema unrecognized (caller retries)

    Last-resort returns None (not 0.0) so a transient API schema glitch doesn't
    make the bot think the wallet is empty (which would stop trading without a
    retry). If the raw "info" dict indicates a non-stablecoin currency, the raw
    fallback is refused (could be e.g. a BTC or USDC balance misread as
    spendable USDT).
    """
    if deadline_monotonic is not None and (
        type(deadline_monotonic) not in (int, float) or not math.isfinite(deadline_monotonic)
    ):
        raise ValueError('finite balance deadline required')

    def _expired():
        return deadline_monotonic is not None and time.monotonic() >= deadline_monotonic

    def _log(ctx, exc):
        if error_logger and not _expired():
            try:
                error_logger(ctx, exc)
            except Exception:
                pass

    if _expired():
        return None
    budget_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    error_options = {} if deadline_monotonic is None else {"reservation_deadline_monotonic": deadline_monotonic}
    try:
        reservation = try_consume_api_call(
            "entry_fetch_balance",
            return_reservation=True,
            **budget_options,
        )
    except Exception as exc:
        _log("entry_fetch_balance API budget", exc)
        return None
    if not reservation or _expired():
        return None

    def _record_response_error() -> None:
        if not isinstance(reservation, ApiCallReservation):
            return
        try:
            record_api_error("entry_fetch_balance", reservation, **error_options)
        except Exception:
            pass

    dispatched = False
    try:
        fetch_balance = ex.fetch_balance
        with _balance_transport_timeout(ex, fetch_balance, deadline_monotonic) as ready:
            if not ready or _expired():
                return None
            dispatched = True
            bal = fetch_balance()
    except Exception as e:
        if dispatched or deadline_monotonic is None:
            _record_response_error()
        # Transient network blips (DNS fail, SSL EOF, timeout) are not bugs.
        # Skip the full-traceback error log for them; caller retries on None.
        try:
            from bot_utils.network_retry import is_transient_network
            if is_transient_network(e):
                return None
        except Exception:
            pass
        _log("fetch_balance", e)
        return None

    if _expired():
        return None
    if not isinstance(bal, dict):
        _record_response_error()
        _log("fetch_balance",
              Exception(f"unexpected payload type: {type(bal).__name__}"))
        return None

    # Collect all standard paths. Unified exchange payloads commonly repeat
    # the same free balance in more than one layout; contradictory repeats are
    # ambiguous money truth and must not be resolved by path order.
    standard_values = []
    invalid_standard_fields = []
    for path in _PATHS:
        try:
            v = bal
            for key in path:
                if not isinstance(v, dict):
                    v = None
                    break
                v = v.get(key)
                if v is None:
                    break
            if v is not None:
                fv = _finite_nonnegative_float(v)
                if fv is not None:  # accept 0.0 as valid empty
                    standard_values.append((path, fv))
                else:
                    # Keep diagnostics bounded: hostile integer/string values
                    # can themselves raise or flood output when repr() is
                    # attempted.
                    invalid_standard_fields.append(path)
        except (AttributeError, TypeError, OverflowError):
            continue

    if invalid_standard_fields:
        _record_response_error()
        _log(
            "fetch_balance",
            Exception(
                "invalid explicit standard USDT free-balance fields: "
                f"{invalid_standard_fields!r}"
            ),
        )
        return None

    if standard_values:
        first_path, first_value = standard_values[0]
        for path, value in standard_values[1:]:
            if not math.isclose(
                value, first_value, rel_tol=1e-12, abs_tol=1e-12
            ):
                _log(
                    "fetch_balance",
                    Exception(
                        "conflicting standard USDT free-balance fields: "
                        f"{first_path}={first_value!r}, {path}={value!r}"
                    ),
                )
                _record_response_error()
                return None
        return first_value

    # Last resort: inspect raw "info"  but only when stablecoin is indicated
    info = bal.get("info") if isinstance(bal, dict) else None
    if isinstance(info, dict):
        raw_currencies = [
            info[key]
            for key in ("coin", "currency", "asset", "marginCoin")
            if key in info and info[key] is not None
        ]
        currencies = set()
        currencies_valid = True
        for value in raw_currencies:
            if (
                not isinstance(value, str)
                or len(value) > _MAX_CURRENCY_ID_CHARS
                or any(ord(char) < 32 or ord(char) == 127 for char in value)
            ):
                currencies_valid = False
                continue
            normalized = value.strip().upper()
            if not normalized:
                currencies_valid = False
                continue
            currencies.add(normalized)
        if (
            not currencies_valid
            or len(currencies) != 1
            or currencies != _USDT_IDENTITIES
        ):
            _record_response_error()
            # This reader funds USDT orders.  A different stablecoin is still
            # portfolio value, but it is not spendable USDT.
            _log("fetch_balance",
                  Exception(
                      "info currency fields do not prove one USDT identity; "
                      f"field_count={len(raw_currencies)}; refusing raw fallback"
                  ))
            return None
        raw_values = []
        for k in _INFO_KEYS:
            v = info.get(k)
            if v is not None:
                fv = _finite_nonnegative_float(v)
                if fv is None:
                    _log(
                        "fetch_balance",
                        Exception(
                            f"invalid raw USDT balance field {k} "
                            f"(type={type(v).__name__})"
                        ),
                    )
                    _record_response_error()
                    return None
                raw_values.append((k, fv))
        if raw_values:
            first_key, first_value = raw_values[0]
            for key, value in raw_values[1:]:
                if not math.isclose(
                    value, first_value, rel_tol=1e-12, abs_tol=1e-12
                ):
                    _log(
                        "fetch_balance",
                        Exception(
                            "conflicting raw USDT free-balance fields: "
                            f"{first_key}={first_value!r}, {key}={value!r}"
                        ),
                    )
                    _record_response_error()
                    return None
            return first_value

    # return None (not 0.0) for unknown layouts  caller retries.
    _record_response_error()
    key_preview = [
        key[:32] if isinstance(key, str) else f"<{type(key).__name__}>"
        for key in islice(bal.keys(), 20)
    ]
    _log("fetch_balance",
          Exception(
              "no recognized USDT field in payload: "
              f"key_count={len(bal)}, key_preview={key_preview!r}"
          ))
    return None
