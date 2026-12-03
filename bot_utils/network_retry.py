"""
bot_utils/network_retry.py  Generic network-error retry with exponential backoff.

Wraps an operation so a transient network glitch (VPN drop, brief API outage,
DNS timeout) during e.g. an emergency close is retried instead of giving up
after one attempt. Permanent errors (precision, insufficient balance, symbol
not listed) are detected and abort immediately  patterns are word-bounded and
phrase-anchored so transient errors ("invalid timestamp", "leverage update in
progress") aren't mistaken for permanent ones.
"""
from __future__ import annotations

import errno
import math
import re
import socket
import ssl
import threading
import time
from typing import Any, Callable, Optional


class RetryForbiddenError(RuntimeError):
    """An operation may have succeeded and must be reconciled before retry."""


# Word-bounded, phrase-anchored patterns  each tied to a real permanent
# condition. Bare words ("invalid", "leverage", "below") would also match
# transient errors.
_PERMANENT_PATTERN_STRINGS = (
    r"insufficient\s+(?:balance|funds|margin)",
    r"not\s+enough\s+(?:balance|funds|margin)",
    # MEXC "Oversold" / code 30005 = selling more than held  retrying never
    # helps; treat as permanent so reconciliation can clean up the orphan
    # instead of hammering the API.
    r"oversold",
    r"\b30005\b",
    r"quantity\s+(?:too\s+)?(?:large|exceeds)",
    r"balance\s+(?:not\s+enough|insufficient)",
    r"invalid\s+symbol",
    r"symbol\s+not\s+(?:found|exist|listed)",
    r"market\s+not\s+(?:found|exist)",
    r"order\s+does\s+not\s+exist",
    r"position\s+(?:does\s+not\s+exist|not\s+exist|not\s+found)",
    # MEXC "Position is nonexistent or closed" (one word "nonexistent", not
    # matched above). Do not match a bare numeric code here; if an exchange
    # reuses that code for another message, close accounting must not assume
    # the position is flat.
    r"position\s+is\s+nonexistent",
    r"nonexistent\s+or\s+closed",
    r"no\s+(?:open\s+)?position",
    r"reduce[-_\s]?only",
    # Narrow to genuine API-credential/permission failures (permanent); a bare
    # ``forbidden`` would also match transient Cloudflare/WAF 403s.
    r"invalid\s+api[\s_-]?key",
    r"api[\s_-]?key[^\n]{0,40}(?:permission|forbidden|disabled|expired)",
    r"permission\s+denied",
    r"trading\s+suspended",
    r"trading\s+is\s+halted",
    r"too\s+many\s+decimals",
    r"amount\s+precision",
    r"lot\s+size",
    r"min\s+notional",
    r"below\s+min(?:imum)?\s+(?:notional|amount|size)",
    r"margin\s+mode\s+(?:already|not\s+allowed)",
    # MEXC code 6026  account-level block (KYC/region/risk-control) that
    # retrying cannot resolve; treat as permanent to stop the 3x retry spam.
    r"\b6026\b",
    r"risk\s+control\s+verification",
    r"disabled_contract_open_position",
    # MEXC code 8823  pair being DELISTED, "new positions cannot be opened":
    # an exchange-side block retrying can't fix; treat as permanent  skip fast.
    r"\b8823\b",
    r"will\s+be\s+delisted",
    r"new\s+positions\s+cannot\s+be\s+opened",
)
_PERMANENT_PATTERNS = re.compile(
    "|".join(f"(?:{p})" for p in _PERMANENT_PATTERN_STRINGS),
    re.IGNORECASE
)


def _exception_text(exc: BaseException, limit: int = 4096) -> str:
    try:
        text = str(exc)
    except Exception:
        return f"<{type(exc).__name__} text unavailable>"
    return text[:limit]


def is_permanent_error(exc: BaseException) -> bool:
    """Return True if the exception text matches a permanent failure pattern.

    Permanent failures (precision, insufficient balance, symbol not listed)
    will not be fixed by retrying  caller should abort immediately.
    """
    return bool(_PERMANENT_PATTERNS.search(_exception_text(exc)))


# Rate-limit detection for a dedicated longer backoff. A genuine 429 / DDoS
# response should NOT burn the 3 normal attempts in 3.5s (0.512), especially
# during an emergency close  rate-limit errors get 4s8s16s (capped 30s).
try:
    import ccxt as _ccxt
    _RATE_LIMIT_EXC = (_ccxt.RateLimitExceeded, _ccxt.DDoSProtection)
except Exception:
    _RATE_LIMIT_EXC = ()

try:
    from requests.exceptions import ConnectionError as _RequestsConnectionError
    from requests.exceptions import Timeout as _RequestsTimeout
    from urllib3.exceptions import MaxRetryError, NewConnectionError, ProtocolError
    from urllib3.exceptions import TimeoutError as _UrllibTimeout
    _TRANSPORT_WRAPPERS = (
        _RequestsConnectionError, _RequestsTimeout, MaxRetryError,
        NewConnectionError, ProtocolError, _UrllibTimeout,
    )
except ImportError:
    _TRANSPORT_WRAPPERS = ()

_NETWORK_ERRNOS = frozenset((
    errno.ECONNRESET, errno.ECONNABORTED, errno.ECONNREFUSED, errno.ETIMEDOUT,
    10054, 10053, 10061, 10060, 11001, 11002,
))
_NETWORK_CHAIN_LIMIT = 16


def _network_exception_chain(exc: BaseException) -> list[BaseException] | None:
    """Inspect a bounded graph; an incomplete inspection cannot hide errors."""
    pending = [exc]
    seen = set()
    result = []
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        if len(result) >= _NETWORK_CHAIN_LIMIT:
            return None
        seen.add(id(current))
        result.append(current)
        for linked in (current.__cause__, current.__context__):
            if isinstance(linked, BaseException):
                pending.append(linked)
    return result


def _typed_connectivity_error(exc: BaseException) -> bool:
    # CCXT's NetworkError also parents nonce/rate-limit/server failures.
    # Only the plain transport type and explicit timeout family are admitted.
    if _RATE_LIMIT_EXC and (
        type(exc) is _ccxt.NetworkError or isinstance(exc, _ccxt.RequestTimeout)
    ):
        return True
    if isinstance(exc, (TimeoutError, ConnectionError, socket.gaierror,
                        ssl.SSLEOFError, ssl.SSLZeroReturnError)):
        return True
    return isinstance(exc, OSError) and (
        exc.errno in _NETWORK_ERRNOS
        or getattr(exc, "winerror", None) in _NETWORK_ERRNOS
    )

_MEXC_RATE_LIMIT_CODE_RE = re.compile(
    r'(?:["\']?code["\']?\s*[:=]\s*510\b|\bcode\s+510\b)',
    re.IGNORECASE,
)
_HTTP_RATE_LIMIT_CODE_RE = re.compile(
    r"(?:^\s*429\b|\bhttp(?:/[0-9.]+)?\s+429\b|"
    r"\bstatus(?:\s+code)?\s*[:=]?\s*429\b|"
    r"\bcode\s*[:=]\s*429\b|\[\s*429\s*\])",
    re.IGNORECASE,
)
_HTTP_SERVER_ERROR_CODE_RE = re.compile(
    r"(?:^\s*(?:502|503|504)\b|"
    r"\bhttp(?:/[0-9.]+)?\s+(?:502|503|504)\b|"
    r"\bstatus(?:\s+code)?\s*[:=]?\s*(?:502|503|504)\b|"
    r"\bcode\s*[:=]\s*(?:502|503|504)\b|"
    r"\[\s*(?:502|503|504)\s*\])",
    re.IGNORECASE,
)


def is_rate_limited(exc: BaseException) -> bool:
    """True if the exception is an exchange rate-limit / DDoS response.

    Patterns matched:
    HTTP 429 / "Too Many Requests" (standard)
    "rate limit" / "ratelimit" (generic)
    MEXC: code 510 / "Requests are too frequent" / "too frequent"
      (MEXC-specific  different from the standard 429 wording, so without
      this branch the retry wrapper treats it as a hard error and gives up)
    """
    if _RATE_LIMIT_EXC and isinstance(exc, _RATE_LIMIT_EXC):
        return True
    s = _exception_text(exc).lower()
    return (bool(_HTTP_RATE_LIMIT_CODE_RE.search(s)) or "too many requests" in s
            or "rate limit" in s or "ratelimit" in s
            or "too frequent" in s
            or bool(_MEXC_RATE_LIMIT_CODE_RE.search(s)))


def is_server_error(exc: BaseException) -> bool:
    """True for exchange-side 5xx / gateway errors (502/503/504).

    A sustained 5xx storm means the exchange is overloaded; the normal
    0.512s backoff would burn all 3 attempts in 3.5s and hammer a struggling
    endpoint, so these get the same longer, capped backoff as a 429.
    """
    s = _exception_text(exc).lower()
    return (bool(_HTTP_SERVER_ERROR_CODE_RE.search(s)) or "bad gateway" in s
            or "service unavailable" in s or "gateway timeout" in s
            or "gateway timed out" in s)


def is_unambiguous_rate_limit_rejection(exc: BaseException) -> bool:
    """Allow resubmission only after complete, explicit rejection evidence.

    Logging classification is deliberately independent: any transport or
    unrelated failure in either exception link leaves the order outcome unknown.
    """
    seen = set()
    active = set()
    transport_phrases = (
        "getaddrinfo", "failed to resolve", "name resolution", "nameresolutionerror",
        "ssl eof", "tls/ssl connection has been closed", "eof occurred",
        "read timed out", "read timeout", "connection timed out", "connect timeout",
        "max retries exceeded", "connection reset", "connection aborted",
        "connection refused", "remote end closed", "requesttimeout", "networkerror",
        "certificate_verify_failed", "certificate verify failed", "winerror",
        "timeout", "timed out", "connectionerror", "sslerror", "socket",
        "reset by peer", "remote disconnected", "network failure", "transport",
        "authentication", "unauthorized", "invalid signature", "certificate",
        "forbidden",
    )

    def visit(current):
        identity = id(current)
        if identity in active:
            return False
        if identity in seen:
            return True
        if len(seen) >= _NETWORK_CHAIN_LIMIT:
            return False
        seen.add(identity)
        active.add(identity)
        text = _exception_text(current, 4097).lower()
        if (len(text) > 4096
                or isinstance(current, (RetryForbiddenError, ssl.SSLCertVerificationError))
                or _typed_connectivity_error(current)
                or isinstance(current, _TRANSPORT_WRAPPERS)
                or any(phrase in text for phrase in transport_phrases)
                or is_permanent_error(current) or is_server_error(current)):
            return False
        if _RATE_LIMIT_EXC and isinstance(current, (
            _ccxt.ExchangeError, _ccxt.InvalidNonce, _ccxt.ExchangeNotAvailable,
        )):
            return False
        explicit = (
            (_RATE_LIMIT_EXC and isinstance(current, _RATE_LIMIT_EXC))
            or _HTTP_RATE_LIMIT_CODE_RE.search(text)
            or _MEXC_RATE_LIMIT_CODE_RE.search(text)
        )
        if not explicit:
            return False
        for linked in (current.__cause__, current.__context__):
            if isinstance(linked, BaseException) and not visit(linked):
                return False
        active.remove(identity)
        return True

    return visit(exc)


def is_transient_network(exc: BaseException) -> bool:
    """True for transient connectivity blips: DNS failure, SSL EOF, read/
    connect timeout, connection reset. These are NOT code bugs  they happen
    when the internet/VPN/exchange briefly drops (common in restricted
    networks). Callers should log these compactly (one line) rather than
    dumping a full traceback for every hiccup, and simply retry next cycle.
    """
    chain = _network_exception_chain(exc)
    if chain is None:
        return False
    for linked in chain:
        text = _exception_text(linked).lower()
        if isinstance(linked, (RetryForbiddenError, ssl.SSLCertVerificationError)):
            return False
        if _RATE_LIMIT_EXC and isinstance(linked, (
            _ccxt.ExchangeError, _ccxt.InvalidNonce, _ccxt.ExchangeNotAvailable,
        )):
            return False
        if ("certificate_verify_failed" in text or "certificate verify failed" in text
                or is_permanent_error(linked) or is_server_error(linked)):
            return False
    if _typed_connectivity_error(exc) and not any(
        is_rate_limited(linked) for linked in chain
    ):
        return True
    # A transport wrapper may lose its message, but a programming error merely
    # raised while handling a network error must remain visible.
    if isinstance(exc, _TRANSPORT_WRAPPERS) and any(
        _typed_connectivity_error(linked) for linked in chain[1:]
    ):
        return True
    # A rejection with lost transport evidence still merits connectivity logging.
    # Order resubmission uses the independent rejection guard above.
    if is_rate_limited(exc) and any(
        _typed_connectivity_error(linked) for linked in chain[1:]
    ):
        return True
    s = _exception_text(exc).lower()
    needles = (
        "getaddrinfo failed", "failed to resolve", "name resolution",
        "nameresolutionerror", "temporary failure in name resolution",
        "ssl eof", "tls/ssl connection has been closed", "eof occurred",
        "read timed out", "read timeout", "connection timed out",
        "connect timeout", "max retries exceeded", "connection reset",
        "connection aborted", "connection refused", "remote end closed",
        "requesttimeout", "networkerror",
    )
    return any(n in s for n in needles)


def with_network_retry(operation: Callable[[], Any],
                         action_label: str = "operation",
                         max_attempts: int = 3,
                         base_delay: float = 0.5,
                         shutdown_event: Optional[threading.Event] = None,
                         log_event: Optional[Callable] = None) -> Any:
    """Execute ``operation()`` with exponential-backoff retry on transient errors.

    Returns whatever ``operation`` returns on the first success. Raises the
    last exception if all attempts fail OR if a permanent error is detected
    on any attempt.

    Backoff schedule: 0.5s  1.0s  2.0s (configurable via ``base_delay``).
    """
    if (
        isinstance(max_attempts, bool)
        or not isinstance(max_attempts, int)
        or max_attempts < 1
    ):
        raise ValueError("max_attempts must be a positive integer")
    if isinstance(base_delay, bool):
        raise ValueError("base_delay must be a finite non-negative number")
    try:
        base_delay = float(base_delay)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(
            "base_delay must be a finite non-negative number"
        ) from None
    if not math.isfinite(base_delay) or base_delay < 0.0:
        raise ValueError("base_delay must be a finite non-negative number")

    last_err: Optional[BaseException] = None
    from trading.original_retry_capture import invoke_original_retry_operation
    for attempt in range(1, max_attempts + 1):
        try:
            return invoke_original_retry_operation(operation, attempt)
        except Exception as e:
            last_err = e
            # Some create-order failures are explicitly outcome-ambiguous: the
            # venue may already have accepted the order. Retrying the callable
            # would risk a duplicate physical order, so its owner must first
            # reconcile the stable client id.
            if isinstance(e, RetryForbiddenError):
                if log_event:
                    try:
                        log_event(
                            f"{action_label}  retry forbidden until outcome "
                            f"reconciliation: {_exception_text(e, 120)}",
                            "WARN",
                        )
                    except Exception:
                        pass
                raise
            if is_permanent_error(e):
                if log_event:
                    try:
                        log_event(
                            f"{action_label}  permanent error, no retry: "
                            f"{_exception_text(e, 120)}",
                            "WARN"
                        )
                    except Exception:
                        pass
                raise
            if attempt >= max_attempts:
                if log_event:
                    try:
                        log_event(
                            f"{action_label}  failed after {attempt}/{max_attempts} "
                            f"attempts: {_exception_text(e, 120)}",
                            "WARN"
                        )
                    except Exception:
                        pass
                break
            # Rate-limit / 5xx errors get a longer backoff (4s8s16s, capped
            # 30s) instead of 0.512s  burning 3 attempts in 3.5s on a 429
            # risks an IP ban and can abort an emergency close prematurely.
            if is_rate_limited(e) or is_server_error(e):
                # 429/DDoS AND 5xx gateway errors both indicate the endpoint
                # is overloaded  back off longer (4s8s16s, capped 30s)
                # instead of hammering it 3 in 3.5s.
                wait_s = min(30.0, base_delay * (2 ** (attempt - 1)) * 8)
            else:
                wait_s = base_delay * (2 ** (attempt - 1))
            if log_event:
                try:
                    log_event(
                        f"{action_label}  attempt {attempt}/{max_attempts} "
                        f"failed ({type(e).__name__}), retry in {wait_s:.1f}s: "
                        f"{_exception_text(e, 120)}",
                        "INFO"
                    )
                except Exception:
                    pass
            if shutdown_event is not None:
                if shutdown_event.wait(timeout=wait_s):
                    if log_event:
                        try:
                            log_event(
                                f"{action_label}  shutdown during retry, abort",
                                "WARN"
                            )
                        except Exception:
                            pass
                    raise
            else:
                time.sleep(wait_s)

    if last_err is not None:
        raise last_err
    raise RuntimeError(f"{action_label}: retry loop exited without success or error")
