"""
exchange_config.py  Multi-exchange connection with spot + futures support.

Builds ccxt connections for every supported venue (EXCHANGE in .env) with a
single choke-point for credentials, proxy, recvWindow/clock-skew handling and
an SSL-shutdown workaround. Also provides the safe_* order/precision helpers
and a global clock-skew self-heal that wraps ex.fetch2().
"""

from trading.original_close_capture import _CLOSE, invoke_native_close_leaf, observe_native_close_call
import math
import os
import tempfile
import threading
import time
from decimal import Decimal, ROUND_DOWN
import ccxt
from typing import Optional, Tuple
from dotenv import load_dotenv
from config import resolve_ccxt_exchange

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import explicit_trade_symbol_matches
from core.paths import ENV_FILE, PROJECT_ROOT
from research_runtime import research_runtime_paths
if research_runtime_paths(PROJECT_ROOT) is None:
    load_dotenv(str(ENV_FILE))


#  Exception types 
class ConfigError(Exception):
    """Raised when exchange configuration is invalid."""


class LeverageNotSetError(Exception):
    """Raised when the exchange refused to confirm the requested leverage."""
    def __init__(self, message: str, cause: Optional[BaseException] = None):
        super().__init__(message)
        # keep cause so callers can diagnose root reason
        self.cause = cause


class _UnconfirmedMexcLeverage(RuntimeError):
    """The native setter returned without confirming the requested setting."""


def is_authentication_error(exc: BaseException) -> bool:
    """Classify private-API credential failures without venue-specific gaps."""
    non_authentication_types = tuple(
        exception_type
        for exception_type in (
            getattr(ccxt, "RateLimitExceeded", None),
        )
        if isinstance(exception_type, type)
    )
    if non_authentication_types and isinstance(exc, non_authentication_types):
        return False
    authentication_types = tuple(
        exception_type
        for exception_type in (
            getattr(ccxt, "AuthenticationError", None),
            getattr(ccxt, "PermissionDenied", None),
            getattr(ccxt, "AccountSuspended", None),
        )
        if isinstance(exception_type, type)
    )
    if authentication_types and isinstance(exc, authentication_types):
        return True
    # Transport exceptions may echo request headers containing an API-key
    # label. That label is not an authentication rejection by the venue.
    if isinstance(exc, ccxt.NetworkError):
        return False
    message = str(exc).lower()
    return any(marker in message for marker in (
        "api key",
        "api-key",
        "apikey",
        "authentication",
        "invalid api",
        "invalid signature",
        "permission denied",
        "unauthorized",
        "forbidden",
        "passphrase",
        "status code 401",
        "status code 403",
        "http 401",
        "http 403",
    ))


def _admin_setting_already_applied(exc: BaseException) -> bool:
    """Recognize only explicit idempotent admin-setting responses."""
    message = str(exc).lower()
    return any(marker in message for marker in (
        "already set",
        "already configured",
        "already in effect",
        "not modified",
        "same leverage",
        "same margin mode",
    ))


# defer-import of silent_log because it lives in bot_utils
def _silent(ctx: str, exc: BaseException) -> None:
    try:
        from bot_utils.silent_log import silent_log
        interval = (
            300.0
            if ctx in {"publish_clock_offset", "resync_time_difference"}
            else 60.0
        )
        silent_log(ctx, exc, interval=interval)
    except Exception:
        pass


def _log_event(msg: str, level: str = "INFO") -> None:
    try:
        from core.logger import log_event
        log_event(msg, level)
    except Exception:
        pass


_MARGIN_PRECHECK_NOTED = set()
_MARGIN_PRECHECK_LOCK = threading.Lock()


def _log_margin_precheck_once(ex, mode: str, exc_type: str) -> None:
    ex_id = (getattr(ex, "id", None) or getattr(ex, "name", None)
             or ex.__class__.__name__)
    key = (str(ex_id).lower(), str(mode).lower(), exc_type)
    with _MARGIN_PRECHECK_LOCK:
        if key in _MARGIN_PRECHECK_NOTED:
            return
        _MARGIN_PRECHECK_NOTED.add(key)
    _log_event(
        f"[exchange] margin-mode precheck unavailable on {ex_id} "
        f"({mode}, {exc_type}); using per-order marginMode/leverage params",
        "INFO",
    )


#  Version marker 
# Emits a one-line import log only when TRADINGBOT_DEBUG_IMPORTS is enabled.
# Normal startup logs stay quiet; use this only for stale-path diagnostics.
if os.getenv("TRADINGBOT_DEBUG_IMPORTS", "").lower() in {"1", "true", "yes", "on"}:
    try:
        _log_event(f"exchange_config loaded from {__file__}", "INFO")
    except Exception:
        pass


def _get(*keys: str, default: str = "") -> str:
    for k in keys:
        v = os.getenv(k)
        if v is not None and v != "":
            return v
    return default


# Exchanges removed from support: their perps are USD/multi-collateral margined,
# which the bot's hardcoded {base}/USDT:USDT (USDT-linear) symbol scheme can't
# resolve. Reject at the single connection chokepoint so neither spot nor
# futures can be started against them.
_UNSUPPORTED_EXCHANGES = {"kraken", "coinbase"}


def _build_base_config(market_type: str = "spot") -> tuple:
    exchange_name = _get("EXCHANGE", default="bitget").lower()

    if exchange_name in _UNSUPPORTED_EXCHANGES:
        raise ConfigError(
            f"Exchange '{exchange_name}' is not supported: its perpetuals are "
            f"USD/multi-collateral margined, incompatible with this bot's "
            f"USDT-linear symbol scheme. Use a USDT-perp exchange "
            f"(bitget, binance, okx, bybit, kucoin, gateio, mexc)."
        )

    api_key    = _get("API_KEY",        "BITGET_API_KEY")
    api_secret = _get("API_SECRET",     "BITGET_SECRET")
    passphrase = _get("API_PASSPHRASE", "BITGET_PASSWORD")

    use_proxy  = _get("USE_PROXY", default="false").lower() == "true"
    proxy_host = _get("PROXY_HOST", default="127.0.0.1")
    proxy_port = _get("PROXY_PORT", default="10808")

    needs_passphrase = exchange_name in ("bitget", "okx", "kucoin")
    if needs_passphrase and not passphrase:
        raise ConfigError(
            f"Exchange '{exchange_name}' requires API_PASSPHRASE but none "
            f"is set in .env. Aborting startup."
        )
    if not api_key or not api_secret:
        _log_event(
            "[exchange] API_KEY/API_SECRET missing  bot will be "
            "read-only until credentials are provided.",
            "WARN",
        )

    # recvWindow / clock-skew handling (fixes MEXC error 700003
    # "Timestamp for this request is outside of the recvWindow",
    # surfaced as ccxt.InvalidNonce). Two complementary defenses, set at
    # the SINGLE choke-point so spot + futures + cross all inherit them:
    #  1. adjustForTimeDifference=True  CCXT fetches the exchange's
    #      server time on load_markets() and offsets every signed request,
    #      so a few seconds of local Windows clock drift no longer trips
    #      the signature timestamp check.
    #  2. recvWindow widened from CCXT's default 5000ms to 15000ms  a
    #      comfortable margin for round-trip latency + residual drift,
    #      well within MEXC's 60000ms ceiling.
    # Override per deployment via .env RECV_WINDOW_MS if ever needed.
    try:
        recv_window = int(_get("RECV_WINDOW_MS", default="15000"))
    except (TypeError, ValueError):
        recv_window = 15000

    config = {
        "apiKey":           api_key,
        "secret":           api_secret,
        "enableRateLimit":  True,
        "timeout":          30000,
        "options":          {
            "defaultType":             market_type,
            "adjustForTimeDifference": True,
            "recvWindow":              recv_window,
        },
    }

    if needs_passphrase and passphrase:
        config["password"] = passphrase

    if use_proxy:
        proxy_url = f"http://{proxy_host}:{proxy_port}"
        config["proxies"] = {"http": proxy_url, "https": proxy_url}

    return exchange_name, config


# The pinned context is immutable through its supported API and revalidated
# before reuse. Its trust profile does not include default/OS roots.
_SHARED_SSL_CTX = None
_SHARED_SSL_CTX_LOCK = threading.Lock()


def _get_shared_ssl_context():
    from config.native_tls_policy import create_context, validate_context
    global _SHARED_SSL_CTX
    with _SHARED_SSL_CTX_LOCK:
        if _SHARED_SSL_CTX is None:
            _SHARED_SSL_CTX = create_context()
        return validate_context(_SHARED_SSL_CTX)


def _apply_ssl_workaround(exchange):
    """Install pinned synchronous trust, or leave this exchange blocked."""
    from config.native_tls_policy import install_native_tls, block_native_tls
    try:
        return install_native_tls(exchange, _get_shared_ssl_context())
    except Exception:
        block_native_tls(exchange)
        raise


#  Clock-skew self-heal (atomic, global, region-independent) 
# adjustForTimeDifference (startup) + recvWindow (latency) REDUCE clock-skew
# rejections; this makes them SELF-HEALING. Every signed request in ccxt goes
# through ex.fetch2(); we wrap that ONE method so any timestamp/recvWindow
# rejection (MEXC 700003 / InvalidNonce / Binance-family -1021) triggers an
# in-process server-time resync and a single safe retry. Covers balance,
# tickers, positions, orders AND closes for all four bots with no per-call-site
# changes  the production-grade backstop for worldwide deployment behind proxies
# / GFW-blocked NTP / drifting OS clocks. A 700003 rejection happens at the API
# gateway BEFORE matching, so the request never filled  retrying is collision-free.

_TIME_RESYNC_LOCK = threading.Lock()
_LAST_TIME_RESYNC = {
    "mono": 0.0,
    "exchange_key": None,
    "offset_ms": None,
}
_TIME_RESYNC_MIN_INTERVAL = 2.0   # don't refetch server time more than every 2s
_CLOCK_OFFSET_MAX_AGE_SECONDS = 6.0 * 60.0 * 60.0
_CLOCK_REFRESH_TARGET_AGE_SECONDS = 60.0 * 60.0
_CLOCK_REFRESH_RETRY_SECONDS = 5.0 * 60.0
_EXCHANGE_EPOCH_MIN_MS = 946_684_800_000.0  # 2000-01-01 UTC
_EXCHANGE_EPOCH_MAX_MS = 16_725_225_600_000.0  # 2500-01-01 UTC


def _time_resync_exchange_key(ex) -> str:
    venue = (
        getattr(ex, "id", None)
        or getattr(ex, "name", None)
        or ex.__class__.__name__
    )
    return str(venue).strip().lower()


def _finite_time_difference(ex) -> float | None:
    try:
        options = getattr(ex, "options", None)
        raw = options.get("timeDifference") if isinstance(options, dict) else None
        if isinstance(raw, bool):
            return None
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def _finite_exchange_epoch_ms(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        epoch_ms = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        not math.isfinite(epoch_ms)
        or not _EXCHANGE_EPOCH_MIN_MS <= epoch_ms < _EXCHANGE_EPOCH_MAX_MS
    ):
        return None
    return epoch_ms


def _publish_clock_offset_ms(offset_ms: float) -> None:
    from core.clock import set_exchange_offset_ms

    if isinstance(offset_ms, bool):
        raise ValueError("exchange clock offset must be numeric")
    try:
        normalized_offset = float(offset_ms)
        exchange_epoch_ms = time.time() * 1000.0 + normalized_offset
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("exchange clock offset is invalid") from exc
    if (
        not math.isfinite(normalized_offset)
        or _finite_exchange_epoch_ms(exchange_epoch_ms) is None
    ):
        raise ValueError("exchange clock epoch is outside the millisecond contract")
    set_exchange_offset_ms(normalized_offset)
    if abs(normalized_offset) >= _CLOCK_DRIFT_WARN_MS:
        _log_event(
            f"[exchange] local clock differs from server by "
            f"{normalized_offset / 1000.0:+.1f}s  using exchange time as truth "
            f"(self-healing; no action needed)", "WARN")


def is_clock_skew_error(exc: BaseException) -> bool:
    """True if the error is a signing-timestamp / recvWindow problem a
    server-time resync can fix  independent of region or OS clock."""
    try:
        # Pinned CCXT makes this explicit exchange rejection a NetworkError
        # subtype. Classify it before generic transport errors.
        if isinstance(exc, ccxt.InvalidNonce):
            return True
    except Exception:
        pass
    # Transport errors can contain the signed request URL, including
    # recvWindow. They do not prove the exchange rejected the request: retrying
    # a POST here could duplicate an already accepted order.
    if isinstance(exc, ccxt.NetworkError):
        return False
    s = str(exc).lower()
    return ("700003" in s
            or "recvwindow" in s
            or "outside of the recv" in s
            or "-1021" in s
            or ("timestamp" in s and ("ahead" in s or "outside" in s
                                       or "invalid" in s or "recv" in s)))


def resync_time_difference(ex) -> bool:
    """Refresh ccxt's cached server-time offset (options['timeDifference']) so
    the NEXT signed request is timestamped against the exchange clock. Throttled
    + locked so a burst of concurrent skew errors triggers at most one
    fetch_time. Returns True when a fresh offset is in effect."""
    now = time.monotonic()
    exchange_key = _time_resync_exchange_key(ex)
    with _TIME_RESYNC_LOCK:
        if (
            now - _LAST_TIME_RESYNC["mono"] < _TIME_RESYNC_MIN_INTERVAL
            and _LAST_TIME_RESYNC.get("exchange_key") == exchange_key
        ):
            # CCXT stores timeDifference per client. Apply the venue's recent
            # offset to this sibling client before allowing its signed retry.
            cached_offset = _LAST_TIME_RESYNC.get("offset_ms")
            try:
                cached_offset = float(cached_offset)
                options = getattr(ex, "options", None)
                if not math.isfinite(cached_offset) or not isinstance(
                    options, dict
                ):
                    raise ValueError("invalid cached exchange clock offset")
                # CCXT signs the nonce as text. An integral millisecond
                # offset must keep it an integer, as after a native time read.
                options["timeDifference"] = (
                    -int(cached_offset) if cached_offset.is_integer() else -cached_offset
                )
                _publish_clock_offset_ms(cached_offset)
                return True
            except (TypeError, ValueError, OverflowError):
                pass
        try:
            reservation = try_consume_api_call(
                "exchange_clock_resync_fetch_time",
                critical=True,
                return_reservation=True,
            )
            if not reservation:
                return False
            ex._in_time_resync = True
            try:
                ex.load_time_difference()  # sets ex.options['timeDifference']
                time_difference = _finite_time_difference(ex)
                if time_difference is None:
                    raise ValueError(
                        "exchange time resync returned no finite offset"
                    )
                offset_ms = -time_difference
                if _finite_exchange_epoch_ms(
                    time.time() * 1000.0 + offset_ms
                ) is None:
                    raise ValueError(
                        "exchange time resync returned an invalid epoch"
                    )
            except Exception:
                if isinstance(reservation, ApiCallReservation):
                    record_api_error(
                        "exchange_clock_resync_fetch_time",
                        reservation,
                    )
                raise
            _publish_clock_offset_ms(offset_ms)
            _LAST_TIME_RESYNC["mono"] = now
            _LAST_TIME_RESYNC["exchange_key"] = exchange_key
            _LAST_TIME_RESYNC["offset_ms"] = offset_ms
            _log_event(
                "[exchange] clock-skew self-heal: resynced server-time offset "
                f"(timeDifference={ex.options.get('timeDifference')}ms)", "INFO")
            return True
        except Exception as e:
            _silent("resync_time_difference", e)
            return False
        finally:
            try:
                ex._in_time_resync = False
            except Exception:
                pass


def _maybe_refresh_exchange_clock(ex) -> None:
    """Refresh a stale process clock anchor without blocking regular traffic."""
    if (
        not getattr(ex, "_clock_periodic_refresh_enabled", False)
        or getattr(ex, "_in_time_resync", False)
    ):
        return
    try:
        from core.clock import get_offset_age_seconds

        age_seconds = get_offset_age_seconds()
        if age_seconds is not None:
            age_seconds = float(age_seconds)
            if (
                math.isfinite(age_seconds)
                and 0.0 <= age_seconds <= _CLOCK_REFRESH_TARGET_AGE_SECONDS
            ):
                return
        now = time.monotonic()
        last_attempt = float(
            getattr(ex, "_last_clock_refresh_attempt_mono", 0.0) or 0.0
        )
        if (
            last_attempt > 0.0
            and now - last_attempt < _CLOCK_REFRESH_RETRY_SECONDS
        ):
            return
        ex._last_clock_refresh_attempt_mono = now
    except Exception as exc:
        _silent("periodic_clock_refresh_check", exc)
        return
    try:
        resync_time_difference(ex)
    except Exception as exc:
        _silent("resync_time_difference", exc)


def refresh_exchange_clock(ex) -> None:
    """Maintain the time anchor from an existing maintenance worker.

    Thread-local clients refresh their own clone. No heartbeat or strategy
    thread needs to perform network I/O merely to keep its clock healthy.
    """
    try:
        refresh = getattr(ex, "refresh_exchange_clock", None)
        if callable(refresh):
            refresh()
        else:
            _maybe_refresh_exchange_clock(ex)
    except Exception as exc:
        _silent("periodic_clock_refresh_check", exc)


def enable_single_rpc_source_mode(ex):
    """Opt an isolated source client into one pre-budgeted RPC per fetch2.

    The original installed wrapper must already expose this mode. This helper
    performs no network call; explicit clock maintenance remains independent.
    """
    if (getattr(ex, "_nonce_selfheal_installed", False) is not True
            or type(getattr(ex, "_nonce_selfheal_single_rpc", None)) is not bool):
        raise ValueError("original single-RPC-capable nonce wrapper required")
    ex._nonce_selfheal_single_rpc = True
    return ex


def _install_nonce_selfheal(ex):
    """Wrap ex.fetch2  the single path every signed request goes through  so a
    clock-skew rejection auto-resyncs and retries ONCE. Idempotent."""
    if getattr(ex, "_nonce_selfheal_installed", False):
        return ex
    orig_fetch2 = getattr(ex, "fetch2", None)
    if orig_fetch2 is None:
        return ex

    def _fetch2_selfheal(*args, **kwargs):
        # A dedicated, already budgeted worker leaf must issue exactly its
        # own RPC. Explicit budgeted clock maintenance remains a separate call.
        single_rpc = getattr(ex, "_nonce_selfheal_single_rpc", False)
        if type(single_rpc) is not bool:
            raise ValueError("native single-RPC mode must be boolean")
        if single_rpc:
            return orig_fetch2(*args, **kwargs)
        _maybe_refresh_exchange_clock(ex)
        try:
            return orig_fetch2(*args, **kwargs)
        except Exception as e:
            # Never self-heal the resync's own fetch_time (public, unsigned).
            if getattr(ex, "_in_time_resync", False):
                raise
            if is_clock_skew_error(e) and resync_time_difference(ex):
                try:
                    retry_reservation = try_consume_api_call(
                        "exchange_clock_signed_retry",
                        return_reservation=True,
                    )
                    retry_allowed = bool(retry_reservation)
                except Exception as budget_exc:
                    retry_reservation = None
                    _silent("clock_skew_retry_budget", budget_exc)
                    retry_allowed = False
                if retry_allowed:
                    try:
                        return orig_fetch2(*args, **kwargs)  # once, re-signed
                    except Exception:
                        if isinstance(
                            retry_reservation,
                            ApiCallReservation,
                        ):
                            try:
                                record_api_error(
                                    "exchange_clock_signed_retry",
                                    retry_reservation,
                                )
                            except Exception:
                                pass
                        raise
            raise

    ex._nonce_selfheal_single_rpc = False
    ex.fetch2 = _fetch2_selfheal
    ex._nonce_selfheal_installed = True
    return ex


# Warn when the local clock differs from the exchange by more than this (ms).
_CLOCK_DRIFT_WARN_MS = 3000.0


def _publish_clock_offset(ex) -> None:
    """Measure (exchange server  local) time and publish it to core.clock, so
    the bot's OWN timestamps / date logic use exchange-anchored time  not just
    the request-signing path. Best-effort: on failure the clock stays on its
    local fallback. WARNs on large drift (the bot self-heals; the user need not
    fix their OS clock)."""
    try:
        reservation = try_consume_api_call(
            "exchange_clock_fetch_time",
            return_reservation=True,
        )
        if not reservation:
            return
        try:
            try:
                request_started_monotonic = time.monotonic()
            except Exception:
                request_started_monotonic = None
            server_time = ex.fetch_time()
            try:
                received_monotonic = time.monotonic()
            except Exception:
                received_monotonic = None
            server_ms = _finite_exchange_epoch_ms(server_time)
            if server_ms is None:
                raise ValueError(
                    "exchange fetch_time returned no valid millisecond epoch"
                )
        except Exception:
            if isinstance(reservation, ApiCallReservation):
                record_api_error("exchange_clock_fetch_time", reservation)
            raise
    except Exception as e:
        _silent("publish_clock_offset", e)
        return
    try:
        offset_ms = server_ms - time.time() * 1000.0
        _publish_clock_offset_ms(offset_ms)
        try:
            from core.clock import publish_availability_upper_bound
            publish_availability_upper_bound(server_ms, request_started_monotonic, received_monotonic)
        except Exception as bound_exc:
            _silent("publish_availability_upper_bound", bound_exc)
    except Exception as e:
        _silent("publish_clock_offset", e)


def _finalize_connection(ex):
    """Single place that applies the SSL workaround + clock-skew self-heal to
    every exchange instance (spot + futures), and anchors the bot's wall clock
    to the exchange server time."""
    ex = _apply_ssl_workaround(ex)
    if type(getattr(ex, '_native_tls_profile', None)) is dict and ex._native_tls_profile.get('kind') == 'research_loopback_lab_tls_v1':
        from research_serving import bind_exchange
        ex = bind_exchange(ex)
    ex._clock_periodic_refresh_enabled = False
    ex = _install_nonce_selfheal(ex)
    try:
        _publish_clock_offset(ex)
    finally:
        ex._clock_periodic_refresh_enabled = True
    return ex


def _ccxt_exchange_class(exchange_name: str):
    """Keep configured venue labels while resolving CCXT's canonical class."""
    return resolve_ccxt_exchange(ccxt, exchange_name)


def get_exchange_connection():
    """Spot connection. Reads EXCHANGE from .env."""
    exchange_name, config = _build_base_config(market_type="spot")
    try:
        exchange_class = _ccxt_exchange_class(exchange_name)
    except AttributeError:
        raise ValueError(
            f"Unknown exchange '{exchange_name}'. Check EXCHANGE in .env"
        )
    return _finalize_connection(exchange_class(config))


# Unified "swap" for perpetuals across exchanges.
# - Bitget, OKX, Bybit, KuCoin, Gate, MEXC: "swap" universal
# - Binance: CCXT v4 accepts BOTH "future" and "swap" for USDT-M perpetuals
#   (defaultType="future" targets fapi.binance.com). We choose "swap" for
#   cross-exchange code consistency. If "swap" ever breaks on Binance,
#   switching back to "future" is a single-line change.
# Kraken & Coinbase are intentionally absent: their perps are USD/multi-
# collateral margined, which the bot's hardcoded {base}/USDT:USDT symbol
# scheme can't resolve. See _UNSUPPORTED_EXCHANGES.
_FUTURES_TYPE_MAP = {
    "bitget":   "swap",
    "binance":  "swap",   # both work; "swap" is universal
    "okx":      "swap",
    "bybit":    "swap",
    "kucoin":   "swap",
    "gateio":   "swap",
    "gate":     "swap",
    "mexc":     "swap",
}


def get_futures_exchange_connection():
    exchange_name = _get("EXCHANGE", default="bitget").lower()

    if exchange_name not in _FUTURES_TYPE_MAP:
        raise ValueError(
            f"Exchange '{exchange_name}' does not currently support futures "
            f"in this bot. Supported: {', '.join(_FUTURES_TYPE_MAP.keys())}"
        )

    market_type = _FUTURES_TYPE_MAP[exchange_name]
    _, config   = _build_base_config(market_type=market_type)

    config["options"]["defaultMarginMode"] = "isolated"
    if exchange_name == "bitget":
        config["options"]["productType"] = "USDT-FUTURES"

    try:
        exchange_class = _ccxt_exchange_class(exchange_name)
    except AttributeError:
        raise ValueError(f"Unknown exchange '{exchange_name}'")

    return _finalize_connection(exchange_class(config))


def get_public_futures_exchange_connection(exchange_name: str | None = None):
    """Unauthenticated public USDT-perpetual connection for research tools.

    Historical OHLCV and ticker snapshots are public market data.  Building
    them must therefore not depend on live-trading credentials or a Bitget
    passphrase.  Keep this separate from the authenticated runtime connection
    so order-capable callers retain the existing fail-closed configuration.
    """
    if exchange_name is None:
        exchange_name = _get("EXCHANGE", default="bitget")
    if not isinstance(exchange_name, str) or not exchange_name.strip():
        raise ValueError("Public futures exchange must be a non-empty name")
    exchange_name = exchange_name.strip().lower()
    if exchange_name not in _FUTURES_TYPE_MAP:
        raise ValueError(
            f"Exchange '{exchange_name}' does not currently support futures "
            f"in this bot. Supported: {', '.join(_FUTURES_TYPE_MAP.keys())}"
        )

    try:
        recv_window = int(_get("RECV_WINDOW_MS", default="15000"))
    except (TypeError, ValueError):
        recv_window = 15000
    config = {
        "enableRateLimit": True,
        "timeout": 30000,
        "options": {
            "defaultType": _FUTURES_TYPE_MAP[exchange_name],
            "adjustForTimeDifference": True,
            "recvWindow": recv_window,
        },
    }
    if exchange_name == "bitget":
        config["options"]["productType"] = "USDT-FUTURES"
    if _get("USE_PROXY", default="false").lower() == "true":
        proxy_url = (
            f"http://{_get('PROXY_HOST', default='127.0.0.1')}:"
            f"{_get('PROXY_PORT', default='10808')}"
        )
        config["proxies"] = {"http": proxy_url, "https": proxy_url}

    try:
        exchange_class = _ccxt_exchange_class(exchange_name)
    except AttributeError:
        raise ValueError(f"Unknown exchange '{exchange_name}'")
    return _finalize_connection(exchange_class(config))


def get_active_exchange_name() -> str:
    return _get("EXCHANGE", default="bitget").lower()


def supports_futures(exchange_name: str = None) -> bool:
    name = (exchange_name or get_active_exchange_name()).lower()
    return name in _FUTURES_TYPE_MAP


def supports(ex, capability: str) -> bool:
    try:
        h = getattr(ex, "has", {}) or {}
        return bool(h.get(capability, False))
    except AttributeError:
        return False
    except Exception as e:
        _log_event(f"[exchange_config] supports({capability}) error: {e}", "WARN")
        _silent(f"supports({capability})", e)
        return False


#  Leverage helpers 

def _valid_market_snapshot(markets) -> bool:
    return (
        isinstance(markets, dict)
        and bool(markets)
        and all(
            isinstance(symbol, str)
            and bool(symbol.strip())
            and isinstance(market, dict)
            for symbol, market in markets.items()
        )
    )


def _ensure_markets_loaded(ex) -> bool:
    """Ensure ex.markets is populated before leverage calls.

    set_leverage(symbol) needs the symbol to resolve via markets. If
    markets are empty (cold-start) all retry variants fail with the
    SAME underlying error.

    Returns True if markets ARE loaded (after our call), False if we
    couldn't load them.
    """
    try:
        markets = getattr(ex, "markets", None)
        if _valid_market_snapshot(markets):  # already loaded
            return True
        reservation = try_consume_api_call(
            "futures_leverage_load_markets",
            return_reservation=True,
        )
        if not reservation:
            return False
        try:
            ex.load_markets()
            loaded_markets = getattr(ex, "markets", None)
            if not _valid_market_snapshot(loaded_markets):
                raise ValueError(
                    "load_markets returned no populated market snapshot"
                )
        except Exception:
            if isinstance(reservation, ApiCallReservation):
                record_api_error(
                    "futures_leverage_load_markets",
                    reservation,
                )
            raise
        return True
    except Exception as e:
        _log_event(
            f"[exchange] load_markets() failed before leverage call: "
            f"{type(e).__name__}: {e}", "WARN"
        )
        _silent("load_markets_for_leverage", e)
        return False


def _is_rate_limited(err_str: str) -> bool:
    s = str(err_str).lower()
    try:
        from bot_utils.network_retry import is_rate_limited

        if is_rate_limited(RuntimeError(err_str)):
            return True
    except Exception:
        if (
            "too frequent" in s
            or "too many request" in s
            or "rate limit" in s
            or "ratelimit" in s
        ):
            return True
    # MEXC surfaces a rate-limited set_leverage as a spurious ArgumentsRequired
    # ("requires ... openType ... positionType")  proven transient; retry it.
    return "opentype" in s and "positiontype" in s


_ADMIN_LOCK = threading.Lock()
_ADMIN_LAST = [0.0]
_ADMIN_THROTTLE_MAX_BYTES = 128


def _parse_admin_min_gap(value) -> float:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.5
    return parsed if math.isfinite(parsed) and parsed >= 0.0 else 0.5


_ADMIN_MIN_GAP = _parse_admin_min_gap(
    os.getenv("ADMIN_CALL_MIN_GAP_SEC", "0.5")
)
_ADMIN_THROTTLE_RUNTIME = research_runtime_paths(PROJECT_ROOT)
_ADMIN_THROTTLE_FILE = os.path.join(
    str(_ADMIN_THROTTLE_RUNTIME.runtime_root)
    if _ADMIN_THROTTLE_RUNTIME is not None else tempfile.gettempdir(),
    "tradingbot_admin_throttle.lock",
)



_ADMIN_BUDGET_WAIT_SECONDS = 12.0
_ADMIN_WAIT_POLL_SECONDS = 0.05


def _admin_budget_endpoint(ex, symbol, endpoint):
    if getattr(ex, 'id', None) != 'mexc':
        return endpoint
    markets = getattr(ex, 'markets', None)
    market = markets.get(symbol) if type(markets) is dict else None
    if (type(market) is not dict or market.get('symbol') != symbol
            or market.get('swap') is not True or market.get('contract') is not True
            or market.get('spot') is not False):
        raise ValueError('known MEXC swap market required before admin request')
    return {'futures_set_leverage': 'mexc_contract_set_leverage',
        'futures_set_margin_mode': 'mexc_contract_set_margin_mode'}[endpoint]


def _admin_pause(shutdown_event, deadline, delay):
    started = time.monotonic()
    if type(started) not in (int, float) or not math.isfinite(started):
        raise RuntimeError('admin wait clock unavailable')
    if deadline is not None and (type(deadline) not in (int, float) or not math.isfinite(deadline)):
        raise ValueError('finite admin deadline required')
    end = started + max(0., delay)
    while True:
        if shutdown_event is not None and shutdown_event.is_set():
            raise RuntimeError('shutdown before admin request')
        now = time.monotonic()
        if type(now) not in (int, float) or not math.isfinite(now) or now < started:
            raise RuntimeError('admin wait clock unavailable')
        if deadline is not None and now >= deadline:
            raise TimeoutError('admin wait deadline exceeded')
        if now >= end:
            return
        pause = min(_ADMIN_WAIT_POLL_SECONDS, end - now)
        if deadline is not None:
            pause = min(pause, deadline - now)
        if shutdown_event is not None:
            shutdown_event.wait(pause)
        else:
            time.sleep(pause)


def _throttle_admin_bounded(shutdown_event, deadline):
    if deadline is None:
        deadline = time.monotonic() + _ADMIN_BUDGET_WAIT_SECONDS
    _admin_pause(shutdown_event, deadline, 0.)
    try:
        import portalocker
    except ImportError:
        portalocker = None
    if portalocker is not None:
        while True:
            _admin_pause(shutdown_event, deadline, 0.)
            try:
                with portalocker.Lock(_ADMIN_THROTTLE_FILE, mode='a+', timeout=0) as fh:
                    fh.seek(0)
                    try:
                        raw = fh.read(_ADMIN_THROTTLE_MAX_BYTES + 1)
                        if len(raw) > _ADMIN_THROTTLE_MAX_BYTES:
                            raise ValueError('admin throttle state exceeds size limit')
                        last = float((raw or '0').strip() or 0)
                        now = time.time()
                        if not math.isfinite(last) or last < 0. or last > now:
                            raise ValueError('admin throttle timestamp invalid')
                    except (TypeError, ValueError, OverflowError):
                        last = 0.; now = time.time()
                    _admin_pause(shutdown_event, deadline, max(0., _ADMIN_MIN_GAP-(now-last)))
                    fh.seek(0); fh.truncate(); fh.write(str(time.time())); fh.flush()
                return
            except portalocker.exceptions.LockException:
                _admin_pause(shutdown_event, deadline, _ADMIN_WAIT_POLL_SECONDS)
            except OSError:
                break  # Original file-unavailable fallback; SQL quota remains shared.
    while not _ADMIN_LOCK.acquire(blocking=False):
        _admin_pause(shutdown_event, deadline, _ADMIN_WAIT_POLL_SECONDS)
    try:
        _admin_pause(shutdown_event, deadline, max(0., _ADMIN_MIN_GAP-(time.monotonic()-_ADMIN_LAST[0])))
        _ADMIN_LAST[0] = time.monotonic()
    finally:
        _ADMIN_LOCK.release()


def _reserve_admin_call(ex, symbol, endpoint, *, shutdown_event=None, deadline=None):
    scoped = _admin_budget_endpoint(ex, symbol, endpoint)
    mexc = scoped != endpoint
    if (mexc or shutdown_event is not None) and deadline is None:
        deadline = time.monotonic() + _ADMIN_BUDGET_WAIT_SECONDS
    while True:
        _admin_pause(shutdown_event, deadline, 0.)
        if mexc:
            # Pace BEFORE reserving, so a waited slot is not held across the
            # account throttle. Both original setters share the SQL10/10scope.
            _throttle_admin(shutdown_event=shutdown_event, deadline=deadline)
        reservation = try_consume_api_call(scoped, return_reservation=True)
        if reservation:
            _admin_pause(shutdown_event, deadline, 0.)
            if not mexc:
                if shutdown_event is None and deadline is None:
                    _throttle_admin()
                else:
                    _throttle_admin(shutdown_event=shutdown_event, deadline=deadline)
                _admin_pause(shutdown_event, deadline, 0.)
            return reservation
        if not mexc or type(reservation) is not ApiCallReservation:
            return reservation
        # Genuine denied SQL/fallback reservations consume no request slot.
        # Recheck until this bounded window expires or shutdown interrupts.
        _admin_pause(shutdown_event, deadline, _ADMIN_WAIT_POLL_SECONDS)

def _throttle_admin(*, shutdown_event=None, deadline=None) -> None:
    """Account-wide min-spacing for setLeverage/setMarginMode. MEXC code 510
    rate-limits these per ACCOUNT, so all bot subprocesses must share one
    throttle  a cross-process file lock (portalocker) carrying the last-call
    wall-clock time. Falls back to a per-process lock if portalocker/file is
    unavailable."""
    if shutdown_event is not None or deadline is not None:
        return _throttle_admin_bounded(shutdown_event, deadline)
    import time as _t
    try:
        import portalocker
        with portalocker.Lock(_ADMIN_THROTTLE_FILE, mode="a+", timeout=15) as fh:
            fh.seek(0)
            try:
                raw = fh.read(_ADMIN_THROTTLE_MAX_BYTES + 1)
                if len(raw) > _ADMIN_THROTTLE_MAX_BYTES:
                    raise ValueError("admin throttle state exceeds size limit")
                last = float((raw or "0").strip() or 0)
                now = _t.time()
                if not math.isfinite(last) or last < 0.0 or last > now:
                    raise ValueError("admin throttle timestamp is invalid")
            except (TypeError, ValueError, OverflowError):
                last = 0.0
                now = _t.time()
            wait = _ADMIN_MIN_GAP - (now - last)
            if wait > 0:
                _t.sleep(wait)
            fh.seek(0)
            fh.truncate()
            fh.write(str(_t.time()))
            fh.flush()
        return
    except Exception:
        pass
    with _ADMIN_LOCK:
        wait = _ADMIN_MIN_GAP - (_t.monotonic() - _ADMIN_LAST[0])
        if wait > 0:
            _t.sleep(wait)
        _ADMIN_LAST[0] = _t.monotonic()


def _mexc_admin_acknowledged(response) -> bool:
    if type(response) is not dict or response.get("success") is not True:
        return False
    code = response.get("code")
    return (type(code) is int and code == 0) or (type(code) is str and code == "0")


def try_set_leverage(ex, leverage, symbol=None, direction=None,
                     margin_mode="isolated", *, shutdown_event=None,
                     deadline_monotonic=None,
                       ) -> Tuple[bool, Optional[BaseException]]:
    """Attempt to set leverage. Returns (success, last_exception).

    Returns the underlying exception so callers (must_set_leverage in
    particular) can attach it to their raised exception; safe_set_leverage
    wraps this for the simpler bool interface.

    MEXC (current ccxt) requires openType + positionType for setLeverage,
    else: "requires ... openType and positionType parameters".
      openType:     1 = isolated, 2 = cross
      positionType: 1 = long,     2 = short
    direction ("LONG"/"SHORT") selects positionType. We try the MEXC-style
    params first, then fall back to the older shapes for other exchanges.
    """
    if type(leverage) not in (int, float, str):
        return False, ValueError("leverage must be a positive finite number")
    try:
        leverage_value = float(
            leverage.strip() if type(leverage) is str else leverage
        )
    except (TypeError, ValueError, OverflowError):
        return False, ValueError("leverage must be a positive finite number")
    if not math.isfinite(leverage_value) or leverage_value <= 0.0:
        return False, ValueError("leverage must be a positive finite number")
    leverage = (
        int(leverage_value) if leverage_value.is_integer() else leverage_value
    )

    if type(margin_mode) is not str:
        return False, ValueError("margin_mode must be isolated or cross")
    margin_mode = margin_mode.strip().lower()
    if margin_mode not in {"isolated", "cross"}:
        return False, ValueError("margin_mode must be isolated or cross")

    if direction is not None:
        if type(direction) is not str:
            return False, ValueError("direction must be LONG, SHORT, or None")
        direction = direction.strip().upper()
        if direction not in {"LONG", "SHORT"}:
            return False, ValueError("direction must be LONG, SHORT, or None")

    if not supports(ex, "setLeverage"):
        msg = (f"setLeverage not supported on {type(ex).__name__}  "
               f"futures trading must be disabled")
        _log_event(f"[exchange] {msg}", "WARN")
        return False, NotImplementedError(msg)

    # Ensure markets first. A failed cold-load is not recoverable by cycling
    # through setLeverage parameter shapes and must not trigger more venue I/O.
    if not _ensure_markets_loaded(ex):
        return False, RuntimeError(
            "futures markets unavailable before set_leverage"
        )

    open_type = 2 if margin_mode == "cross" else 1
    pos_type = 2 if direction == "SHORT" else 1

    last_err: Optional[BaseException] = None
    # MEXC-style first (openType/positionType), then legacy fallbacks. When
    # direction is unknown we still try both positionType values so a hedge-
    # mode account gets leverage set on the correct side.
    attempts = [
        {"openType": open_type, "positionType": pos_type},
    ]
    if direction is None:
        # set both sides when we don't know the direction
        attempts.append({"openType": open_type, "positionType": 1})
        attempts.append({"openType": open_type, "positionType": 2})
    attempts += [
        {"mgnMode": margin_mode},
        {"marginCoin": "USDT"},
        {},
    ]
    import time as _time
    try:
        scoped_admin_endpoint = _admin_budget_endpoint(ex, symbol, 'futures_set_leverage')
        if deadline_monotonic is not None:
            _admin_pause(shutdown_event, deadline_monotonic, 0.)
    except Exception as error:
        return False, error
    admin_deadline = (_time.monotonic()+_ADMIN_BUDGET_WAIT_SECONDS
        if scoped_admin_endpoint != 'futures_set_leverage' or shutdown_event is not None else None)
    if deadline_monotonic is not None and (admin_deadline is None or deadline_monotonic < admin_deadline):
        admin_deadline = deadline_monotonic
    authentication_failed = False
    is_mexc = getattr(ex, "id", None) == "mexc"
    for params in attempts:
        # MEXC code 510 rate-limits bursty set_leverage during a multi-leg
        # rebalance  wait out the limit and retry the SAME (correct) param
        # shape rather than cycling to wrong ones (which amplifies the burst).
        for _retry in range(4):
            leverage_reservation = None
            request_issued = False
            try:
                try:
                    leverage_reservation = _reserve_admin_call(ex, symbol,
                        "futures_set_leverage", shutdown_event=shutdown_event,
                        deadline=admin_deadline)
                    if leverage_reservation and deadline_monotonic is not None:
                        _admin_pause(shutdown_event, admin_deadline, 0.)
                except Exception as budget_exc:
                    return False, budget_exc
                if not leverage_reservation:
                    return False, RuntimeError(
                        "futures set_leverage API budget exhausted"
                    )
                request_issued = True
                kwargs = {"params": params} if params else {}
                response = invoke_native_close_leaf(
                    'exchange.set_leverage', ex.set_leverage, (leverage, symbol), kwargs,
                )
                if is_mexc and not _mexc_admin_acknowledged(response):
                    raise _UnconfirmedMexcLeverage("MEXC leverage was not acknowledged")
                return True, None
            except Exception as e:
                last_err = e
                es = str(e).lower()
                if (
                    not is_authentication_error(e)
                    and _admin_setting_already_applied(e)
                ):
                    return True, None
                if (
                    request_issued
                    and isinstance(leverage_reservation, ApiCallReservation)
                ):
                    try:
                        record_api_error(
                            "futures_set_leverage", leverage_reservation
                        )
                    except Exception:
                        pass
                if isinstance(e, _UnconfirmedMexcLeverage):
                    return False, e
                if is_authentication_error(e):
                    authentication_failed = True
                    break
                if _is_rate_limited(es) and _retry < 3:
                    if admin_deadline is None and shutdown_event is None:
                        _time.sleep(1.0 * (2 ** _retry))
                    else:
                        try:
                            _admin_pause(shutdown_event, admin_deadline, 1.0 * (2 ** _retry))
                        except Exception as stopped:
                            return False, stopped
                    continue
                break
        if authentication_failed:
            break

    # Loud diagnostics  return last_err so the caller can include it in
    # their thrown exception's message.
    _log_event(
        f"[exchange] setLeverage({leverage}x, {symbol}) FAILED  "
        f"last error: {type(last_err).__name__}: {last_err}",
        "WARN",
    )
    try:
        from core.logger import log_struct
        log_struct(
            "leverage_set_failed",
            symbol=str(symbol), leverage=float(leverage),
            error=str(last_err)[:200],
        )
    except Exception:
        pass
    return False, last_err


def safe_set_leverage(ex, leverage, symbol=None, direction=None,
                      margin_mode="isolated", *, shutdown_event=None) -> bool:
    """Backwards-compat wrapper around try_set_leverage."""
    ok, _ = try_set_leverage(ex, leverage, symbol, direction, margin_mode,
        shutdown_event=shutdown_event)
    return ok


def must_set_leverage(ex, leverage, symbol=None, direction=None,
                      margin_mode="isolated", *, shutdown_event=None,
                      deadline_monotonic=None) -> None:
    """Raise LeverageNotSetError with the underlying cause attached.

    The raised exception includes the real exchange-side exception via the
    `cause` attribute (and in the message text), so debugging "why did
    leverage fail?" doesn't require log mining.
    """
    deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    ok, cause = try_set_leverage(ex, leverage, symbol, direction, margin_mode,
        shutdown_event=shutdown_event, **deadline_options)
    if not ok:
        cause_text = (f"{type(cause).__name__}: {cause}"
                       if cause is not None else "no exchange response")
        raise LeverageNotSetError(
            f"Could not confirm leverage={leverage}x for {symbol}. "
            f"Refusing to open position at default account leverage. "
            f"Cause: {cause_text}",
            cause=cause,
        )


def safe_set_margin_mode(ex, mode: str = "isolated", symbol=None,
                         leverage=None, direction=None, *, shutdown_event=None,
                         deadline_monotonic=None) -> bool:
    if type(leverage) not in (int, float, str):
        return False
    if type(leverage) is str:
        leverage = leverage.strip()
    try:
        leverage_value = float(leverage)
    except (TypeError, ValueError, OverflowError):
        return False
    if not math.isfinite(leverage_value) or leverage_value <= 0.0:
        return False

    if type(mode) is not str:
        return False
    mode = mode.strip().lower()
    if mode not in {"isolated", "cross"}:
        return False

    if direction is not None:
        if type(direction) is not str:
            return False
        direction = direction.strip().upper()
        if direction not in {"LONG", "SHORT"}:
            return False

    if not supports(ex, "setMarginMode"):
        return False
    try:
        lev_int = int(leverage)
    except (ValueError, TypeError):
        lev_int = leverage

    # ccxt mexc.set_margin_mode reads params['leverage'] (required) and
    # optionally params['direction'] ("long"/"short") to set positionType.
    # Build ONE correct params dict  no leverage-less fallback (that shape
    # raises ArgumentsRequired even after success).
    params = {"leverage": lev_int}
    if direction is not None:
        params["direction"] = "short" if direction == "SHORT" else "long"
    margin_reservation = None
    request_issued = False
    try:
        # MEXC acknowledges this POST with {success: true, code: 0}.
        # CCXT versions that feed that object into parse_leverage (a list
        # parser) raise KeyError AFTER a successful mutation. Read the native
        # acknowledgement directly; never resend to recover a parser failure.
        native_setter = None
        native_request = None
        if getattr(ex, "id", None) == "mexc":
            native_setter = getattr(
                ex, "contractPrivatePostPositionChangeLeverage", None
            )
            if callable(native_setter):
                markets = getattr(ex, "markets", None)
                market = markets.get(symbol) if isinstance(markets, dict) else None
                if (
                    not isinstance(market, dict)
                    or market.get("symbol") != symbol
                    or market.get("contract") is not True
                    or market.get("spot") is not False
                    or not _valid_exchange_symbol(market.get("id"))
                    or direction not in {"LONG", "SHORT"}
                    or not leverage_value.is_integer()
                ):
                    return False
                native_request = {
                    "symbol": market["id"],
                    "leverage": int(leverage_value),
                    "openType": 1 if mode == "isolated" else 2,
                    "positionType": 2 if direction == "SHORT" else 1,
                }
        margin_reservation = _reserve_admin_call(ex, symbol,
            "futures_set_margin_mode", shutdown_event=shutdown_event, deadline=deadline_monotonic)
        if not margin_reservation:
            return False
        if deadline_monotonic is not None:
            _admin_pause(shutdown_event, deadline_monotonic, 0.)
        request_issued = True
        if native_request is not None:
            response = invoke_native_close_leaf('exchange.contractPrivatePostPositionChangeLeverage', native_setter, (native_request,))
            if not _mexc_admin_acknowledged(response):
                raise RuntimeError("MEXC margin setting not acknowledged")
        else:
            invoke_native_close_leaf('exchange.set_margin_mode', ex.set_margin_mode, (mode, symbol), {'params': params})
        return True
    except Exception as e:
        msg = str(e).lower()
        # "already set" / "not modified"  effectively fine.
        if (
            native_request is None
            and not is_authentication_error(e)
            and _admin_setting_already_applied(e)
        ):
            return True
        if (
            request_issued
            and isinstance(margin_reservation, ApiCallReservation)
        ):
            try:
                record_api_error(
                    "futures_set_margin_mode", margin_reservation
                )
            except Exception:
                pass
        # MEXC 510 rate-limit here is expected under concurrent multi-leg opens
        # and harmless  the order carries marginMode+leverage itself, so the
        # position still opens. Skip silently; only log genuinely unexpected ones.
        if not _is_rate_limited(msg):
            if isinstance(e, KeyError):
                _log_margin_precheck_once(ex, mode, type(e).__name__)
            else:
                _log_event(
                    f"[exchange] margin-mode precheck unavailable for {symbol} "
                    f"({mode}, {type(e).__name__}); using per-order "
                    f"marginMode/leverage params",
                    "WARN",
                )
                _silent(f"set_margin_mode({mode})", e)
        return False


#  safe_fetch_* family: log failures via silent_log 

class FuturesScanFundingDeadlineExpired(TimeoutError):
    """Candidate public funding/OI data arrived too late for the FUTURES scan."""


def _check_candidate_funding_deadline(deadline_monotonic):
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise FuturesScanFundingDeadlineExpired("candidate funding/OI scan deadline expired")


def _safe_fetch_reservation(endpoint: str, *, critical: bool, _open_worker_binding=None,
                            _monitor_position_session=None, deadline_monotonic=None):
    try:
        if _open_worker_binding is not None:
            from bot_utils.futures_funding import _guard_open_funding_worker
            _guard_open_funding_worker(_open_worker_binding)
            return observe_native_close_call('service.try_consume_api_call', try_consume_api_call,
                (endpoint,), {'critical': critical, 'return_reservation': True})
        if _monitor_position_session is not None:
            return observe_native_close_call('service.try_consume_api_call', try_consume_api_call,
                (endpoint,), {'critical': critical, 'return_reservation': True})
        if deadline_monotonic is not None:
            return try_consume_api_call(
                endpoint, critical=critical, return_reservation=True,
                deadline_monotonic=deadline_monotonic,
            )
        return try_consume_api_call(
            endpoint,
            critical=critical,
            return_reservation=True,
        )
    except Exception as exc:
        _check_candidate_funding_deadline(deadline_monotonic)
        _silent(f"{endpoint} API budget", exc)
        return None


class SafeFetchBudgetUnavailable(RuntimeError):
    """Internal signal for callers that must not try a fallback endpoint."""


def _finite_api_number(value) -> float | None:
    if type(value) not in (int, float, str):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _valid_exchange_symbol(value) -> bool:
    return (
        type(value) is str
        and 1 <= len(value) <= 64
        and value == value.strip()
        and value.isascii()
        and value.isprintable()
        and " " not in value
    )


def binance_um_oi_history_applicable(ex) -> bool:
    """Only the pinned native UM class changes its strategy data route."""
    try:
        from bot_utils.funding_schedule import _native_receiver
        receiver, _local, _generation = _native_receiver(ex)
        return type(receiver) is ccxt.binanceusdm and ccxt.__version__ == '4.5.64'
    except Exception:
        return False


def safe_fetch_binance_oi_quote_history(ex, symbol: str, *, deadline_monotonic=None):
    """One history SDK invocation; reserve its two possible selfheal attempts.

    The 35s budget includes validation/admission. Native Requests timeout is
    retained; late returns fail policy, without claiming wire preemption.
    The returned selection is public strategy DATA, never native authority.
    """
    from core.clock import availability_time_interval_ms
    from bot_utils.funding_schedule import _native_receiver
    from trading.native_training_qualification import _origin
    from trading.oi_history_policy import (
        OI_HISTORY_ENDPOINT, OI_HISTORY_LIMIT, OI_HISTORY_WINDOW_MS,
        OI_HISTORY_DEADLINE_SECONDS, select_binance_oi_history,
    )
    from types import MethodType
    started = time.monotonic()
    deadline = started + OI_HISTORY_DEADLINE_SECONDS
    reservation = None
    retry_reservation = None
    try:
        _check_candidate_funding_deadline(deadline_monotonic)
        if not _valid_exchange_symbol(symbol) or not binance_um_oi_history_applicable(ex):
            return None
        receiver, local, generation = _native_receiver(ex)
        markets = vars(receiver).get('markets')
        market = markets.get(symbol) if type(markets) is dict else None
        if (type(market) is not dict or market.get('symbol') != symbol
                or market.get('swap') is not True or market.get('linear') is not True
                or market.get('quote') != 'USDT' or market.get('settle') != 'USDT'
                or not _valid_exchange_symbol(market.get('id'))):
            return None
        if not supports(receiver, 'fetchOpenInterestHistory'):
            return None
        timeout = vars(receiver).get('timeout')
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 30_000:
            return None
        before = availability_time_interval_ms()
        if (type(before) is not tuple or len(before) != 2
                or any(type(x) is not int for x in before)
                or not 0 < before[0] <= before[1]):
            return None
        # This is an existing-source check, not a substitute for actual raw
        # parser/transport/receipt provenance in the Native Raw6 consumer.
        compiled = {}
        original, _binding = _origin('ccxt.binance', 'binance.fetch_open_interest_history', compiled)
        actual = getattr(receiver, 'fetch_open_interest_history', None)
        if type(actual) is not MethodType or actual.__self__ is not receiver or actual.__func__ is not original:
            return None
        if time.monotonic() >= deadline:
            return None
        _check_candidate_funding_deadline(deadline_monotonic)
        reservation = (_safe_fetch_reservation(OI_HISTORY_ENDPOINT, critical=False)
                       if deadline_monotonic is None else
                       _safe_fetch_reservation(OI_HISTORY_ENDPOINT, critical=False,
                                               deadline_monotonic=deadline_monotonic))
        # SQL-outage process-local fallback is deliberately insufficient for
        # this endpoint's separate shared IP quota.
        if (type(reservation) is not ApiCallReservation or reservation.allowed is not True
                or type(reservation.row_id) is not int or reservation.row_id <= 0
                or reservation.ledger_endpoint != OI_HISTORY_ENDPOINT):
            return None
        # The existing nonce-selfheal may retry this public endpoint once.
        # Reserve both possible history attempts before I/O, even when only
        # one is used. Clock resync keeps its existing separate reservations.
        _check_candidate_funding_deadline(deadline_monotonic)
        retry_reservation = (_safe_fetch_reservation(OI_HISTORY_ENDPOINT, critical=False)
                             if deadline_monotonic is None else
                             _safe_fetch_reservation(OI_HISTORY_ENDPOINT, critical=False,
                                                     deadline_monotonic=deadline_monotonic))
        if (type(retry_reservation) is not ApiCallReservation or retry_reservation.allowed is not True
                or type(retry_reservation.row_id) is not int or retry_reservation.row_id <= 0
                or retry_reservation.row_id == reservation.row_id
                or retry_reservation.ledger_endpoint != OI_HISTORY_ENDPOINT):
            return None
        if time.monotonic() >= deadline:
            raise TimeoutError('OI history admission deadline')
        _check_candidate_funding_deadline(deadline_monotonic)
        read_started = time.monotonic()
        if deadline_monotonic is not None and read_started >= deadline_monotonic:
            raise FuturesScanFundingDeadlineExpired("candidate funding/OI scan deadline expired")
        rows = actual(symbol, '5m', since=before[0] - OI_HISTORY_WINDOW_MS,
            limit=OI_HISTORY_LIMIT, params={'endTime': before[0],
                                          'paginate': False,
                                          'maxRetriesOnFailure': 0})
        finished = time.monotonic()
        _check_candidate_funding_deadline(deadline_monotonic)
        after = availability_time_interval_ms()
        if not started <= finished < deadline:
            raise TimeoutError('OI history completion deadline')
        post_receiver, post_local, post_generation = _native_receiver(ex)
        current = getattr(receiver, 'fetch_open_interest_history', None)
        post_original, _post_binding = _origin('ccxt.binance', 'binance.fetch_open_interest_history', {})
        if (post_receiver is not receiver or post_local is not local
                or post_generation != generation or type(current) is not MethodType
                or current.__self__ is not receiver or current.__func__ is not original
                or post_original is not original
                or vars(receiver).get('markets') is not markets
                or markets.get(symbol) is not market):
            raise ValueError('OI history receiver/source changed')
        selection = select_binance_oi_history(rows, symbol=symbol,
            market_id=market['id'], before_utc=before, after_utc=after)
        if time.monotonic() >= deadline:
            raise TimeoutError('OI history validation deadline')
        _check_candidate_funding_deadline(deadline_monotonic)
        # Preserve the actual native/unified objects for a later genuine
        # source join. No first-availability timestamp is invented here.
        return {'rows': rows, 'selection': selection,
                'budget_started_monotonic': started,
                'read_started_monotonic': read_started,
                'read_finished_monotonic': finished,
                'history_SDK_invocations': 1, 'history_admission_slots': 2,
                'physical_http_hops_verified': False,
                'first_COMMIT_qualified': False, 'native_qualified': False}
    except FuturesScanFundingDeadlineExpired:
        raise
    except Exception as exc:
        error_options = (
            {} if deadline_monotonic is None
            else {"reservation_deadline_monotonic": deadline_monotonic}
        )
        for admitted in (reservation, retry_reservation):
            if type(admitted) is ApiCallReservation and admitted.row_id is not None:
                try:
                    record_api_error(OI_HISTORY_ENDPOINT, admitted, **error_options)
                except Exception:
                    pass
        _silent('safe_fetch_binance_oi_quote_history', exc)
        return None


def safe_fetch_open_interest(
    ex,
    symbol: str,
    *,
    endpoint: str = "safe_fetch_open_interest",
    critical: bool = False,
    deadline_monotonic=None,
):
    if not _valid_exchange_symbol(symbol):
        return None
    if not supports(ex, "fetchOpenInterest"):
        return None
    _check_candidate_funding_deadline(deadline_monotonic)
    reservation = (_safe_fetch_reservation(endpoint, critical=critical)
                   if deadline_monotonic is None else
                   _safe_fetch_reservation(endpoint, critical=critical,
                                           deadline_monotonic=deadline_monotonic))
    if not reservation:
        return None
    try:
        fetch_open_interest = ex.fetch_open_interest
        _check_candidate_funding_deadline(deadline_monotonic)
        open_interest = fetch_open_interest(symbol)
        if type(open_interest) is not dict:
            raise TypeError("fetch_open_interest returned no data object")
        if not explicit_trade_symbol_matches(open_interest, symbol):
            raise ValueError("fetch_open_interest returned a symbol mismatch")
        raw_value = dict.get(open_interest, "openInterestValue")
        info = dict.get(open_interest, "info")
        if raw_value is None and type(info) is dict:
            raw_value = dict.get(info, "openInterestValue")
        parsed_value = _finite_api_number(raw_value)
        if parsed_value is None or parsed_value < 0:
            raise ValueError("fetch_open_interest returned no valid USDT value")
        _check_candidate_funding_deadline(deadline_monotonic)
        return open_interest
    except FuturesScanFundingDeadlineExpired:
        raise
    except Exception as e:
        if isinstance(reservation, ApiCallReservation):
            try:
                error_options = (
                    {} if deadline_monotonic is None
                    else {"reservation_deadline_monotonic": deadline_monotonic}
                )
                record_api_error(endpoint, reservation, **error_options)
            except Exception:
                pass
        _silent(f"safe_fetch_open_interest({symbol})", e)
        return None


def safe_fetch_funding_rate(
    ex,
    symbol: str,
    *,
    endpoint: str = "safe_fetch_funding_rate",
    critical: bool = False,
    require_schedule: bool = False,
    schedule_deadline_seconds: float = 15.0,
    _open_worker_binding=None,
    deadline_monotonic=None,
):
    if type(require_schedule) is not bool:
        return None
    if not _valid_exchange_symbol(symbol):
        return None
    if not supports(ex, "fetchFundingRate"):
        return None
    if _open_worker_binding is not None:
        from bot_utils.futures_funding import _guard_open_funding_worker
        _guard_open_funding_worker(_open_worker_binding)
        if (ex is not _open_worker_binding[1].client or endpoint != 'estimate_funding_rate'
                or critical is not False or require_schedule is not True):
            raise ValueError('actual OPEN funding rate helper operands differ')
    if deadline_monotonic is not None and (require_schedule or _open_worker_binding is not None):
        raise ValueError('outer scan deadline applies only to candidate funding reads')
    schedule_state = None
    if require_schedule:
        try:
            from bot_utils.funding_schedule import (
                begin_public_funding_schedule, public_funding_rate_bindings,
            )
            before, deadline = begin_public_funding_schedule(schedule_deadline_seconds)
            bindings = (public_funding_rate_bindings(ex)
                        if getattr(ex, 'id', None) in ('binance', 'binanceusdm', 'bitget') else {})
            schedule_state = (before, deadline, bindings)
        except Exception:
            return None
    _check_candidate_funding_deadline(deadline_monotonic)
    if deadline_monotonic is not None:
        reservation = _safe_fetch_reservation(endpoint, critical=critical,
                                              deadline_monotonic=deadline_monotonic)
    elif _open_worker_binding is None:
        reservation = _safe_fetch_reservation(endpoint, critical=critical)
    else:
        reservation = _safe_fetch_reservation(endpoint, critical=critical,
            _open_worker_binding=_open_worker_binding)
    if not reservation:
        return None
    try:
        rate_function = (schedule_state[2]['targets']['rate'][1]
                         if schedule_state is not None and schedule_state[2] else ex.fetch_funding_rate)
        if schedule_state is not None and schedule_state[2].get('provider') == 'bitget_classic_current_funding_v1':
            from bot_utils.funding_schedule import read_bitget_public_funding_rate
            funding_rate = read_bitget_public_funding_rate(ex, symbol,
                rate_bindings=schedule_state[2], before=schedule_state[0], deadline=schedule_state[1],
                rate_admission=reservation, rate_endpoint=endpoint)
        else:
            if _open_worker_binding is not None:
                _guard_open_funding_worker(_open_worker_binding)
            if _open_worker_binding is not None:
                from trading.futrend_open_funding_native_origin import before_native_open_funding, after_native_open_funding
                native = before_native_open_funding(_open_worker_binding[0], _open_worker_binding[1], 'fetch_funding_rate', rate_function)
            if deadline_monotonic is None:
                funding_rate = invoke_native_close_leaf('exchange.fetch_funding_rate', rate_function, (symbol, ))
            else:
                def check_dispatch():
                    _check_candidate_funding_deadline(deadline_monotonic)
                funding_rate = invoke_native_close_leaf(
                    'exchange.fetch_funding_rate', rate_function, (symbol, ), before_native=check_dispatch,
                )
            if _open_worker_binding is not None:
                after_native_open_funding(_open_worker_binding[0], _open_worker_binding[1], 'fetch_funding_rate', rate_function, native)
            if _open_worker_binding is not None:
                _guard_open_funding_worker(_open_worker_binding)
        if type(funding_rate) is not dict:
            raise TypeError("fetch_funding_rate returned no data object")
        if not explicit_trade_symbol_matches(funding_rate, symbol):
            raise ValueError("fetch_funding_rate returned a symbol mismatch")
        if _finite_api_number(funding_rate.get("fundingRate")) is None:
            raise ValueError("fetch_funding_rate returned no valid rate")
        _check_candidate_funding_deadline(deadline_monotonic)
    except FuturesScanFundingDeadlineExpired:
        raise
    except Exception as e:
        if schedule_state is not None and schedule_state[2].get('provider') == 'bitget_classic_current_funding_v1':
            from bot_utils.funding_schedule import PublicFundingScheduleUnavailable
            if isinstance(e, PublicFundingScheduleUnavailable):
                _silent(f"public Bitget schedule({symbol})", e)
                return None
        if isinstance(reservation, ApiCallReservation):
            try:
                if _open_worker_binding is None:
                    error_options = (
                        {} if deadline_monotonic is None
                        else {"reservation_deadline_monotonic": deadline_monotonic}
                    )
                    record_api_error(endpoint, reservation, **error_options)
                else:
                    observe_native_close_call('service.record_api_error', record_api_error,
                        (endpoint, reservation), {})
            except Exception:
                pass
        _silent(f"safe_fetch_funding_rate({symbol})", e)
        return None
    if schedule_state is not None and schedule_state[2].get('provider') != 'bitget_classic_current_funding_v1':
        try:
            from bot_utils.funding_schedule import complete_public_funding_schedule
            before, deadline, bindings = schedule_state
            funding_rate = complete_public_funding_schedule(
                ex, symbol, funding_rate, before=before, deadline=deadline,
                rate_bindings=bindings,
            )
        except Exception as e:
            # The rate request succeeded. Only the supplemental reservation
            # owns its later error; never mark the original rate row failed.
            _silent(f"public funding schedule({symbol})", e)
            return None
    return funding_rate


def _fetch_positions_before_deadline(ex, args, deadline_monotonic):
    from bot_utils.funding_schedule import _native_receiver

    fetch_positions = ex.fetch_positions
    receiver, local, generation = _native_receiver(ex)
    remaining_ms = int((deadline_monotonic - time.monotonic()) * 1000)
    if remaining_ms <= 0:
        raise TimeoutError("position snapshot deadline expired before SDK dispatch")
    if local is None:
        # Raw clients can be shared with other callers. Keep their transport
        # settings intact and discard any response that misses the deadline.
        return invoke_native_close_leaf('exchange.fetch_positions', fetch_positions, args)
    if getattr(fetch_positions, '__self__', None) is not receiver:
        raise ValueError("position snapshot receiver changed before SDK dispatch")
    timeout = receiver.timeout
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("position snapshot receiver timeout unavailable")
    receiver.timeout = min(timeout, remaining_ms)
    try:
        result = invoke_native_close_leaf('exchange.fetch_positions', fetch_positions, args)
        current, current_local, current_generation = _native_receiver(ex)
        if current is not receiver or current_local is not local or current_generation != generation:
            raise ValueError("position snapshot receiver changed during SDK dispatch")
        return result
    finally:
        receiver.timeout = timeout


def safe_fetch_positions(
    ex,
    symbols=None,
    *,
    endpoint: str = "safe_fetch_positions",
    critical: bool = False,
    raise_on_budget_denied: bool = False,
    transient_retry: bool = False,
    raise_on_error: bool = False,
    shutdown_event=None,
    deadline_monotonic=None,
):
    if any(type(value) is not bool for value in (
        raise_on_budget_denied, transient_retry, raise_on_error,
    )):
        return None
    if deadline_monotonic is not None:
        try:
            if type(deadline_monotonic) not in (int, float) or not math.isfinite(deadline_monotonic):
                return None
        except OverflowError:
            return None
    expected_symbols = None
    if symbols is None:
        pass
    elif type(symbols) is str:
        if not _valid_exchange_symbol(symbols):
            return None
        expected_symbols = (symbols,)
    elif type(symbols) in (list, tuple):
        if not symbols:
            return []
        expected_symbols = tuple(symbols)
        if any(
            not _valid_exchange_symbol(symbol)
            for symbol in expected_symbols
        ):
            return None
    else:
        return None

    if not supports(ex, "fetchPositions"):
        return None
    monitor_session = None
    if _CLOSE.get() is not None:
        from trading.original_runtime_capture import monitor_row_session
        monitor_session = monitor_row_session()
        if monitor_session is not None and not monitor_session.replay_mode:
            if monitor_session.invocation.monitor_row_frame.roles['service.try_consume_api_call'] is None:
                monitor_session = None
    # Only idempotent position reads may opt into one extra transport attempt.
    # Each attempt consumes its own budget; rejected auth/schema/rate-limit
    # outcomes are never turned into a retry or an authoritative empty list.
    for attempt in range(2 if transient_retry else 1):
        if shutdown_event is not None and shutdown_event.is_set():
            if raise_on_error:
                raise RuntimeError("position snapshot cancelled by shutdown")
            return None
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            if raise_on_error:
                raise TimeoutError("position snapshot deadline expired before API admission")
            return None
        admission_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
        try:
            if monitor_session is None:
                reservation = _safe_fetch_reservation(endpoint, critical=critical, **admission_options)
            elif deadline_monotonic is None:
                reservation = _safe_fetch_reservation(
                    endpoint, critical=critical, _monitor_position_session=monitor_session,
                )
            else:
                reservation = observe_native_close_call('service.try_consume_api_call', try_consume_api_call,
                    (endpoint,), {'critical': critical, 'return_reservation': True, **admission_options})
        except FuturesScanFundingDeadlineExpired as exc:
            if raise_on_error:
                raise TimeoutError("position snapshot deadline expired during API admission") from exc
            return None
        if not reservation:
            if raise_on_budget_denied:
                raise SafeFetchBudgetUnavailable(endpoint)
            return None
        try:
            args = () if expected_symbols is None else (list(expected_symbols),)
            if deadline_monotonic is None:
                positions = invoke_native_close_leaf('exchange.fetch_positions', ex.fetch_positions, args)
            else:
                if time.monotonic() >= deadline_monotonic:
                    raise TimeoutError("position snapshot deadline expired after API admission")
                positions = _fetch_positions_before_deadline(ex, args, deadline_monotonic)
            if type(positions) not in (list, tuple):
                raise TypeError("fetch_positions returned no position list")
            if any(type(position) is not dict for position in positions):
                raise TypeError("fetch_positions returned a malformed position row")
            if expected_symbols is not None and any(
                not any(
                    explicit_trade_symbol_matches(position, expected_symbol)
                    for expected_symbol in expected_symbols
                )
                for position in positions
            ):
                raise ValueError(
                    "fetch_positions returned a position outside requested symbols"
                )
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError("position snapshot returned after its deadline")
            return positions
        except Exception as exc:
            if isinstance(reservation, ApiCallReservation):
                try:
                    if monitor_session is None:
                        record_api_error(endpoint, reservation)
                    else:
                        observe_native_close_call(
                            'service.record_api_error', record_api_error, (endpoint, reservation),
                        )
                except Exception:
                    pass
            if is_authentication_error(exc):
                raise
            if transient_retry and attempt == 0:
                from bot_utils.network_retry import is_transient_network

                if is_transient_network(exc):
                    delay = 0.5 if deadline_monotonic is None else min(0.5, deadline_monotonic - time.monotonic())
                    if delay <= 0.0:
                        if raise_on_error:
                            raise TimeoutError("position snapshot deadline expired before retry") from exc
                        return None
                    if shutdown_event is not None:
                        shutdown_event.wait(delay)
                    else:
                        time.sleep(delay)
                    continue
            if raise_on_error:
                raise
            scope = symbols if expected_symbols is not None else "all"
            owner = os.getenv("BOT_NAME", "UNKNOWN").upper()
            if owner not in {"SPOT", "TREND", "FUTURES", "CROSS", "FUTREND"}:
                owner = "UNKNOWN"
            _silent(f"{owner} {endpoint}({scope})", exc)
            return None



def safe_fetch_mexc_liquidation_mark(ex, symbol: str) -> tuple[float, float] | None:
    """Read the MEXC swap fair price and its monotonic protection deadline."""
    from bot_utils.funding_schedule import _native_receiver
    from core.clock import now_ms
    from core.constants import TICKER_STALE_MAX_SEC
    from trading.position_funding import _integer

    if not _valid_exchange_symbol(symbol):
        return None
    monitor_session = None
    if _CLOSE.get() is not None:
        from trading.original_runtime_capture import monitor_row_session
        monitor_session = monitor_row_session()
        if monitor_session is not None:
            if monitor_session.replay_mode and getattr(monitor_session, 'protective_monitor_replay', False) is not True:
                raise ValueError("Fair-Price monitor read requires its native continuation")
            if (not monitor_session.replay_mode
                    and 'scope_version' not in monitor_session.invocation.recorder.scope):
                monitor_session = None
    try:
        receiver, local, generation = _native_receiver(ex)
        if local is None or type(receiver) is not ccxt.mexc or ccxt.__version__ != "4.5.64":
            return None
        market = receiver.market(symbol)
        native_symbol = market.get("id")
        if (market.get("symbol") != symbol or market.get("swap") is not True
                or not _valid_exchange_symbol(native_symbol)
                or not native_symbol.replace("_", "").isalnum()):
            return None
        started = time.monotonic() if monitor_session is None else (
            observe_native_close_call('clock.monotonic_ns', time.monotonic_ns, ()) / 1_000_000_000
        )
        deadline = started + TICKER_STALE_MAX_SEC
        endpoint = "unpriced_liquidation_fair_price"
        budget_options = dict(critical=True, return_reservation=True, deadline_monotonic=deadline)
        reservation = (try_consume_api_call(endpoint, **budget_options) if monitor_session is None
            else observe_native_close_call('service.try_consume_api_call', try_consume_api_call,
                                           (endpoint,), budget_options))
        if not reservation:
            return None
    except Exception:
        return None

    try:
        # The dedicated route is unsigned. Use the SDK fetch without the
        # signed nonce-recovery wrapper so this reservation funds one request.
        current, current_local, current_generation = _native_receiver(ex)
        if current is not receiver or current_local is not local or current_generation != generation:
            raise ValueError("MEXC fair-price receiver changed before request")
        timeout = receiver.timeout
        reader_args = (
            "fair_price/{symbol}", ["contract", "public"], "GET",
            {"symbol": native_symbol, "maxRetriesOnFailure": 0},
        )
        reader_options = {"config": {"cost": 2}}

        def bound_timeout():
            if monitor_session is not None:
                actual, actual_local, actual_generation = _native_receiver(ex)
                if actual is not receiver or actual_local is not local or actual_generation != generation:
                    raise ValueError("MEXC fair-price receiver changed before dispatch")
            sampled_at = (monitor_session.fair_dispatch_clock()
                          if monitor_session is not None and monitor_session.replay_mode
                          else time.monotonic())
            remaining_ms = int((deadline - sampled_at) * 1_000)
            if remaining_ms <= 0:
                expiry = TimeoutError("MEXC fair-price request budget expired")
                expiry._fair_dispatch_sample = (sampled_at, deadline, timeout, None)
                raise expiry
            receiver.timeout = min(timeout, remaining_ms)
            return sampled_at, deadline, timeout, receiver.timeout

        try:
            if monitor_session is None:
                bound_timeout()
                reply = ccxt.mexc.fetch2(receiver, *reader_args, **reader_options)
            else:
                reader = ccxt.mexc.fetch2.__get__(receiver, type(receiver))
                reply = invoke_native_close_leaf(
                    'exchange.fetch_mexc_fair_price', reader, reader_args, reader_options,
                    before_native=bound_timeout,
                )
        finally:
            receiver.timeout = timeout
        if monitor_session is None:
            received_at = time.monotonic()
            received_ms = now_ms()
        else:
            received_at = observe_native_close_call(
                'clock.monotonic_ns', time.monotonic_ns, (),
            ) / 1_000_000_000
            received_ms = observe_native_close_call('clock.mexc_fair_price_now_ms', now_ms, ())
        current, current_local, current_generation = _native_receiver(ex)
        checked_at = time.monotonic() if monitor_session is None else observe_native_close_call(
            'clock.mexc_fair_price_final_monotonic', time.monotonic, (),
        )
        if (checked_at >= deadline or current is not receiver
                or current_local is not local or current_generation != generation):
            raise ValueError("MEXC fair-price request expired or changed receiver")
        data = reply.get("data") if type(reply) is dict else None
        if (type(data) is not dict or reply.get("success") is not True
                or _integer(reply.get("code")) != 0
                or type(data.get("symbol")) is not str or data["symbol"] != native_symbol):
            raise ValueError("MEXC fair-price response has the wrong status or market")
        timestamp = _integer(data.get("timestamp"), positive=True)
        mark = _finite_api_number(data.get("fairPrice"))
        age_seconds = (received_ms - timestamp) / 1_000
        if not 0 <= age_seconds < TICKER_STALE_MAX_SEC or mark is None or mark <= 0:
            raise ValueError("MEXC fair-price response is stale or invalid")
        valid_until = min(deadline, received_at + TICKER_STALE_MAX_SEC - age_seconds)
        return mark, valid_until
    except Exception as exc:
        if isinstance(reservation, ApiCallReservation):
            try:
                if monitor_session is None:
                    record_api_error(endpoint, reservation)
                else:
                    observe_native_close_call('service.record_api_error', record_api_error,
                                              (endpoint, reservation))
            except Exception:
                pass
        _silent(endpoint, exc)
        return None


def _normalise_client_order_id(value) -> str | None:
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError("client_order_id must be valid ASCII text")
    if not value:
        return None
    if (
        len(value) > 32
        or value != value.strip()
        or not value.isascii()
        or not value.isprintable()
    ):
        raise ValueError("client_order_id must be valid ASCII text")
    return value


def _normalise_order_exchange_name(value) -> str:
    if value is None or (type(value) is str and not value):
        value = get_active_exchange_name()
    if type(value) is not str:
        raise ValueError("exchange must identify a supported futures venue")
    normalized = value.strip().lower()
    if normalized not in _FUTURES_TYPE_MAP:
        raise ValueError("exchange must identify a supported futures venue")
    return normalized


def _normalise_order_margin_mode(value) -> str:
    if value is None:
        return "isolated"
    if type(value) is not str:
        raise ValueError("margin_mode must be isolated or cross")
    if not value:
        return "isolated"
    normalized = value.strip().lower()
    if normalized not in {"isolated", "cross"}:
        raise ValueError("margin_mode must be isolated or cross")
    return normalized


def _normalise_order_position_side(value) -> str | None:
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError("position_side must be LONG, SHORT, or None")
    if not value:
        return None
    normalized = value.strip().upper()
    if normalized not in {"LONG", "SHORT"}:
        raise ValueError("position_side must be LONG, SHORT, or None")
    return normalized


def _normalise_order_hedge_mode(value) -> bool:
    if value is None:
        return False
    if type(value) is not bool:
        raise ValueError("hedge_mode must be a boolean")
    return value


def _normalise_order_leverage(value) -> int | None:
    if value is None or type(value) not in (int, float, str):
        return None
    if type(value) is float and (
        not math.isfinite(value) or not value.is_integer()
    ):
        return None
    try:
        normalized = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return normalized if normalized > 0 else None


def reduce_only_params(ex_name: str = None, position_side: str = None,
                         margin_mode: str = "isolated",
                         leverage: int = None, hedge_mode: bool = False,
                         client_order_id: str = None) -> dict:
    """Build reduce-only params.

    ``margin_mode`` keeps cross-margin users out of isolated (vs a hardcoded
    OKX tdMode). ``leverage`` is included because MEXC isolated-margin close
    orders can require it (same family as setMarginMode/createSwapOrder);
    futures_bot_exits passes it and exchanges that ignore it are unaffected.
    ``hedge_mode`` mirrors entry_params: Binance one-way mode rejects a close
    carrying positionSide (-4061), so it is omitted there unless hedge_mode.
    ``client_order_id`` binds restart recovery to the same physical close;
    MEXC receives both the unified and venue-native aliases.
    """
    name = _normalise_order_exchange_name(ex_name)
    margin_mode = _normalise_order_margin_mode(margin_mode)
    position_side = _normalise_order_position_side(position_side)
    hedge_mode = _normalise_order_hedge_mode(hedge_mode)
    leverage = _normalise_order_leverage(leverage)
    client_order_id = _normalise_client_order_id(client_order_id)
    base = {"reduceOnly": True}
    if name == "okx":
        # tdMode: "isolated" or "cross"
        base["tdMode"] = margin_mode
    else:
        # Mirror entry_params: venues like MEXC/Bitget expect the close order
        # to carry the same margin mode as the entry. Binance one-way issues
        # are about positionSide, not marginMode.
        base["marginMode"] = margin_mode
    if position_side is not None and (name != "binance" or hedge_mode):
        # Binance hedge-mode expects UPPERCASE positionSide; others lowercase.
        if name == "binance":
            base["positionSide"] = position_side.upper()
        else:
            base["positionSide"] = position_side.lower()
    if leverage is not None:
        # MEXC wants leverage on isolated orders; harmless for others that
        # ignore unknown params.
        base["leverage"] = leverage
    if client_order_id is not None:
        base["clientOrderId"] = client_order_id
        if name == "mexc":
            base["externalOid"] = client_order_id
    return base


def entry_params(ex_name: str = None, position_side: str = None,
                 margin_mode: str = "isolated", leverage: int = None,
                 client_order_id: str = None, hedge_mode: bool = False) -> dict:
    """Build per-exchange entry-order params (mirror of reduce_only_params)."""
    name = _normalise_order_exchange_name(ex_name)
    margin_mode = _normalise_order_margin_mode(margin_mode)
    position_side = _normalise_order_position_side(position_side)
    hedge_mode = _normalise_order_hedge_mode(hedge_mode)
    leverage = _normalise_order_leverage(leverage)
    client_order_id = _normalise_client_order_id(client_order_id)
    base: dict = {}
    if name == "okx":
        base["tdMode"] = margin_mode
    else:
        base["marginMode"] = margin_mode
    if position_side is not None and (name != "binance" or hedge_mode):
        if name == "binance":
            base["positionSide"] = position_side.upper()
        else:
            base["positionSide"] = position_side.lower()
    if leverage is not None:
        base["leverage"] = leverage
    if client_order_id is not None:
        base["clientOrderId"] = client_order_id
        if name == "mexc":
            # MEXC contract endpoints expose this field as ``externalOid``.
            # Keep the unified alias too so CCXT and venue-native recovery can
            # both identify the same intent after a lost response.
            base["externalOid"] = client_order_id
    return base


#  Precision-safe amount with fallback chain 

# Default fallback step when nothing better is available  8 decimals
# is BTC's lot size, far stricter than any major asset's actual step.
_DEFAULT_PRECISION_STEP = Decimal("0.00000001")


def _finite_precision_float(value: Decimal) -> float:
    out = float(value)
    if not math.isfinite(out):
        raise ValueError("amount precision exceeds finite float range")
    return out


def _native_amount_min_metadata(mkt: dict) -> object:
    limits = mkt.get("limits")
    if type(limits) is not dict:
        return None
    amount_limits = limits.get("amount")
    if type(amount_limits) is not dict:
        return None
    return amount_limits.get("min")


def _markets_precision_step(ex, symbol: str) -> Optional[Decimal]:
    """Extract amount-precision step from ex.markets metadata, if available."""
    try:
        markets = getattr(ex, "markets", None)
        if type(markets) is not dict or not markets:
            return None
        mkt = markets.get(symbol)
        if type(mkt) is not dict:
            return None
        precision = mkt.get("precision")
        if precision is not None and type(precision) is not dict:
            return None
        prec = (precision or {}).get("amount")
        if prec is None:
            # Try limits.amount.min as a step proxy
            mn = _native_amount_min_metadata(mkt)
            if mn is None:
                return None
            if type(mn) not in (int, float, str, Decimal):
                return None
            try:
                return Decimal(str(mn))
            except Exception:
                return None
        if type(prec) not in (int, float, str, Decimal):
            return None
        try:
            pf = float(prec)
        except (TypeError, ValueError):
            return None
        try:
            if getattr(ex, "precisionMode", None) == ccxt.TICK_SIZE:
                return Decimal(str(prec))
        except Exception:
            pass
        try:
            mn = _native_amount_min_metadata(mkt)
            if (
                type(mn) in (int, float, str, Decimal)
                and Decimal(str(mn)) >= 1
                and pf >= 1
            ):
                return Decimal(str(prec))
        except Exception:
            pass
        # CCXT precision can be either:
        #  (a) an INTEGER number of decimal places (0, 1, 2, , 8) 
        #       step = 10**-N. pf=0 means "round to whole units".
        #  (b) a Decimal-like step (0.001, 0.1, )  but never both.
        if pf >= 0 and pf == int(pf):
            return Decimal(10) ** -int(pf)
        if pf > 0:
            return Decimal(str(pf))
        return None
    except Exception:
        return None


def _market_amount_min(ex, symbol: str) -> Optional[Decimal]:
    try:
        markets = getattr(ex, "markets", None)
        if type(markets) is not dict or not markets:
            return None
        mkt = markets.get(symbol)
        if type(mkt) is not dict:
            return None
        mn = _native_amount_min_metadata(mkt)
        if mn is None:
            return None
        if type(mn) not in (int, float, str, Decimal):
            return None
        out = Decimal(str(mn))
        return out if out > 0 else None
    except Exception:
        return None


def safe_amount_to_precision(ex, symbol: str, amount: float) -> float:
    """Round amount to exchange-acceptable precision.

    Steps through a Decimal-based fallback chain so the result is always
    quantized to some sensible precision  never the raw 17-decimal float that
    the exchange would reject.

    Resolution order:
      1. ex.amount_to_precision (CCXT native)
      2. ex.markets[symbol].precision.amount  Decimal step
      3. ex.markets[symbol].limits.amount.min  Decimal step
      4. Final fallback: 8-decimal Decimal quantize

    NEVER returns the unmodified raw float.
    """
    if not _valid_exchange_symbol(symbol):
        return 0.0
    if type(amount) not in (int, float, str, Decimal):
        return 0.0

    try:
        amt_dec = Decimal(str(amount))
    except (TypeError, ValueError, ArithmeticError):
        return 0.0
    if not amt_dec.is_finite() or amt_dec <= 0:
        return 0.0

    min_amt = None
    try:
        min_amt = _market_amount_min(ex, symbol)
        if min_amt is not None and amt_dec < min_amt:
            return 0.0
    except Exception:
        pass

    # Step 1: native CCXT
    try:
        native = invoke_native_close_leaf('exchange.amount_to_precision', ex.amount_to_precision, (symbol, amount, ))
        if type(native) not in (int, float, str, Decimal):
            raise ValueError("native amount precision returned invalid type")
        native_dec = Decimal(str(native))
        if not native_dec.is_finite() or native_dec < 0:
            raise ValueError("native amount precision is invalid")
        if native_dec > amt_dec:
            raise ValueError("native amount precision amplified the amount")
        if min_amt is not None and native_dec < min_amt:
            return 0.0
        return _finite_precision_float(native_dec)
    except Exception as e1:
        _silent(f"amount_to_precision({symbol}, {amount})", e1)

    # Step 2/3: Decimal-based via market metadata
    try:
        step = _markets_precision_step(ex, symbol)
        if step is None or step <= 0:
            step = _DEFAULT_PRECISION_STEP
        rounded = (amt_dec / step).to_integral_value(rounding=ROUND_DOWN) * step
        if min_amt is not None and rounded < min_amt:
            return 0.0
        # Belt-and-suspenders: stringify and re-parse to drop any
        # exponential-notation drift before float-cast.
        return _finite_precision_float(rounded.normalize())
    except Exception as e2:
        _silent(f"amount_to_precision_fallback({symbol}, {amount})", e2)

    # Step 4: last-resort quantize at 8 decimals  at least it's bounded
    try:
        rounded = Decimal(str(amount)).quantize(
            _DEFAULT_PRECISION_STEP, rounding=ROUND_DOWN)
        if min_amt is not None and rounded < min_amt:
            return 0.0
        return _finite_precision_float(rounded)
    except Exception as e3:
        _silent(f"amount_to_precision_lastresort({symbol}, {amount})", e3)

    # If we got here, even Decimal can't handle the input  return 0
    # so the caller's > 0 check rejects the order rather than firing
    # garbage at the exchange.
    return 0.0


def get_spot_exchange_connection():
    """Spot connection to the user's configured exchange (reads EXCHANGE from
    .env  MEXC, Bitget, Binance, ). Exchange-agnostic."""
    return get_exchange_connection()


def get_public_spot_exchange_connection():
    """Build a credential-free SPOT exchange for isolated SIM research."""
    name = get_active_exchange_name()
    if name in _UNSUPPORTED_EXCHANGES:
        raise ConfigError(f"Unsupported spot exchange '{name}'")
    config = {
        "enableRateLimit": True,
        "timeout": 30000,
        "requests_trust_env": False,
        "has": {"fetchCurrencies": False},
        "options": {
            "defaultType": "spot",
            "fetchCurrencies": False,
            "fetchMarkets": {"types": ["spot"]},
        },
    }
    if _get("USE_PROXY", default="false").lower() == "true":
        host = _get("PROXY_HOST", default="127.0.0.1")
        port = _get("PROXY_PORT", default="10808")
        proxy = f"http://{host}:{port}"
        config["proxies"] = {"http": proxy, "https": proxy}
    exchange = _ccxt_exchange_class(name)(config)
    try:
        return _finalize_connection(exchange)
    except BaseException as primary:
        try:
            result = exchange.close()
            if result is not None and result is not True:
                primary.add_note("Public spot exchange close remained unconfirmed")
        except BaseException as close_error:
            primary.add_note("Public spot exchange close failed: " + type(close_error).__name__)
        raise


# DEPRECATED alias: the name implies Bitget but returns the configured venue.
# Kept as a safety net for external scripts; new code uses
# get_spot_exchange_connection.
get_bitget_connection = get_spot_exchange_connection


def get_futrend_policy_setup_scope():
    """Configured credential-domain DATA; connected host must independently match.

    Reads the same selected venue/key as the original futures factory, without
    constructing a client, making a request or claiming native account identity.
    """
    import hashlib
    venue = _get('EXCHANGE', default='bitget')
    key = _get('API_KEY', 'BITGET_API_KEY')
    if type(venue) is not str or not 0 < len(venue) <= 32:
        raise ValueError('configured venue unavailable')
    selected = venue.lower()
    if selected not in _FUTURES_TYPE_MAP:
        raise ValueError('configured futures venue unsupported')
    # Original selector canonicalizes aliases (gateio -> gate). In pinned CCXT,
    # the class name equals describe()['id']; class.id itself is 'Exchange'.
    # Read only native class metadata, never instantiate or execute describe.
    exchange_class = _ccxt_exchange_class(selected)
    if type(exchange_class) is not type:
        raise ValueError('original futures class metadata required')
    venue, module = exchange_class.__name__, exchange_class.__module__
    if (type(venue) is not str or not 0 < len(venue) <= 32
            or venue != venue.strip() or any(ord(c) < 32 or ord(c) == 127 for c in venue)
            or type(module) is not str or module != 'ccxt.' + venue
            or type(key) is not str or not 0 < len(key) <= 4096
            or key != key.strip() or any(ord(c) < 32 or ord(c) == 127 for c in key)):
        raise ValueError('configured credential domain unavailable')
    return dict(bot='FUTREND', mode='LIVE', venue=venue,
        account_scope=hashlib.sha256((venue+'\0'+key).encode('utf8')).hexdigest())
