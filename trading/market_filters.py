"""
market_filters.py  Market-wide filters.

Provides BTC-trend / dump detection (fail-closed when BTC data is
unavailable), Fear & Greed sourcing with circuit breaker, market-regime
detection, spread/correlation checks, and the combined can_buy_now() gate.
"""

from __future__ import annotations

import math
import os
import threading
import time
import requests
from collections import OrderedDict
from collections.abc import Mapping
from contextlib import contextmanager, nullcontext
from trading.futures_market_observation import active_futures_market_capture
from typing import Optional
from dotenv import load_dotenv
from core.constants import (
    MARKET_FILTER_CACHE_TTL_SECONDS,
    MARKET_FILTER_STALE_GRACE_MAX_SECONDS,
    NONCRYPTO_BASES,
    STOCK_TOKEN_BASES,
)
from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.circuit_breaker import extract_valid_top_of_book
from bot_utils.order_utils import explicit_trade_symbol_matches
from bot_utils.safe_numeric import safe_positive_float
from news.http_limits import read_bounded_json_response

load_dotenv()


#  Proxy config
_USE_PROXY = os.getenv("USE_PROXY", "false").lower() == "true"
_PROXY_PORT = os.getenv("PROXY_PORT", "10808")
_HTTP_PROXIES = (
    {
        "http": f"http://127.0.0.1:{_PROXY_PORT}",
        "https": f"http://127.0.0.1:{_PROXY_PORT}",
    }
    if _USE_PROXY
    else None
)


def _http_get(url, timeout=15, **kwargs):
    from config.native_http_policy import get
    return get(url, timeout=timeout, proxies=_HTTP_PROXIES, **kwargs)


_FG_MAX_RESPONSE_BYTES = 512 * 1024


@contextmanager
def _market_filter_lock(lock, deadline_monotonic, timeout_message):
    from trading.original_persistence_receipts import receipt_admission_lock

    with receipt_admission_lock(lock, deadline_monotonic) as acquired:
        if not acquired:
            raise MarketRegimeDeadlineExpired(timeout_message)
        yield


def _fear_greed_circuit(deadline_monotonic):
    return _market_filter_lock(_FG_CIRCUIT_LOCK, deadline_monotonic,
                               "Fear & Greed circuit wait exceeded scan deadline")


def _fear_greed_remaining(deadline_monotonic):
    if deadline_monotonic is None:
        return None
    remaining = deadline_monotonic - time.monotonic()
    if remaining <= 0:
        raise MarketRegimeDeadlineExpired("Fear & Greed scan deadline expired")
    return remaining


def _fetch_bounded_json(url: str, *, deadline_monotonic=None, **kwargs):
    response = None
    reader_closes = False
    remaining = _fear_greed_remaining(deadline_monotonic)
    if remaining is not None:
        kwargs["timeout"] = min(kwargs.get("timeout", 15), remaining)
    try:
        response = _http_get(url, stream=True, **kwargs)
        _fear_greed_remaining(deadline_monotonic)
        checker = getattr(response, "raise_for_status", None)
        if not callable(checker):
            raise ValueError("response does not expose status validation")
        checker()
        reader_closes = (
            callable(getattr(response, "iter_content", None))
            or isinstance(getattr(response, "content", None), (bytes, bytearray))
            or callable(getattr(response, "json", None))
        )
        read_options = {}
        if deadline_monotonic is not None:
            def check_deadline():
                _fear_greed_remaining(deadline_monotonic)

            read_options["check_deadline"] = check_deadline
        result = read_bounded_json_response(
            response,
            max_bytes=_FG_MAX_RESPONSE_BYTES,
            **read_options,
        )
        _fear_greed_remaining(deadline_monotonic)
        return result
    except Exception:
        _fear_greed_remaining(deadline_monotonic)
        raise
    finally:
        closer = getattr(response, "close", None)
        if callable(closer) and not reader_closes:
            try:
                closer()
            except Exception:
                pass


def _normalized_fear_greed(value) -> Optional[int]:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(parsed):
        return None
    normalized = int(round(parsed))
    return normalized if 0 <= normalized <= 100 else None


def _filter_log(msg: str, level: str = "INFO") -> None:
    try:
        from core.logger import log_event

        log_event(msg, level)
    except Exception:
        print(msg, flush=True)


#  Bounded LRU Cache
_CACHE_MAXSIZE = 32
CACHE_TTL = MARKET_FILTER_CACHE_TTL_SECONDS


class _LRUCache:
    """Thread-safe bounded LRU cache."""

    def __init__(self, maxsize: int = 32):
        self._d = OrderedDict()
        self._max = maxsize
        self._lock = threading.Lock()

    def get(self, key, *, deadline_monotonic=None):
        with _market_filter_lock(self._lock, deadline_monotonic, "market cache read exceeded scan deadline"):
            if key not in self._d:
                return None
            self._d.move_to_end(key)
            return self._d[key]

    def set(self, key, value, *, deadline_monotonic=None) -> None:
        with _market_filter_lock(self._lock, deadline_monotonic, "market cache write exceeded scan deadline"):
            if key in self._d:
                self._d.move_to_end(key)
            self._d[key] = value
            while len(self._d) > self._max:
                self._d.popitem(last=False)

    def __contains__(self, key):
        with self._lock:
            return key in self._d


_lru = _LRUCache(maxsize=_CACHE_MAXSIZE)
_spread_cache = _LRUCache(maxsize=128)


def check_tradability(exchange, symbol_full: str) -> tuple[bool, str]:
    """Fast per-symbol tradability gate for concrete candidates.

    This is deliberately conservative for futures entries: skip tokenized
    stocks, commodities, forex/index products, inactive markets and symbols the
    venue does not expose. Crypto bases pass through to the strategy filters.
    """
    symbol = str(symbol_full or "").strip()
    base = symbol.split("/")[0].upper()
    if not base:
        return False, "invalid symbol"
    if base in STOCK_TOKEN_BASES or "STOCK" in base:
        return False, "tokenized stock skipped"
    if base in NONCRYPTO_BASES:
        return False, "non-crypto market skipped"
    try:
        markets = getattr(exchange, "markets", None)
        if not isinstance(markets, Mapping) or not markets:
            return False, "market metadata unavailable"
        if symbol in markets:
            market = markets.get(symbol) or {}
        else:
            return False, "market not available"
        if market.get("active") is False:
            return False, "market inactive"
    except Exception as exc:
        return False, f"market metadata error ({type(exc).__name__})"
    return True, ""


# Progressive backoff state per cache key
_STALE_BACKOFF: dict = {}
_STALE_BACKOFF_LOCK = threading.Lock()
_STALE_GRACE_BASE = 60  # initial grace seconds
_STALE_GRACE_MAX = MARKET_FILTER_STALE_GRACE_MAX_SECONDS
_CACHE_KEY_LOCKS = tuple(threading.RLock() for _ in range(_CACHE_MAXSIZE))


def _cache_key_lock(key: str):
    """Return the process-local single-flight lock for one cache key."""
    return _CACHE_KEY_LOCKS[hash(key) % len(_CACHE_KEY_LOCKS)]


class MarketRegimeDeadlineExpired(TimeoutError):
    """A market read ran out of its caller's absolute scan budget."""


def _cached(key: str, fetch_fn, *, deadline_monotonic=None, require_fresh=False):
    """Fetch with TTL cache and progressive stale-on-error grace period."""
    lock = _cache_key_lock(key)
    if deadline_monotonic is None:
        with lock:
            return _cached_locked(key, fetch_fn, require_fresh=require_fresh)
    acquired = False
    try:
        remaining = deadline_monotonic - time.monotonic()
        if remaining > 0:
            acquired = lock.acquire(timeout=min(remaining, threading.TIMEOUT_MAX))
        if not acquired or time.monotonic() >= deadline_monotonic:
            raise MarketRegimeDeadlineExpired("market regime cache wait exceeded scan deadline")
        return _cached_locked(key, fetch_fn, deadline_monotonic=deadline_monotonic, require_fresh=require_fresh)
    finally:
        if acquired:
            lock.release()


def _cached_locked(key: str, fetch_fn, *, deadline_monotonic=None, require_fresh=False):
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    entry = _lru.get(key, **options)
    now = time.monotonic()
    if deadline_monotonic is not None and now >= deadline_monotonic:
        raise MarketRegimeDeadlineExpired("market cache read exceeded scan deadline")
    try:
        expires = float(entry.get("expires", 0)) if entry else 0.0
    except Exception:
        expires = 0.0
    if (entry and math.isfinite(expires) and expires > now
            and not (require_fresh and entry.get("served_stale"))):
        return entry["value"]
    try:
        value = fetch_fn()
        fetched_at = time.monotonic()
        with _market_filter_lock(_STALE_BACKOFF_LOCK, deadline_monotonic,
                                 "market cache publication exceeded scan deadline"):
            _lru.set(
                key,
                {
                    "value": value,
                    "stale": value,
                    "expires": fetched_at + CACHE_TTL,
                    "stale_until": fetched_at + CACHE_TTL + _STALE_GRACE_MAX,
                },
                **options,
            )
            _STALE_BACKOFF.pop(key, None)
        return value
    except MarketRegimeDeadlineExpired:
        raise
    except Exception as fetch_error:
        now = time.monotonic()
        if deadline_monotonic is not None and now >= deadline_monotonic:
            raise MarketRegimeDeadlineExpired("market cache fallback exceeded scan deadline")
        if require_fresh:
            raise
        try:
            stale_until = float(entry.get("stale_until", 0)) if entry else 0.0
        except Exception:
            stale_until = 0.0
        if (
            entry
            and "stale" in entry
            and math.isfinite(stale_until)
            and stale_until > now
        ):
            with _market_filter_lock(_STALE_BACKOFF_LOCK, deadline_monotonic,
                                     "market cache fallback exceeded scan deadline"):
                now = time.monotonic()
                if now >= stale_until:
                    raise
                previous_grace = _STALE_BACKOFF.get(key, 0)
                grace = (
                    min(_STALE_GRACE_MAX, previous_grace * 2)
                    if previous_grace else _STALE_GRACE_BASE
                )
                actual_grace = min(float(grace), stale_until - now)
                publish_before = stale_until if deadline_monotonic is None else min(stale_until, deadline_monotonic)
                try:
                    _lru.set(
                        key,
                        {
                            "value": entry["stale"],
                            "stale": entry["stale"],
                            "expires": now + actual_grace,
                            "stale_until": stale_until,
                            "served_stale": True,
                        },
                        deadline_monotonic=publish_before,
                    )
                except MarketRegimeDeadlineExpired as exc:
                    if deadline_monotonic is None or time.monotonic() < deadline_monotonic:
                        raise fetch_error from exc
                    raise
                # Count only stale values actually published to the LRU.
                _STALE_BACKOFF.pop(key, None)
                while len(_STALE_BACKOFF) >= _CACHE_MAXSIZE:
                    _STALE_BACKOFF.pop(next(iter(_STALE_BACKOFF)))
                _STALE_BACKOFF[key] = grace
            from core.logger import log_event

            log_event(
                f"[cache] {key}: fetch failed, serving stale value for "
                f"up to {actual_grace:.0f}s (bounded progressive)",
                "WARN",
            )
            now = time.monotonic()
            if deadline_monotonic is not None and now >= deadline_monotonic:
                raise MarketRegimeDeadlineExpired("market cache fallback exceeded scan deadline")
            if now >= stale_until:
                raise
            return entry["stale"]
        raise


class _ExchangeCachedValue:
    """Cache payload retaining the exact exchange identity for its lifetime."""

    __slots__ = ("exchange", "value")

    def __init__(self, exchange, value):
        self.exchange = exchange
        self.value = value


def _cached_for_exchange(key: str, exchange, fetch_fn, *, deadline_monotonic=None, require_fresh=False):
    scoped_key = f"{key}@exchange:{id(exchange)}"
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    if require_fresh:
        options["require_fresh"] = True
    wrapped = _cached(
        scoped_key,
        lambda: _ExchangeCachedValue(exchange, fetch_fn()),
        **options,
    )
    if (
        isinstance(wrapped, _ExchangeCachedValue)
        and wrapped.exchange is exchange
    ):
        return wrapped.value
    # A malformed/injected cache value must not cross the exchange boundary.
    return fetch_fn()


#  BTC price unavailable sentinel
class BTCPriceUnavailable(Exception):
    """Raised when BTC data fetch fails entirely."""


#  F&G Circuit Breaker
_FG_CIRCUIT_LOCK = threading.Lock()
_FG_CIRCUIT = {"failures": 0, "open_until": 0.0, "last_value": None}
_FG_FAILURE_THRESHOLD = 3
_FG_OPEN_DURATION_SEC = 300


def _btc_symbol_for(exchange) -> str:
    try:
        default_type = (exchange.options.get("defaultType") or "").lower()
        if default_type in ("swap", "future", "futures", "linear", "delivery"):
            return "BTC/USDT:USDT"
    except Exception:
        pass
    try:
        if hasattr(exchange, "markets") and exchange.markets:
            if "BTC/USDT:USDT" in exchange.markets:
                return "BTC/USDT:USDT"
    except Exception:
        pass
    return "BTC/USDT"


#
# BTC correlation  fail-CLOSED
#


def get_btc_change(
    exchange, hours: int = 1, raise_on_failure: bool = False, closed_only: bool = False,
    *, deadline_monotonic=None,
) -> float:
    """Return BTC price change % over the last X hours.

    ``raise_on_failure=True`` requires a fresh observation or a successful
    refresh, raising BTCPriceUnavailable on failure. Default callers can use
    bounded cached values during a feed outage. ``closed_only`` excludes the
    forming candle for callers such as the entry kill switch.
    """
    if type(hours) is not int or hours <= 0:
        raise ValueError("hours must be a positive integer")
    if not isinstance(raise_on_failure, bool):
        raise ValueError("raise_on_failure must be boolean")
    if not isinstance(closed_only, bool):
        raise ValueError("closed_only must be boolean")

    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}

    def check_deadline():
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise MarketRegimeDeadlineExpired("BTC trend scan deadline expired")

    def fetch() -> float:
        limit = max(3, hours + 2) + (1 if closed_only else 0)

        def _fetch_bars(symbol: str):
            check_deadline()
            try:
                reservation = try_consume_api_call(
                    "market_filter_fetch_btc_ohlcv",
                    critical=bool(closed_only),
                    return_reservation=True,
                    **options,
                )
            except TimeoutError:
                check_deadline()
                raise
            check_deadline()
            if not reservation:
                raise BTCPriceUnavailable(
                    "API budget exhausted before BTC OHLCV request"
                )
            dispatched = False
            try:
                fetch_ohlcv = exchange.fetch_ohlcv
                if deadline_monotonic is None:
                    transport = nullcontext(True)
                else:
                    from trading.screener import owned_public_transport_timeout

                    transport = owned_public_transport_timeout(exchange, fetch_ohlcv, deadline_monotonic)
                with transport as within_budget:
                    if not within_budget:
                        raise MarketRegimeDeadlineExpired("BTC trend scan deadline expired")
                    check_deadline()
                    dispatched = True
                    bars = fetch_ohlcv(symbol, "1h", limit=limit)
                check_deadline()
                if not isinstance(bars, list):
                    raise TypeError("BTC OHLCV returned no candle list")
                if any(
                    not isinstance(bar, (list, tuple)) or len(bar) < 5
                    for bar in bars
                ):
                    raise TypeError("BTC OHLCV returned a malformed candle row")
                for bar in bars:
                    raw_close = bar[4]
                    if isinstance(raw_close, bool):
                        raise ValueError("BTC OHLCV returned an invalid close price")
                    close = float(raw_close)
                    if not math.isfinite(close) or close <= 0.0:
                        raise ValueError("BTC OHLCV returned an invalid close price")
                from core.clock import now_ms
                from trading.ohlcv_validation import validate_recent_ohlcv
                # Absolute candle freshness shares the trading clock used by
                # cooldowns; local OS skew must not invalidate genuine feed time.
                current_ms = now_ms()
                if current_ms is None:
                    raise ValueError("BTC OHLCV observation time unavailable")
                last_closed = validate_recent_ohlcv(bars, "1h", now_ms=current_ms)
                return bars, last_closed
            except MarketRegimeDeadlineExpired:
                raise
            except Exception:
                if (dispatched or deadline_monotonic is None) and isinstance(reservation, ApiCallReservation):
                    error_options = (
                        {} if deadline_monotonic is None
                        else {"reservation_deadline_monotonic": deadline_monotonic}
                    )
                    record_api_error(
                        "market_filter_fetch_btc_ohlcv",
                        reservation,
                        **error_options,
                    )
                raise

        def _calc(bars, last_closed):
            if not bars:
                return None
            end = last_closed if closed_only else len(bars) - 1
            if end - hours < 0:
                return None
            try:
                new_price = safe_positive_float(bars[end][4], 0.0)
                old_price = safe_positive_float(
                    bars[end - hours][4],
                    0.0,
                )
            except (IndexError, KeyError, TypeError):
                return None
            if new_price <= 0 or old_price <= 0:
                return None
            change = ((new_price - old_price) / old_price) * 100
            return change if math.isfinite(change) else None

        primary_symbol = _btc_symbol_for(exchange)
        e_primary = None
        try:
            bars, last_closed = _fetch_bars(primary_symbol)
            result = _calc(bars, last_closed)
            check_deadline()
            if result is None:
                raise BTCPriceUnavailable(f"insufficient BTC history for {hours}h")
            return result
        except MarketRegimeDeadlineExpired:
            raise
        except Exception as exc:
            e_primary = exc

        fallback_symbol = (
            "BTC/USDT:USDT" if primary_symbol == "BTC/USDT" else "BTC/USDT"
        )
        try:
            bars, last_closed = _fetch_bars(fallback_symbol)
            result = _calc(bars, last_closed)
            check_deadline()
            if result is None:
                raise BTCPriceUnavailable(f"insufficient BTC history for {hours}h")
            return result
        except MarketRegimeDeadlineExpired:
            raise
        except Exception as e_fallback:
            check_deadline()
            from core.logger import log_event

            log_event(
                f"BTC trend fetch failed ({type(e_primary).__name__}); "
                f"fallback ({fallback_symbol}) failed "
                f"({type(e_fallback).__name__})",
                "WARN",
            )
            raise BTCPriceUnavailable(
                f"primary={type(e_primary).__name__}, "
                f"fallback={type(e_fallback).__name__}"
            ) from None

    try:
        # Cache EVERY horizon (keyed by hours), not just 1h/24h  the futures
        # kill-switch calls hours=4. The closed_only variant is a SEPARATE key
        # so a safety gate never reads a live forming-candle cached value.
        suffix = "_closed" if closed_only else ""
        cache_options = dict(options, require_fresh=True) if raise_on_failure else options
        if hours == 1:
            return _cached_for_exchange(
                f"btc_trend{suffix}",
                exchange,
                fetch,
                **cache_options,
            )
        elif hours == 24:
            return _cached_for_exchange(
                f"btc_24h{suffix}",
                exchange,
                fetch,
                **cache_options,
            )
        else:
            return _cached_for_exchange(
                f"btc_trend_{hours}h{suffix}",
                exchange,
                fetch,
                **cache_options,
            )
    except BTCPriceUnavailable:
        if raise_on_failure:
            raise
        return 0.0


def is_btc_dumping(exchange, threshold: float = -2.0) -> bool:
    """Fail-CLOSED. If BTC data unavailable, treat as dumping (True)."""
    if isinstance(threshold, bool):
        return True
    try:
        threshold = float(threshold)
    except Exception:
        return True
    if not math.isfinite(threshold):
        return True
    try:
        chg = get_btc_change(exchange, hours=1, raise_on_failure=True)
        return chg <= threshold
    except BTCPriceUnavailable:
        from core.logger import log_event

        log_event("BTC data unavailable  treating as dumping (fail-closed)", "WARN")
        return True


#
# Fear & Greed
#


def _fetch_fg_from_cmc(*, deadline_monotonic=None) -> Optional[int]:
    """Fetch Fear & Greed from CoinMarketCap.

    Two paths:
    1. OFFICIAL API (pro-api.coinmarketcap.com)  requires CMC_API_KEY in
       .env. Free tier: 10K calls/month, more than enough for a 5min cache.
       Endpoint: GET /v3/fear-and-greed/historical?limit=1
       Header:   X-CMC_PRO_API_KEY: <key>
    2. UNOFFICIAL data-api (api.coinmarketcap.com/data-api/...)  no key
       needed, same data CMC's website uses internally. Used as fallback
       if no API key is configured.

    Both return identical values (e.g. CMC=42 today). The official path
    is more stable long-term but requires user signup at
    coinmarketcap.com/api/. The user prioritises CMC as the truth source.
    """
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    #  Path 1: Official API (requires API key)
    api_key = os.getenv("CMC_API_KEY", "").strip()
    if api_key:
        try:
            payload = _fetch_bounded_json(
                "https://pro-api.coinmarketcap.com/v3/fear-and-greed/historical"
                "?limit=1",
                timeout=10,
                headers={
                    "X-CMC_PRO_API_KEY": api_key,
                    "Accept": "application/json",
                },
                **options,
            )
            data = payload.get("data") or []
            if isinstance(data, list) and data:
                entry = data[0]
                if isinstance(entry, dict):
                    v = entry.get("value")
                    if v is not None:
                        value = _normalized_fear_greed(v)
                        if value is not None:
                            return value
        except MarketRegimeDeadlineExpired:
            raise
        except Exception as e:
            _filter_log(
                f"[Filter] CMC official API failed ({type(e).__name__}); "
                f"falling back to data-api endpoint",
                "WARN",
            )

    #  Path 2: Unofficial data-api (no key needed)
    from datetime import datetime as _dt, timezone as _tz

    try:
        # timezone-aware UTC; a naive datetime's .timestamp() would assume
        # local time.
        today_ts = int(_dt.now(_tz.utc).timestamp())
        payload = _fetch_bounded_json(
            "https://api.coinmarketcap.com/data-api/v3/fear-greed/chart"
            f"?start={today_ts - 86400}&end={today_ts}",
            timeout=10,
            headers={"User-Agent": "Mozilla/5.0 obsidian-bot"},
            **options,
        )
        data = payload.get("data", {}) if isinstance(payload, dict) else {}
        dl = data.get("dataList") or data.get("points") or data.get("history") or []
        if not dl or not isinstance(dl, list):
            return None
        candidates = [dl[-1], dl[0]] if len(dl) > 1 else [dl[0]]
        for entry in candidates:
            if not isinstance(entry, dict):
                continue
            for key in ("score", "value", "fgi", "index"):
                if key not in entry or entry[key] is None:
                    continue
                value = _normalized_fear_greed(entry[key])
                if value is not None:
                    return value
    except MarketRegimeDeadlineExpired:
        raise
    except Exception as e:
        _filter_log(
            f"[Filter] CMC data-api failed ({type(e).__name__})",
            "WARN",
        )
    return None


def _fetch_fg_from_alternative_me(*, deadline_monotonic=None) -> Optional[int]:
    """Fetch from alternative.me (older established source, free API)."""
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    try:
        payload = _fetch_bounded_json(
            "https://api.alternative.me/fng/?limit=1", timeout=10,
            **options,
        )
        return _normalized_fear_greed(payload["data"][0]["value"])
    except MarketRegimeDeadlineExpired:
        raise
    except Exception:
        return None


def _fetch_fg_from_coinybubble(*, deadline_monotonic=None) -> Optional[int]:
    """Fetch from coinybubble (alternative.me mirror, used as fallback)."""
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    try:
        payload = _fetch_bounded_json(
            "https://api.coinybubble.com/v1/latest", timeout=10,
            **options,
        )
        raw = payload.get("actual_value")
        if raw is not None:
            return _normalized_fear_greed(raw)
    except MarketRegimeDeadlineExpired:
        raise
    except Exception:
        pass
    return None


def get_fear_greed(*, deadline_monotonic=None) -> Optional[int]:
    from trading.spot_upstream_capture import begin_original_spot_fear_greed,consume_original_spot_fear_greed
    original_spot_fg=begin_original_spot_fear_greed()
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}

    def read_cache(max_age_sec):
        from core.database import get_cached_fear_greed

        try:
            value = get_cached_fear_greed(max_age_sec=max_age_sec, **options)
        except TimeoutError:
            _fear_greed_remaining(deadline_monotonic)
            raise
        _fear_greed_remaining(deadline_monotonic)
        return _normalized_fear_greed(value)

    def fetch():
        now = time.monotonic()
        with _fear_greed_circuit(deadline_monotonic):
            failures = _FG_CIRCUIT["failures"]
            open_until = _FG_CIRCUIT["open_until"]

        if failures >= _FG_FAILURE_THRESHOLD:
            if now < open_until:
                try:
                    return read_cache(24 * 3600)
                except MarketRegimeDeadlineExpired:
                    raise
                except Exception:
                    return None
            else:
                with _fear_greed_circuit(deadline_monotonic):
                    _FG_CIRCUIT["failures"] = _FG_FAILURE_THRESHOLD - 1

        # Try the DB cache first (refreshed every 5 min by this function)
        try:
            cached = read_cache(290)
            if cached is not None:
                with _fear_greed_circuit(deadline_monotonic):
                    _FG_CIRCUIT["failures"] = 0
                    _FG_CIRCUIT["last_value"] = cached
                return cached
        except MarketRegimeDeadlineExpired:
            raise
        except Exception:
            pass

        # Source priority (user-confirmed reference: CMC):
        # 1. CoinMarketCap  primary, what the user sees on coinmarketcap.com
        # 2. alternative.me  established backup, different methodology
        # 3. coinybubble  alternative.me mirror
        sources = [
            ("CMC", _fetch_fg_from_cmc),
            ("alternative", _fetch_fg_from_alternative_me),
            ("coinybubble", _fetch_fg_from_coinybubble),
        ]
        for source_name, fetch_fn in sources:
            _fear_greed_remaining(deadline_monotonic)
            value = fetch_fn(**options)
            _fear_greed_remaining(deadline_monotonic)
            if value is None:
                continue
            try:
                from core.database import set_fear_greed_cache

                set_fear_greed_cache(value, **options)
            except TimeoutError:
                _fear_greed_remaining(deadline_monotonic)
            except Exception:
                pass
            _fear_greed_remaining(deadline_monotonic)
            with _fear_greed_circuit(deadline_monotonic):
                _FG_CIRCUIT["failures"] = 0
                _FG_CIRCUIT["last_value"] = value
            _filter_log(f"[Filter] F&G from {source_name}: {value}", "INFO")
            return value

        # 4th fallback: DB-cached value even if older than the 290s TTL.
        # Better to trade on a 1h-old F&G than to default to "50 neutral".
        try:
            stale = read_cache(24 * 3600)
            if stale is not None:
                _filter_log(f"[Filter] using stale cached F&G value: {stale}", "INFO")
                with _fear_greed_circuit(deadline_monotonic):
                    _FG_CIRCUIT["last_value"] = stale
                return stale
        except MarketRegimeDeadlineExpired:
            raise
        except Exception:
            pass

        _fear_greed_remaining(deadline_monotonic)
        with _fear_greed_circuit(deadline_monotonic):
            _FG_CIRCUIT["failures"] += 1
            circuit_opened = _FG_CIRCUIT["failures"] >= _FG_FAILURE_THRESHOLD
            if circuit_opened:
                _FG_CIRCUIT["open_until"] = (
                    time.monotonic() + _FG_OPEN_DURATION_SEC
                )
        if circuit_opened:
            _filter_log(f"[Filter] F&G circuit breaker OPEN for {_FG_OPEN_DURATION_SEC}s", "WARN")
        return None

    result=_cached("fear_greed", fetch, **options)
    consume_original_spot_fear_greed(original_spot_fg,result)
    return result


def fg_label(value: Optional[int]) -> str:
    """Human-readable Fear & Greed label."""
    if value is None:
        return "Unknown"
    if value <= 25:
        return "Extreme Fear"
    if value <= 45:
        return "Fear"
    if value <= 55:
        return "Neutral"
    if value <= 75:
        return "Greed"
    return "Extreme Greed"


#
# Market-regime detection
#


def _closed_daily_bars(bars: list) -> list:
    """Existing runtime clock adapter for the shared closed-daily window."""
    if not bars:
        return []
    out = list(bars)
    try:
        from core.clock import now_ms
        current_ms = now_ms()
    except Exception:
        return []
    from trading.mechanical_entry_features import closed_daily_bars_at
    return closed_daily_bars_at(out, current_ms)


def get_market_regime(exchange, *, deadline_monotonic=None) -> dict:
    from trading.spot_upstream_capture import begin_original_spot_regime,record_original_spot_regime_fetch,consume_original_spot_regime,observe_original_spot_regime_call

    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    error_options = (
        {} if deadline_monotonic is None
        else {"reservation_deadline_monotonic": deadline_monotonic}
    )

    def check_deadline(native_trace=None):
        if deadline_monotonic is not None and (
            time.monotonic() >= deadline_monotonic
            or getattr(native_trace, "pre_dispatch_aborted", False) is True
        ):
            expired = MarketRegimeDeadlineExpired("market regime scan deadline expired")
            if native_trace is not None:
                native_trace.scan_dispatch_veto = expired
            raise expired
        if native_trace is not None and deadline_monotonic is not None:
            native_trace.regime_post_deadline = deadline_monotonic

    def reserve(endpoint):
        check_deadline()
        try:
            reservation = try_consume_api_call(endpoint, return_reservation=True, **options)
        except TimeoutError:
            check_deadline()
            raise
        check_deadline()
        return reservation

    check_deadline()
    original_spot_regime=begin_original_spot_regime(exchange)
    capture = active_futures_market_capture()
    def fetch():
        from core.database import log_market_regime

        try:
            symbol = _btc_symbol_for(exchange)
            ticker_reservation = reserve("market_regime_fetch_ticker")
            if not ticker_reservation:
                raise RuntimeError("API budget exhausted before market-regime ticker")
            try:
                original_ticker_fetch=exchange.fetch_ticker
                observer = (nullcontext() if capture is None else
                            capture.observe_original_futures_public_call(exchange, 'fetch_ticker', original_ticker_fetch))
                with observer as native_trace:
                    with observe_original_spot_regime_call(original_spot_regime,exchange,'fetch_ticker') as spot_ticker_trace:
                        check_deadline(native_trace)
                        ticker_24h = original_ticker_fetch(symbol)
                if not isinstance(ticker_24h, dict):
                    raise TypeError(
                        "market-regime ticker returned no ticker object"
                    )
                if not explicit_trade_symbol_matches(ticker_24h, symbol):
                    raise ValueError(
                        "market-regime ticker returned a symbol mismatch"
                    )
            except MarketRegimeDeadlineExpired:
                raise
            except Exception:
                if isinstance(ticker_reservation, ApiCallReservation):
                    record_api_error(
                        "market_regime_fetch_ticker",
                        ticker_reservation,
                        **error_options,
                    )
                raise
            check_deadline()
            raw_percentage = ticker_24h.get("percentage")
            percentage_missing = (
                raw_percentage is None
                or (
                    isinstance(raw_percentage, str)
                    and not raw_percentage.strip()
                )
            )
            if percentage_missing:
                btc_24h = None
            else:
                if isinstance(raw_percentage, bool):
                    raise RuntimeError(
                        "market-regime ticker percentage is invalid"
                    )
                btc_24h = float(raw_percentage)
                if not math.isfinite(btc_24h):
                    raise RuntimeError(
                        "market-regime ticker percentage is invalid"
                    )

            ohlcv_reservation = reserve("market_regime_fetch_ohlcv")
            if not ohlcv_reservation:
                raise RuntimeError("API budget exhausted before market-regime OHLCV")
            try:
                original_daily_fetch=exchange.fetch_ohlcv
                observer = (nullcontext() if capture is None else
                            capture.observe_original_futures_public_call(exchange, 'fetch_ohlcv', original_daily_fetch))
                with observer as native_trace:
                    with observe_original_spot_regime_call(original_spot_regime,exchange,'fetch_ohlcv') as spot_daily_trace:
                        check_deadline(native_trace)
                        bars = original_daily_fetch(symbol, "1d", limit=9)
                if not isinstance(bars, list):
                    raise TypeError(
                        "market-regime OHLCV returned no candle list"
                    )
                if any(
                    not isinstance(bar, (list, tuple)) or len(bar) < 5
                    for bar in bars
                ):
                    raise TypeError(
                        "market-regime OHLCV returned a malformed candle row"
                    )
                for bar in bars:
                    raw_close = bar[4]
                    if isinstance(raw_close, bool):
                        raise ValueError(
                            "market-regime OHLCV returned an invalid close price"
                        )
                    close = float(raw_close)
                    if not math.isfinite(close) or close <= 0.0:
                        raise ValueError(
                            "market-regime OHLCV returned an invalid close price"
                        )
            except MarketRegimeDeadlineExpired:
                raise
            except Exception:
                if isinstance(ohlcv_reservation, ApiCallReservation):
                    record_api_error(
                        "market_regime_fetch_ohlcv",
                        ohlcv_reservation,
                        **error_options,
                    )
                raise
            check_deadline()
            closed_bars = _closed_daily_bars(bars)
            if len(closed_bars) < 8:
                raise RuntimeError(
                    "market-regime daily candle history is incomplete"
                )
            closed_prices = [float(row[4]) for row in closed_bars[-8:]]
            if any(
                isinstance(row[4], bool)
                or not math.isfinite(price)
                or price <= 0.0
                for row, price in zip(closed_bars[-8:], closed_prices)
            ):
                raise RuntimeError(
                    "market-regime daily candle prices are invalid"
                )

            # Nicht jede Exchange fllt das ccxt-Ticker-Feld "percentage"
            # (KuCoin z.B. nicht; Bitget/MEXC schon). Fallback: 24h-nderung
            # selbst aus den ohnehin geladenen, geschlossenen Tagescandles berechnen
            # exchange-unabhngig.
            if btc_24h is None:
                try:
                    if len(closed_prices) >= 2:
                        prev_close = closed_prices[-2]
                        last_close = closed_prices[-1]
                        if prev_close:
                            btc_24h = ((last_close - prev_close) / prev_close) * 100
                except Exception:
                    pass
            if btc_24h is None or not math.isfinite(btc_24h):
                raise RuntimeError("market-regime 24h change is unavailable")

            from trading.mechanical_entry_features import btc_seven_day_change
            btc_7d = btc_seven_day_change(closed_bars)

            check_deadline()
            fg = get_fear_greed(**options)
            check_deadline()

            # Regime detection with multi-signal confirmation: requires
            # agreement from at least 2 signals. Each signal votes BULL (+1),
            # BEAR (-1), or NEUTRAL (0); the regime is the majority vote.
            vote = 0

            # Signal 1: 24h price action
            if btc_24h >= 3.0:
                vote += 1
            elif btc_24h <= -3.0:
                vote -= 1

            # Signal 2: 7d trend (stronger signal  reflects sustained direction)
            if btc_7d >= 5.0:
                vote += 1
            elif btc_7d <= -7.0:
                vote -= 1

            # Signal 3: sentiment, only as TIEBREAKER (extremes only)
            # F&G in normal Fear range (20-40) does NOT flip the regime alone
            if fg is not None and fg >= 65:  # Greed
                vote += 1
            elif fg is not None and fg <= 20:  # Extreme Fear (capitulation)
                vote -= 1

            if vote >= 2:
                regime = "BULL"
            elif vote <= -2:
                regime = "BEAR"
            else:
                regime = "NEUTRAL"

            # Audit log so the user can see WHY the regime was chosen.
            _filter_log(
                f"[Regime] BTC24h={btc_24h:+.2f}% BTC7d={btc_7d:+.2f}% "
                f"F&G={fg}  vote={vote:+d}  {regime}",
                "INFO",
            )

            result = {
                "regime": regime,
                "btc_24h": round(btc_24h, 2),
                "btc_7d": round(btc_7d, 2),
                "fear_greed": fg,
            }
            check_deadline()
            try:
                log_market_regime(regime, btc_24h, btc_7d, fg, **options)
            except TimeoutError:
                check_deadline()
                raise
            record_original_spot_regime_fetch(original_spot_regime,result)
            return result
        except MarketRegimeDeadlineExpired:
            raise
        except Exception as e:
            _filter_log(
                f"[Filter] Market phase analysis failed "
                f"({type(e).__name__})",
                "WARN",
            )
            return {
                "regime": "UNKNOWN",
                "btc_24h": 0.0,
                "btc_7d": 0.0,
                "fear_greed": None,
            }

    result=_cached_for_exchange("regime", exchange, fetch, **options)
    check_deadline()
    consume_original_spot_regime(original_spot_regime,result)
    return result


#
# Price validation
#


def is_price_valid(price) -> bool:
    return safe_positive_float(price, 0.0) > 0


#
# Spread Quality
#


def check_spread_quality(
    exchange, symbol: str, max_spread_pct: float = 0.3, fail_closed: bool = True
) -> tuple:
    if not isinstance(symbol, str) or not symbol.strip():
        return False, "invalid spread symbol"
    if not isinstance(fail_closed, bool):
        return False, f"{symbol}: invalid fail_closed policy"
    try:
        if isinstance(max_spread_pct, bool):
            raise ValueError("boolean spread threshold")
        threshold = float(max_spread_pct)
        if not math.isfinite(threshold) or threshold < 0.0:
            raise ValueError("invalid spread threshold")
    except Exception:
        return False, f"{symbol}: invalid spread threshold"
    cache_key = (
        f"spread_{id(exchange)}_{symbol}_{threshold:.6f}_"
        f"{int(bool(fail_closed))}"
    )
    now = time.monotonic()
    entry = _spread_cache.get(cache_key)
    if (
        entry
        and entry.get("exchange") is exchange
        and entry["expires"] > now
    ):
        return entry["value"]

    try:
        reservation = try_consume_api_call(
            "market_filter_fetch_spread_order_book",
            return_reservation=True,
        )
    except Exception:
        reservation = None
    if not reservation:
        return (
            (False, f"{symbol}: spread API budget unavailable")
            if fail_closed
            else (True, "OK")
        )

    def _record_book_response_error() -> None:
        if not isinstance(reservation, ApiCallReservation):
            return
        try:
            record_api_error(
                "market_filter_fetch_spread_order_book",
                reservation,
            )
        except Exception:
            pass

    try:
        try:
            ob = exchange.fetch_order_book(symbol, limit=1)
            if not isinstance(ob, dict):
                raise TypeError("spread order book returned no data object")
            if not explicit_trade_symbol_matches(ob, symbol):
                raise ValueError("spread order book changed requested symbol")
        except Exception:
            _record_book_response_error()
            raise
        bids = ob.get("bids") or []
        asks = ob.get("asks") or []
        if not bids or not asks:
            _record_book_response_error()
            result = (
                (False, f"{symbol}: order book missing bids/asks")
                if fail_closed
                else (True, "OK")
            )
        else:
            top = extract_valid_top_of_book(ob)
            if top is None:
                _record_book_response_error()
                result = (
                    (False, f"{symbol}: invalid order book quotes")
                    if fail_closed
                    else (True, "OK")
                )
            else:
                best_bid, best_ask = top
                mid = (best_bid + best_ask) / 2
                spread_pct = (best_ask - best_bid) / mid * 100
                if (
                    not math.isfinite(mid)
                    or mid <= 0.0
                    or not math.isfinite(spread_pct)
                    or spread_pct < 0.0
                ):
                    _record_book_response_error()
                    result = (
                        (False, f"{symbol}: invalid order book quotes")
                        if fail_closed
                        else (True, "OK")
                    )
                elif spread_pct > threshold:
                    result = (
                        False,
                        f"Spread {spread_pct:.2f}% > "
                        f"{threshold}%  slippage too high",
                    )
                else:
                    result = (True, "OK")
    except Exception as exc:
        result = (
            (False, f"{symbol}: spread check unavailable ({type(exc).__name__})")
            if fail_closed
            else (True, "OK")
        )

    _spread_cache.set(
        cache_key,
        {
            "exchange": exchange,
            "value": result,
            "expires": time.monotonic() + 30.0,
        },
    )
    return result


#
# Correlation Exposure
#

_HIGH_BTC_CORRELATION = {
    "BTC",
    "ETH",
    "SOL",
    "AVAX",
    "ARB",
    "OP",
    "MATIC",
    "LINK",
    "ATOM",
    "DOT",
    "ADA",
    "BNB",
    "TRX",
}


def check_correlation_exposure(
    open_symbols: list, candidate_symbol: str, max_correlated: int = 2
) -> tuple:
    def _base(sym: str) -> str:
        if not isinstance(sym, str):
            raise ValueError("symbol must be text")
        base = sym.strip().split("/", 1)[0].strip().upper()
        if not base:
            raise ValueError("symbol base is empty")
        return base

    if type(max_correlated) is not int or max_correlated < 0:
        return False, "invalid correlation limit"
    if open_symbols is None or isinstance(
        open_symbols,
        (str, bytes, bytearray),
    ):
        return False, "invalid correlation symbol data"
    try:
        candidate_base = _base(candidate_symbol)
        open_correlated = [
            symbol
            for symbol in open_symbols
            if _base(symbol) in _HIGH_BTC_CORRELATION
        ]
    except Exception:
        return False, "invalid correlation symbol data"
    if candidate_base not in _HIGH_BTC_CORRELATION:
        return True, "OK"
    if len(open_correlated) >= max_correlated:
        return (
            False,
            f"Correlation exposure: {len(open_correlated)} BTC-correlated "
            f"positions already open (max {max_correlated})  "
            f"adding {candidate_base} would over-concentrate risk",
        )
    return True, "OK"


#
# Combined buy filter
#


def can_buy_now(
    exchange,
    bot_name: str = "",
    open_symbols: list = None,
    candidate_symbol: str = "",
    check_spread: bool = False,
    allow_shorts: bool = False,
    known_price: float = None,
    *,
    deadline_monotonic=None,
) -> tuple:
    """Gate check before opening a new position.

    ``allow_shorts=True`` inverts some filters for futures bots that can
    trade SHORT positions:
      BTC dumping  only block EXTREME dumps ( -8%/1h). A moderate
                       dump is a valid SHORT signal; panic-level dumps
                       (fills impossible, spreads blow out) are blocked.
      BEAR regime  NOT blocked. BEAR is exactly when shorts make sense.
      Extreme Greed (F&G  85)  NOT blocked for shorts. High greed can
                       be a reversal/short signal.
      Extreme Fear  (F&G <= SHORTS_EXTREME_FEAR_BLOCK, default 10)
                       blocks ALL entries (both LONG and SHORT). The function
                       is a pre-filter called before the direction is chosen,
                       so a False return pauses the whole scan. Extreme Fear is
                       a whipsaw market where capitulation bounces chop up both
                       directions, so a global pause is the safe choice here.

    Spot bots and futures LONG entries use the default allow_shorts=False.
    """
    if not isinstance(allow_shorts, bool):
        return False, "invalid allow_shorts flag"
    if not isinstance(check_spread, bool):
        return False, "invalid check_spread flag"
    if not isinstance(candidate_symbol, str) or (
        candidate_symbol and not candidate_symbol.strip()
    ):
        return False, "invalid candidate symbol"

    # raise_on_failure=True so we distinguish a real dump from an API outage
    # (otherwise an outage would look like a "0.00% in 1h" dump).
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    try:
        change = get_btc_change(exchange, hours=1, raise_on_failure=True, **options)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return False, "BTC trend scan deadline expired"
        if allow_shorts:
            # Only block extreme panic  regular dumps are SHORT signals
            if change <= -8.0:
                return (
                    False,
                    f"BTC extreme dump ({change:.2f}% in 1h) "
                    f" fills unreliable, pausing all entries",
                )
        else:
            if change <= -2.0:
                return False, f"BTC dumping ({change:.2f}% in 1h)"
    except MarketRegimeDeadlineExpired:
        return False, "BTC trend scan deadline expired"
    except BTCPriceUnavailable:
        return (
            False,
            "BTC data unavailable  fail-closed (pausing new entries "
            "until BTC price feed recovers)",
        )
    except Exception as exc:
        return (False, f"BTC trend check error ({type(exc).__name__})  fail-closed")

    try:
        fg = _normalized_fear_greed(get_fear_greed(**options))
        _fear_greed_remaining(deadline_monotonic)
    except MarketRegimeDeadlineExpired:
        return False, "Fear & Greed scan deadline expired"
    except Exception:
        fg = None
    if fg is None:
        return (
            False,
            "Fear & Greed unavailable  fail-closed (pausing new entries)",
        )
    if allow_shorts:
        # For shorts: extreme FEAR = capitulation bounce risk
        try:
            extreme_fear_block = int(os.getenv("SHORTS_EXTREME_FEAR_BLOCK", "10"))
        except (TypeError, ValueError):
            extreme_fear_block = 10
        extreme_fear_block = max(0, min(50, extreme_fear_block))
        if fg <= extreme_fear_block:
            return (
                False,
                f"Extreme Fear (F&G={fg})  pausing all entries "
                f"(capitulation whipsaw risk for both directions)",
            )
    else:
        if fg >= 85:
            return False, f"Extreme Greed (F&G={fg})  top risk"

    if candidate_symbol:
        # known_price lets the caller skip a redundant fetch_ticker (the
        # screener already has a fresh price). Only reject when we actually have
        # a price and it's invalid; an unavailable price must not block (the
        # screener already vetted the candidate).
        price = known_price
        if price is None:
            try:
                ticker_reservation = try_consume_api_call(
                    "can_buy_now_fetch_ticker",
                    return_reservation=True,
                )
                ticker_allowed = bool(ticker_reservation)
            except Exception:
                ticker_reservation = None
                ticker_allowed = False
            if ticker_allowed:
                try:
                    ticker = exchange.fetch_ticker(candidate_symbol)
                    if not explicit_trade_symbol_matches(
                        ticker,
                        candidate_symbol,
                    ):
                        raise ValueError(
                            "candidate ticker returned a symbol mismatch"
                        )
                    price = safe_positive_float(ticker.get("last"), 0.0)
                    if price <= 0:
                        price = safe_positive_float(ticker.get("close"), 0.0)
                    if (
                        price <= 0
                        and isinstance(ticker_reservation, ApiCallReservation)
                    ):
                        try:
                            record_api_error(
                                "can_buy_now_fetch_ticker",
                                ticker_reservation,
                            )
                        except Exception:
                            pass
                except Exception:
                    if isinstance(ticker_reservation, ApiCallReservation):
                        try:
                            record_api_error(
                                "can_buy_now_fetch_ticker",
                                ticker_reservation,
                            )
                        except Exception:
                            pass
                    price = None
        if price is not None and not is_price_valid(price):
            return (False, f"Invalid price ({price!r}) for {candidate_symbol}")

    if check_spread and candidate_symbol:
        try:
            spread_result = check_spread_quality(exchange, candidate_symbol)
            if (
                not isinstance(spread_result, tuple)
                or len(spread_result) != 2
                or not isinstance(spread_result[0], bool)
                or not isinstance(spread_result[1], str)
                or not spread_result[1]
            ):
                raise ValueError("invalid spread gate result")
            ok, reason = spread_result
        except Exception:
            return False, "Spread check unavailable  fail-closed"
        if not ok:
            return False, reason

    if open_symbols is not None and candidate_symbol:
        try:
            correlation_result = check_correlation_exposure(
                open_symbols,
                candidate_symbol,
            )
            if (
                not isinstance(correlation_result, tuple)
                or len(correlation_result) != 2
                or not isinstance(correlation_result[0], bool)
                or not isinstance(correlation_result[1], str)
                or not correlation_result[1]
            ):
                raise ValueError("invalid correlation gate result")
            ok, reason = correlation_result
        except Exception:
            return False, "Correlation check unavailable  fail-closed"
        if not ok:
            return False, reason

    try:
        regime_data = get_market_regime(exchange, **options)
        capture = active_futures_market_capture()
        if capture is not None:
            capture.record_original_futures_regime(exchange, regime_data)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return False, "Market regime scan deadline expired"
        if not isinstance(regime_data, Mapping):
            raise TypeError("market regime payload must be a mapping")
        regime = regime_data.get("regime")
    except Exception:
        return (
            False,
            "Market regime unavailable  fail-closed (pausing new entries)",
        )
    if regime not in {"BULL", "BEAR", "NEUTRAL"}:
        return (
            False,
            "Market regime unavailable  fail-closed (pausing new entries)",
        )
    if regime == "BEAR":
        if allow_shorts:
            # BEAR is a valid SHORT context  don't block, fall through
            pass
        else:
            btc_24h_raw = regime_data.get("btc_24h", 0)
            btc_7d_raw = regime_data.get("btc_7d", 0)
            try:
                if isinstance(btc_24h_raw, bool) or isinstance(btc_7d_raw, bool):
                    raise ValueError("boolean market regime telemetry")
                btc_24h = float(btc_24h_raw)
                btc_7d = float(btc_7d_raw)
                if not math.isfinite(btc_24h) or not math.isfinite(btc_7d):
                    raise ValueError("non-finite market regime telemetry")
            except Exception:
                return (
                    False,
                    "Market regime unavailable  fail-closed (pausing new entries)",
                )
            return (
                False,
                f"BEAR market regime (BTC 24h={btc_24h:+.1f}%, "
                f"7d={btc_7d:+.1f}%, F&G={fg})  pausing new entries",
            )

    return True, "OK"
