"""
screener.py  Market screener with parallel RSI / MACD retrieval.

Fetches indicators for all candidate symbols in one bounded ThreadPoolExecutor
pass (per-future and gather-level timeouts so a stuck CCXT call can't stall the
pool). Brand-new coins get a 24h grace period via symbol_tracker to suppress
WARN-spam, and the CCXT clone pool is cached at module level (resized to the
largest n_workers seen, closed by managed shutdown/atexit) to avoid per-scan
socket churn.
"""

from __future__ import annotations

import atexit
import copy
import json as _json
import math
import os
import re as _re_internal
import threading
import time
import pandas as pd
import portalocker

# RSI/MACD/ATR/EMA werden nativ in reinem pandas gerechnet (keine
# pandas_ta-Abhngigkeit), damit der Screener unabhngig von einer Lib ist,
# die jederzeit von PyPI verschwinden kann.
from bot_utils.indicators import (
    rsi as _ta_rsi,
    macd_signal as _ta_macd_signal,
    atr as _ta_atr,
    ema as _ta_ema,
)
from trading.original_persistence_receipts import receipt_admission_lock
from trading.futures_market_observation import (
    OriginalFuturesOhlcvDeadlineExpired, active_futures_market_capture,
)
from collections import OrderedDict
from contextlib import contextmanager, nullcontext
from queue import SimpleQueue
from concurrent.futures import (
    CancelledError,
    Future,
    ThreadPoolExecutor,
    as_completed,
    TimeoutError as FuturesTimeout,
)
from core.logger import log_event
from core.paths import INDICATOR_FAILURES_STR as _FAIL_CACHE_FILE
from bot_utils.deadline_executor import NOT_ENQUEUED, submit_before_deadline, try_signal_executor_shutdown
from bot_utils.order_utils import explicit_trade_symbol_matches
from bot_utils.safe_numeric import safe_positive_float
from bot_utils.state_persist import atomic_save_json
from bot_utils.runtime_threads import thread_definitely_never_started

from core.constants import (
    MIN_VOLUME_USDT_SPOT_LIVE,
    MIN_VOLUME_USDT_FUTURES_LIVE,
    MAX_24H_PUMP_PCT,
    SCREENER_MAX_PARALLEL_WORKERS,
    SCREENER_OHLCV_LIMIT,
    SCREENER_PRE_LIMIT_MIN,
    SCREENER_PRE_LIMIT_MAX,
    SCREENER_PRE_LIMIT_MULT,
    STOCK_TOKEN_BASES,
    NONCRYPTO_BASES,
    SOFT_FAILURE_TTL_SEC,
    HARD_FAILURE_TTL_SEC,
    FUT_SHORT_VOL_SURGE,
)

# symbol-tracker for grace period
try:
    from trading.symbol_tracker import SymbolTrackerDeadlineExpired, record_seen, is_in_grace_period

    _HAS_TRACKER = True
except ImportError:
    _HAS_TRACKER = False

    class SymbolTrackerDeadlineExpired(TimeoutError):
        pass

    def record_seen(symbol, *, deadline_monotonic=None):
        pass

    def is_in_grace_period(symbol, *, deadline_monotonic=None):
        return False


MIN_VOLUME_USDT_SPOT = MIN_VOLUME_USDT_SPOT_LIVE
MIN_VOLUME_USDT_FUTURES = MIN_VOLUME_USDT_FUTURES_LIVE
MAX_24H_PUMP = MAX_24H_PUMP_PCT
MAX_PARALLEL_WORKERS = SCREENER_MAX_PARALLEL_WORKERS
_SCREENER_TIMEFRAMES = ("15m", "1h", "4h")


#  Bounded failure cache
class _BoundedFailureCache:
    def __init__(self, maxsize: int = 1024):
        self._d = OrderedDict()
        self._max = maxsize
        self._lock = threading.Lock()

    def get(self, key, *, deadline_monotonic=None):
        with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
            if not acquired:
                raise _FailureCacheDeadlineExpired
            return self._d.get(key)

    def set(self, key, expiry, *, deadline_monotonic=None):
        with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
            if not acquired:
                raise _FailureCacheDeadlineExpired
            if key in self._d:
                self._d.move_to_end(key)
            self._d[key] = expiry
            while len(self._d) > self._max:
                self._d.popitem(last=False)

    def pop(self, key, default=None, *, deadline_monotonic=None):
        with receipt_admission_lock(self._lock, deadline_monotonic) as acquired:
            if not acquired:
                raise _FailureCacheDeadlineExpired
            return self._d.pop(key, default)


_symbol_failure_cache = _BoundedFailureCache(maxsize=2048)
_HARD_FAILURE_TTL = HARD_FAILURE_TTL_SEC
_SOFT_FAILURE_TTL = SOFT_FAILURE_TTL_SEC

_fail_cache_lock = threading.Lock()
_fail_cache_persist_lock = threading.Lock()
_fail_cache: dict = {}
_fail_cache_hard_deadlines: dict[str, tuple[float, float]] = {}
_fail_cache_expired_generations: dict[str, float] = {}

# Debounced disk writes
_FAIL_CACHE_PERSIST_INTERVAL = 30.0
_FAIL_CACHE_JSON_MAX_BYTES = 2 * 1024 * 1024
_FAIL_CACHE_MAX_ENTRIES = 4096
_fail_cache_dirty = False
_fail_cache_last_persist = 0.0
_fail_cache_flush_future: Future | None = None


class _FailureCacheDeadlineExpired(TimeoutError):
    """The scan expired before the in-memory failure state was accessible."""


def _hard_failure_active_locked(
    key: str,
    entry: dict,
    now: float,
    monotonic_now: float,
) -> bool:
    """Evaluate one persisted epoch TTL on a process-local monotonic clock."""
    try:
        hard_until = float(entry.get("hard_until", 0.0))
    except Exception:
        _fail_cache_hard_deadlines.pop(key, None)
        return False
    if not math.isfinite(hard_until) or hard_until <= 0.0:
        _fail_cache_hard_deadlines.pop(key, None)
        return False
    expired_generation = _fail_cache_expired_generations.get(key)
    if (
        expired_generation is not None
        and hard_until <= expired_generation
    ):
        _fail_cache_hard_deadlines.pop(key, None)
        return False
    generation = _fail_cache_hard_deadlines.get(key)
    if generation is None or generation[0] != hard_until:
        remaining = min(_HARD_FAILURE_TTL, hard_until - now)
        if remaining <= 0.0:
            _fail_cache_hard_deadlines.pop(key, None)
            _fail_cache_expired_generations[key] = max(
                hard_until,
                _fail_cache_expired_generations.get(key, 0.0),
            )
            return False
        generation = (hard_until, monotonic_now + remaining)
        _fail_cache_hard_deadlines[key] = generation
    if monotonic_now < generation[1]:
        return True
    _fail_cache_hard_deadlines.pop(key, None)
    _fail_cache_expired_generations[key] = max(
        hard_until,
        _fail_cache_expired_generations.get(key, 0.0),
    )
    return False


def _bounded_fail_cache(cache: dict, now: float) -> dict:
    """Retain active suppressions first and cap persistent cache cardinality."""
    if len(cache) <= _FAIL_CACHE_MAX_ENTRIES:
        return cache
    ranked = sorted(
        cache.items(),
        key=lambda item: (
            item[1].get("hard_until", 0.0) > now,
            item[1].get("hard_until", 0.0),
            item[0],
        ),
        reverse=True,
    )
    return dict(ranked[:_FAIL_CACHE_MAX_ENTRIES])


def _make_fail_cache_room_locked(
    key: str,
    now: float,
    monotonic_now: float,
) -> bool:
    """Make bounded room without discarding a currently active suppression."""
    if key in _fail_cache or len(_fail_cache) < _FAIL_CACHE_MAX_ENTRIES:
        return True
    for candidate, entry in tuple(_fail_cache.items()):
        if not _hard_failure_active_locked(
            candidate, entry, now, monotonic_now
        ):
            _fail_cache.pop(candidate, None)
            _fail_cache_hard_deadlines.pop(candidate, None)
            return True
    return False


def _validated_fail_cache(raw, now: float) -> dict:
    if not isinstance(raw, dict):
        return {}
    clean = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not isinstance(value, dict):
            continue
        raw_count = value.get("count", 0)
        raw_hard_until = value.get("hard_until", 0)
        if isinstance(raw_count, bool) or isinstance(raw_hard_until, bool):
            continue
        try:
            count = int(raw_count)
            hard_until = float(raw_hard_until)
        except (TypeError, ValueError, OverflowError):
            continue
        if count < 0 or not math.isfinite(hard_until) or hard_until < 0:
            continue
        if hard_until > now:
            clean[key] = {
                "count": 0,
                "hard_until": min(hard_until, now + _HARD_FAILURE_TTL),
            }
        elif count > 0:
            clean[key] = {"count": min(count, 2), "hard_until": 0.0}
    return _bounded_fail_cache(clean, now)


def _read_fail_cache(now: float) -> dict:
    with open(_FAIL_CACHE_FILE, "rb") as fh:
        raw = fh.read(_FAIL_CACHE_JSON_MAX_BYTES + 1)
    if len(raw) > _FAIL_CACHE_JSON_MAX_BYTES:
        raise ValueError("indicator failure JSON exceeds size limit")
    return _validated_fail_cache(
        _json.loads(raw.decode("utf-8-sig")), now
    )


def _load_fail_cache():
    global _fail_cache, _fail_cache_hard_deadlines
    global _fail_cache_expired_generations
    try:
        if os.path.exists(_FAIL_CACHE_FILE):
            now = time.time()
            monotonic_now = time.monotonic()
            _fail_cache = _read_fail_cache(now)
            _fail_cache_hard_deadlines = {
                key: (
                    entry["hard_until"],
                    monotonic_now + min(
                        _HARD_FAILURE_TTL,
                        entry["hard_until"] - now,
                    ),
                )
                for key, entry in _fail_cache.items()
                if entry["hard_until"] > now
            }
            _fail_cache_expired_generations = {}
    except Exception:
        _fail_cache = {}
        _fail_cache_hard_deadlines = {}
        _fail_cache_expired_generations = {}


def _save_fail_cache_locked(force: bool = False, *, deadline_monotonic: float | None = None) -> bool:
    """Caller MUST hold _fail_cache_lock. Debounced."""
    now = time.time()
    persist_now = time.monotonic()
    if not _fail_cache_dirty:
        return True
    if deadline_monotonic is not None and persist_now >= deadline_monotonic:
        return False
    if (
        not force
        and (persist_now - _fail_cache_last_persist)
        < _FAIL_CACHE_PERSIST_INTERVAL
    ):
        return False
    if not _fail_cache_persist_lock.acquire(blocking=False):
        return False
    try:
        local_cache = _serialize_fail_cache_locked(now, persist_now)
        merged = _persist_fail_cache(local_cache, _fail_cache_expired_generations, now, deadline_monotonic)
        if merged is None:
            return False
        _adopt_fail_cache_locked(merged, now, persist_now)
        return True
    except Exception:
        return False
    finally:
        _fail_cache_persist_lock.release()


def _serialize_fail_cache_locked(now: float, persist_now: float) -> dict:
    local_cache = {}
    for key, entry in _fail_cache.items():
        serialized = dict(entry)
        if _hard_failure_active_locked(key, entry, now, persist_now):
            deadline = _fail_cache_hard_deadlines[key][1]
            serialized["hard_until"] = now + min(_HARD_FAILURE_TTL, max(0.0, deadline - persist_now))
        elif entry.get("hard_until", 0.0):
            serialized["hard_until"] = 0.0
        local_cache[key] = serialized
    return _validated_fail_cache(local_cache, now)


def _persist_fail_cache(local_cache, expired_generations, now, deadline_monotonic=None) -> dict | None:
    try:
        os.makedirs(os.path.dirname(_FAIL_CACHE_FILE) or ".", exist_ok=True)
        with portalocker.Lock(
            _FAIL_CACHE_FILE + ".lock",
            mode="a",
            timeout=5.0 if deadline_monotonic is None else 0.0,
            check_interval=0.05,
            fail_when_locked=deadline_monotonic is not None,
        ):
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return None
            disk_cache = {}
            try:
                if os.path.exists(_FAIL_CACHE_FILE):
                    disk_cache = _read_fail_cache(now)
            except Exception:
                disk_cache = {}

            merged = local_cache
            for key, disk_entry in disk_cache.items():
                if disk_entry["hard_until"] <= (
                    expired_generations.get(key, -1.0)
                ):
                    continue
                local_entry = merged.get(key, {
                    "count": 0,
                    "hard_until": 0.0,
                })
                hard_until = max(
                    local_entry["hard_until"],
                    disk_entry["hard_until"],
                )
                if hard_until > now:
                    merged[key] = {
                        "count": 0,
                        "hard_until": hard_until,
                    }
                else:
                    merged[key] = {
                        "count": max(
                            local_entry["count"],
                            disk_entry["count"],
                        ),
                        "hard_until": 0.0,
                    }

            merged = _bounded_fail_cache(merged, now)

            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return None
            if atomic_save_json(_FAIL_CACHE_FILE, merged) is not True:
                return None
        return merged
    except Exception:
        return None


def _adopt_fail_cache_locked(merged: dict, now: float, persist_now: float) -> None:
    global _fail_cache_dirty, _fail_cache_last_persist
    _fail_cache.clear()
    _fail_cache.update(merged)
    _fail_cache_hard_deadlines.clear()
    _fail_cache_hard_deadlines.update({
        key: (entry["hard_until"], persist_now + min(_HARD_FAILURE_TTL, entry["hard_until"] - now))
        for key, entry in merged.items()
        if entry["hard_until"] > now
    })
    _fail_cache_expired_generations.clear()
    _fail_cache_last_persist = persist_now
    _fail_cache_dirty = False


def flush_fail_cache_at_exit() -> bool:
    """Make one synchronous final write for dirty indicator-failure state."""
    with _fail_cache_lock:
        persisted = _save_fail_cache_locked(force=True)
        dirty = _fail_cache_dirty
    if not persisted and dirty:
        try:
            from bot_utils.silent_log import silent_log
            silent_log(
                "indicator failure cache shutdown persistence",
                OSError("dirty indicator failure state remains non-durable"),
            )
        except Exception:
            pass
    return persisted


def _flush_fail_cache_from_pool() -> bool:
    with _fail_cache_persist_lock:
        with _fail_cache_lock:
            if not _fail_cache_dirty:
                return True
            now, persist_now = time.time(), time.monotonic()
            local_cache = _serialize_fail_cache_locked(now, persist_now)
            entries = {key: dict(entry) for key, entry in _fail_cache.items()}
            hard_deadlines = _fail_cache_hard_deadlines.copy()
            expired_generations = _fail_cache_expired_generations.copy()

        merged = _persist_fail_cache(local_cache, expired_generations, now)
        if merged is None:
            return False

        with _fail_cache_lock:
            # Keep updates from later workers dirty for the next flush.
            if (entries == _fail_cache and hard_deadlines == _fail_cache_hard_deadlines
                    and expired_generations == _fail_cache_expired_generations):
                _adopt_fail_cache_locked(merged, now, persist_now)
        return True


def _queue_fail_cache_flush(pool, deadline_monotonic: float, *, bounded_executor=False) -> bool:
    """Transfer one dirty-cache write to the scan's existing executor."""
    global _fail_cache_flush_future
    if not _fail_cache_lock.acquire(blocking=False):
        return False
    try:
        if (not _fail_cache_dirty or time.monotonic() >= deadline_monotonic
                or (_fail_cache_flush_future is not None and not _fail_cache_flush_future.done())):
            return False
        try:
            if bounded_executor:
                future = submit_before_deadline(
                    pool, deadline_monotonic, time.monotonic, _flush_fail_cache_from_pool,
                    wait_for_locks=False,
                )
                if future is NOT_ENQUEUED:
                    return False
            else:
                future = pool.submit(_flush_fail_cache_from_pool)
            _fail_cache_flush_future = future
        except RuntimeError:
            return False
        return True
    finally:
        _fail_cache_lock.release()


def _record_indicator_fail(symbol: str, timeframe: str, *, deadline_monotonic: float | None = None) -> bool:
    """Returns True if symbol should now be hard-suppressed."""
    global _fail_cache_dirty
    key = f"{symbol}|{timeframe}"
    now = time.time()
    monotonic_now = time.monotonic()
    with receipt_admission_lock(_fail_cache_lock, deadline_monotonic) as acquired:
        if not acquired:
            raise _FailureCacheDeadlineExpired
        if not _make_fail_cache_room_locked(key, now, monotonic_now):
            return True
        entry = _fail_cache.get(key, {"count": 0, "hard_until": 0})
        if _hard_failure_active_locked(key, entry, now, monotonic_now):
            return True
        _fail_cache_hard_deadlines.pop(key, None)
        count = entry["count"] + 1
        if count >= 3:
            entry = {"count": 0, "hard_until": now + _HARD_FAILURE_TTL}
            _fail_cache[key] = entry
            _fail_cache_expired_generations.pop(key, None)
            _fail_cache_hard_deadlines[key] = (
                entry["hard_until"],
                monotonic_now + _HARD_FAILURE_TTL,
            )
            _fail_cache_dirty = True
            if deadline_monotonic is None:
                _save_fail_cache_locked()
            return True
        else:
            entry = {"count": count, "hard_until": 0}
            _fail_cache[key] = entry
            _fail_cache_dirty = True
            if deadline_monotonic is None:
                _save_fail_cache_locked()
            return False


def _is_hard_suppressed(symbol: str, timeframe: str, *, deadline_monotonic: float | None = None) -> bool:
    global _fail_cache_dirty
    key = f"{symbol}|{timeframe}"
    now = time.time()
    monotonic_now = time.monotonic()
    with receipt_admission_lock(_fail_cache_lock, deadline_monotonic) as acquired:
        if not acquired:
            raise _FailureCacheDeadlineExpired
        entry = _fail_cache.get(key)
        if not entry:
            return False
        if _hard_failure_active_locked(key, entry, now, monotonic_now):
            return True
        if entry.get("hard_until", 0) > 0:
            entry["hard_until"] = 0
            _fail_cache[key] = entry
            _fail_cache_dirty = True
        return False


_load_fail_cache()
atexit.register(flush_fail_cache_at_exit)

# Per-bot scan-fail counter: {(bot_name, base_sym): count}
_sym_scan_fails: dict = {}
_sym_scan_lock = threading.Lock()


# Precise regex-based detection of "really gone" symbol errors. Uses word
# boundaries (\b) on numeric codes and anchored phrases for textual markers,
# avoiding false positives (e.g. "400" inside an order-id, "not found" from a
# CCXT-internal cache warning).
_HARD_ERROR_RE = _re_internal.compile(
    r"\b(?:"
    r"does not exist|invalid\s+symbol|symbol\s+not\s+(?:found|available)|"
    r"market\s+not\s+(?:found|available)|invalid\s+market|"
    r"trading\s+pair\s+(?:not\s+found|disabled|suspended)|pair\s+not\s+found|"
    r"contract\s+not\s+(?:found|available|exist)|illegal\s+symbol|"
    r"suspend(?:ed)?|not\s+support(?:ed)?|"
    # Bitget/OKX/Bybit numeric error codes  word-boundary anchored
    r"40018|40107|40401|43112|"
    # HTTP status codes only when prefixed with "http " or "status"
    r"(?:http|status)\s*4(?:00|04)"
    r")\b",
    _re_internal.IGNORECASE,
)


def _is_hard_error(err_str: str) -> bool:
    """Regex-based 'permanent error' check.

    Returns True only for errors that are genuinely terminal  the
    symbol/market is gone, not just transiently unavailable.
    """
    return bool(_HARD_ERROR_RE.search(err_str or ""))


def _is_usdt_pair(symbol: str) -> bool:
    return symbol.endswith("/USDT") or symbol.endswith("/USDT:USDT")


def _is_futures_symbol(symbol: str) -> bool:
    return symbol.endswith(":USDT")


_MIN_LISTING_AGE_H = 24
_MIN_LISTING_AGE_MS = _MIN_LISTING_AGE_H * 3600 * 1000


def _is_too_new(symbol: str, markets: dict = None, *, deadline_monotonic=None) -> bool:
    """Skip symbols listed < 24h ago (no candle history yet)."""
    if not markets:
        return False
    mkt = markets.get(symbol) or {}

    listing_ms = None
    created = mkt.get("created")
    if created is not None:
        try:
            listing_ms = int(created)
        except (TypeError, ValueError):
            pass

    if listing_ms is None:
        info = mkt.get("info") or {}
        for field in ("onboardDate", "launchTime", "listTime", "openTime"):
            v = info.get(field)
            if v is not None:
                try:
                    listing_ms = int(v)
                    break
                except (TypeError, ValueError):
                    continue

    if listing_ms is None or listing_ms <= 0:
        return False

    try:
        from core.clock import now_ms as _clock_now_ms

        clock_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
        current_time_ms = float(_clock_now_ms(**clock_options))
        if not math.isfinite(current_time_ms):
            return True
    except Exception as exc:
        if deadline_monotonic is not None and isinstance(exc, TimeoutError):
            raise
        # The listing-age check is an entry gate.  If its exchange-anchored
        # time base is unavailable, keep that gate closed instead of falling
        # back to a potentially shifted OS clock.
        return True
    age_ms = current_time_ms - listing_ms
    return age_ms < _MIN_LISTING_AGE_MS


def _is_stock_token(symbol: str, markets: dict = None) -> bool:
    if markets:
        mkt = markets.get(symbol) or {}
        info = mkt.get("info") or {}
        ct = str(info.get("contractType", "") or "").upper()
        st = str(info.get("subType", "") or mkt.get("subType", "") or "").upper()
        if "STOCK" in ct or "STOCK" in st:
            return True
    base = symbol.split("/")[0].upper()
    return base in STOCK_TOKEN_BASES


def _is_noncrypto(symbol: str) -> bool:
    """True for commodity/forex/index perps + metal-pegged tokens (XAUT/PAXG/
    SILVER/)  they track the underlying, not crypto, so a crypto strategy skips
    them. Same exclusion the CROSS/FUTREND bots use (core.constants.NONCRYPTO_BASES)."""
    return symbol.split("/")[0].upper() in NONCRYPTO_BASES


def _compute_indicators(bars, *, last_index: int = -2) -> dict:
    """Shared pure math with the runtime's existing TA injection seams."""
    from trading.mechanical_entry_features import compute_mechanical_entry_features

    return compute_mechanical_entry_features(
        bars, last_index=last_index, rsi_fn=_ta_rsi,
        macd_signal_fn=_ta_macd_signal, atr_fn=_ta_atr, ema_fn=_ta_ema,
    )


def _handle_ohlcv_exception(symbol, timeframe, e, bot_name, *, deadline_monotonic=None):
    """Severity-bewusster Failure-Handler. Reduziert WARN-Spam."""
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise _FailureCacheDeadlineExpired
    err_str = str(e).lower()
    exc_type = type(e).__name__.lower()
    failure_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}

    # 1. Hard errors  Symbol existiert nicht
    if _is_hard_error(err_str):
        entry = _fail_cache.get(f"{symbol}|{timeframe}", {})
        first_failure = entry.get("count", 0) == 0
        if first_failure:
            _record_indicator_fail(symbol, timeframe, **failure_options)
        _symbol_failure_cache.set(
            (symbol, timeframe), time.monotonic() + _HARD_FAILURE_TTL, **failure_options
        )
        if first_failure:
            log_event(
                f"Symbol {symbol} not tradeable on {timeframe}  silenced for 1h", "INFO"
            )
        return

    # 2. Rate-limit
    from bot_utils.network_retry import is_rate_limited

    if is_rate_limited(e):
        _symbol_failure_cache.set(
            (symbol, timeframe), time.monotonic() + _SOFT_FAILURE_TTL, **failure_options
        )
        return

    # 3. Network errors
    is_network = any(
        t in exc_type
        for t in (
            "networkerror",
            "requesttimeout",
            "ddos",
            "connectionerror",
            "connecttimeout",
        )
    )
    if is_network:
        _symbol_failure_cache.set(
            (symbol, timeframe), time.monotonic() + _SOFT_FAILURE_TTL // 2, **failure_options
        )
        return

    # 4. Andere API errors  catch-all AFTER hard-errors, rate-limits and
    # network errors are filtered. What lands here is per-symbol OHLCV trouble
    # (malformed/partial candles, exotic pairs without full history on longer
    # timeframes). These are SYMBOL problems, not API-health problems, so they
    # do NOT feed api_rate_global (which would pollute the kill-switch counter).
    # Per-symbol failure tracking continues below via _record_indicator_fail /
    # _symbol_failure_cache, the correct place for "this symbol has bad data".

    in_grace = is_in_grace_period(symbol, **failure_options)

    hard = _record_indicator_fail(symbol, timeframe, **failure_options)
    base_sym = symbol.split("/")[0]
    scan_key = (bot_name, base_sym)
    with receipt_admission_lock(_sym_scan_lock, deadline_monotonic) as acquired:
        if not acquired:
            raise _FailureCacheDeadlineExpired
        tf_fails = _sym_scan_fails.get(scan_key, 0) + 1
        if tf_fails >= 2:
            _sym_scan_fails.pop(scan_key, None)
        else:
            _sym_scan_fails[scan_key] = tf_fails

    # 2+ timeframes fail  likely new listing or dead
    if tf_fails >= 2:
        for _tf in ("15m", "1h", "4h"):
            for _ in range(3):
                _record_indicator_fail(symbol, _tf, **failure_options)
            _symbol_failure_cache.set(
                (symbol, _tf), time.monotonic() + _HARD_FAILURE_TTL, **failure_options
            )
        if not in_grace:
            log_event(
                f"Symbol {symbol}: no candle data on multiple timeframes "
                f" silenced for 1h",
                "INFO",
            )
        return

    if hard:
        _symbol_failure_cache.set(
            (symbol, timeframe), time.monotonic() + _HARD_FAILURE_TTL, **failure_options
        )
        if not in_grace:
            log_event(
                f"Symbol {symbol} {timeframe}: 3rd failure  silenced for 1h", "INFO"
            )
    else:
        entry = _fail_cache.get(f"{symbol}|{timeframe}", {})
        count = entry.get("count", 0)
        ttl = _SOFT_FAILURE_TTL if count <= 1 else _SOFT_FAILURE_TTL * 3
        _symbol_failure_cache.set((symbol, timeframe), time.monotonic() + ttl, **failure_options)
        # KEIN WARN-LOG bei erster/zweiter Failure  kein WARN-Spam mehr


def _safe_get_indicators(
    exchange, symbol: str, timeframe: str, bot_name: str = "", *,
    _upstream=None, deadline_monotonic: float | None = None,
) -> dict:
    from trading.spot_upstream_capture import observe_public_call,begin_spot_indicator_math,record_spot_indicators

    upstream_call=upstream_math=None
    bars=last_closed=result=None
    capture = active_futures_market_capture()
    futures_scan_deadline = capture.original_futures_indicator_scan_deadline() if capture is not None else None
    scan_deadline = futures_scan_deadline
    if deadline_monotonic is not None and (scan_deadline is None or deadline_monotonic < scan_deadline):
        scan_deadline = deadline_monotonic
    failure_options = {} if scan_deadline is None else {"deadline_monotonic": scan_deadline}
    try:
        if scan_deadline is not None and time.monotonic() >= scan_deadline:
            result = {}
            return result
        cache_key = (symbol, timeframe)
        expiry = _symbol_failure_cache.get(cache_key, **failure_options)
        if expiry is not None:
            if time.monotonic() < expiry:
                result={}
                return result
            _symbol_failure_cache.pop(cache_key, None, **failure_options)
        if _is_hard_suppressed(symbol, timeframe, **failure_options):
            result={}
            return result

        # Track this symbol for grace-period detection
        record_seen(symbol, **failure_options)

        try:
            from bot_utils.api_budget import (
                ApiCallReservation,
                record_api_error,
                try_consume_api_call,
            )

            endpoint = f"screener_fetch_ohlcv/{timeframe}"
            budget_options = {} if scan_deadline is None else {"deadline_monotonic": scan_deadline}
            reservation = try_consume_api_call(
                endpoint,
                return_reservation=True,
                **budget_options,
            )
        except Exception as exc:
            if (isinstance(exc, TimeoutError) and scan_deadline is not None
                    and time.monotonic() >= scan_deadline):
                result = {}
                return result
            log_event(
                f"OHLCV fetch skipped for {symbol} {timeframe}: API budget "
                f"gate unavailable ({type(exc).__name__})",
                "WARN",
            )
            result={}
            return result
        if not reservation or (scan_deadline is not None and time.monotonic() >= scan_deadline):
            result={}
            return result

        dispatch_veto = None
        try:
            original_ohlcv_fetch=exchange.fetch_ohlcv
            observer = (nullcontext() if capture is None else
                        capture.observe_original_futures_public_call(exchange, 'fetch_ohlcv', original_ohlcv_fetch))
            with observer as native_trace:
                with observe_public_call(_upstream,exchange,'fetch_ohlcv') as upstream_call:
                    if scan_deadline is not None and (
                        (native_trace is not None and native_trace.pre_dispatch_aborted)
                        or time.monotonic() >= scan_deadline
                    ):
                        dispatch_veto = OriginalFuturesOhlcvDeadlineExpired()
                        if native_trace is not None:
                            native_trace.scan_dispatch_veto = dispatch_veto
                        raise dispatch_veto
                    bars = original_ohlcv_fetch(
                        symbol, timeframe=timeframe, limit=SCREENER_OHLCV_LIMIT
                    )
                    if not isinstance(bars, list):
                        raise TypeError("screener OHLCV returned no candle list")
                    from core.clock import now_ms
                    from trading.ohlcv_validation import validate_recent_ohlcv
                    try:
                        observed_ms = now_ms(**budget_options)
                    except TimeoutError:
                        if scan_deadline is None:
                            raise
                        # The SDK already returned. A local clock timeout is
                        # neither an API failure nor a bad symbol.
                        result = {}
                        return result
                    if scan_deadline is not None and time.monotonic() >= scan_deadline:
                        result = {}
                        return result
                    last_closed = validate_recent_ohlcv(bars, timeframe, now_ms=observed_ms)
            if any(
                not isinstance(bar, (list, tuple)) or len(bar) < 5
                for bar in bars
            ):
                raise TypeError("screener OHLCV returned a malformed candle row")
            for bar in bars:
                if isinstance(bar[4], bool):
                    raise ValueError("screener OHLCV returned a boolean close")
                try:
                    close = float(bar[4])
                except (TypeError, ValueError, OverflowError) as exc:
                    raise ValueError(
                        "screener OHLCV returned a nonnumeric close"
                    ) from exc
                if not math.isfinite(close) or close <= 0:
                    raise ValueError("screener OHLCV returned an invalid close")
        except Exception as e:
            if e is dispatch_veto:
                result = {}
                return result
            if isinstance(reservation, ApiCallReservation):
                try:
                    error_options = (
                        {} if scan_deadline is None
                        else {"reservation_deadline_monotonic": scan_deadline}
                    )
                    record_api_error(endpoint, reservation, **error_options)
                except Exception:
                    pass
            _handle_ohlcv_exception(symbol, timeframe, e, bot_name, **failure_options)
            result={}
            return result

        if not bars or len(bars) < 30:
            if scan_deadline is not None and time.monotonic() >= scan_deadline:
                result = {}
                return result
            in_grace = is_in_grace_period(symbol, **failure_options)
            if in_grace:
                _symbol_failure_cache.set(
                    cache_key, time.monotonic() + _SOFT_FAILURE_TTL * 3, **failure_options
                )
            else:
                _record_indicator_fail(symbol, timeframe, **failure_options)
                _symbol_failure_cache.set(
                    cache_key, time.monotonic() + _SOFT_FAILURE_TTL, **failure_options
                )
            result={}
            return result

        if native_trace is not None and native_trace.ohlcv_post_aborted:
            result = {}
            return result

        try:
            upstream_math=begin_spot_indicator_math(_upstream)
            if capture is None:
                result = _compute_indicators(bars, last_index=last_closed)
                return result
            from trading.native_training_qualification import original_quote_source_deadline
            source_deadline = scan_deadline if futures_scan_deadline is not None else None
            with original_quote_source_deadline(source_deadline):
                futures_math=capture.begin_original_futures_indicator_math(exchange,bars,last_closed)
                if source_deadline is not None and time.monotonic() >= source_deadline:
                    result = {}
                else:
                    result=_compute_indicators(bars,last_index=last_closed)
                capture.finish_original_futures_indicator_math(futures_math,bars,last_closed,result)
            return result
        except Exception as e:
            _symbol_failure_cache.set(
                cache_key, time.monotonic() + _SOFT_FAILURE_TTL, **failure_options
            )
            # Computation failure ist real-Bug-Indikator  WARN beibehalten
            log_event(f"Indicator computation failed for {symbol} {timeframe}: {e}", "WARN")
            result={}
            return result
    except (_FailureCacheDeadlineExpired, SymbolTrackerDeadlineExpired):
        result = {}
        return result
    finally:
        record_spot_indicators(_upstream,upstream_call,bars,last_closed,result,upstream_math)


def _clone_exchange(exchange):
    """Deepcopy markets so per-market nested dicts aren't shared between threads.

    The bots wrap their ``self.ex`` in ``ThreadLocalExchange``. Cloning
    ``type(wrapper)`` directly would build a malformed wrapper (its ``_base``
    a dict), so every ``clone.fetch_ohlcv()`` would fail. We therefore unwrap
    via the ``.base`` property (see bot_utils/thread_exchange.py) and clone the
    UNDERLYING CCXT instance. Non-wrapped exchanges pass through unchanged.
    """
    # Prefer wrapper.base (real CCXT instance) when present.
    src = exchange
    try:
        wrapper_base = getattr(exchange, "base", None)
        # Must be a real CCXT-like instance  has ``apiKey`` attribute and is
        # NOT itself a dict/wrapper. The ``base`` property may also exist on
        # non-wrapper exchanges (unlikely) so we double-check it's distinct.
        if wrapper_base is not None and wrapper_base is not exchange:
            src = wrapper_base
    except Exception:
        pass

    clone = None
    try:
        cls = type(src)
        from trading.l2_stream import build_public_async_config

        cfg = build_public_async_config(src)
        cfg.pop("newUpdates", None)
        # This factory creates a SYNCHRONOUS CCXT client. An async-only
        # ssl_context does not protect its original Requests session. Preserve
        # only the source's explicit public transport route, never auth state.
        source_session = getattr(src, "session", None)
        if source_session is not None:
            cfg["requests_trust_env"] = source_session.trust_env
            session_proxies = source_session.proxies.copy()
        else:
            session_proxies = None
        clone = cls(cfg)
        if session_proxies is not None:
            clone.session.proxies = session_proxies
        clone.timeout = getattr(src, "timeout", 10_000)
        src_markets = getattr(src, "markets", None)
        if src_markets:
            if not isinstance(src_markets, dict):
                raise ValueError("exchange market metadata is invalid")
            markets = copy.deepcopy(src_markets)
            if not isinstance(markets, dict) or markets is src_markets:
                raise ValueError("independent screener market metadata required")
            src_currencies = getattr(src, "currencies", None)
            currencies = None
            if src_currencies is not None:
                if not isinstance(src_currencies, dict):
                    raise ValueError("exchange currency metadata is invalid")
                currencies = copy.deepcopy(src_currencies)
                if not isinstance(currencies, dict) or currencies is src_currencies:
                    raise ValueError("independent screener currency metadata required")
            # The original SDK setter also constructs symbols/ids/by-id maps.
            # Finish clone metadata before its first public request, without a fetch.
            setter = getattr(clone, "set_markets", None)
            if not callable(setter):
                raise ValueError("original screener market setter required")
            setter(markets, currencies)
        from config.exchange_config import _apply_ssl_workaround

        secured = _apply_ssl_workaround(clone)
        if secured is not clone:
            raise RuntimeError("native synchronous clone identity changed")
        return clone
    except BaseException as exc:
        if clone is not None and clone is not src:
            try:
                _close_clone_or_queue(clone)
            except BaseException as cleanup:
                # Cleanup control can escape before the existing helper queues
                # an unresolved close. Retain this exact owned client first.
                with _CLONE_POOL_LOCK:
                    if not any(clone is prior for prior in _CLONE_CLOSE_RETRY):
                        _CLONE_CLOSE_RETRY.append(clone)
                if isinstance(exc, Exception) and not isinstance(cleanup, Exception):
                    cleanup.add_note("Original screener clone setup: " + type(exc).__name__)
                    raise
                exc.add_note("Own screener clone cleanup: " + type(cleanup).__name__)
        if not isinstance(exc, Exception):
            raise
        raise RuntimeError(
            "independent screener exchange clone unavailable"
        ) from exc


def _close_clone(clone) -> bool:
    """Best-effort close of a CCXT clone's underlying HTTP session. CCXT 4.x
    exposes ``close()`` (sync) or ``session.close()``; older versions only have
    the session attribute. Either way we eat any error  we're in cleanup."""
    if clone is None:
        return True
    # 1) Prefer the exchange's own close() if available.
    closer = getattr(clone, "close", None)
    if callable(closer):
        try:
            result = closer()
            if result is None or result is True:
                return True
        except TypeError:
            # async close  schedule then continue (we just want the
            # socket pool gone; the loop isn't running here)
            pass
        except Exception:
            pass
    # 2) Fall back to the session if exposed.
    sess = getattr(clone, "session", None)
    if sess is not None:
        try:
            result = sess.close()
            return result is None or result is True
        except Exception:
            return False
    return False


# Module-level clone pool, reused across calls so we don't churn sockets
# (each clone holds its own HTTP connection pool).
class _ScreenerScanLease:
    __slots__ = ("checkout_return", "pending_builds", "displaced_clones", "executor_return")

    def __init__(self):
        self.checkout_return = None
        self.pending_builds = []
        self.displaced_clones = []
        self.executor_return = None


_CLONE_POOL: list = []
_CLONE_POOL_LOCK = threading.RLock()
_CLONE_BUILD_LOCK = threading.RLock()
_CLONE_RETIREMENTS_CHANGED = threading.Condition(_CLONE_POOL_LOCK)
_CLONE_POOL_KEY = {"source": None, "generation": None}  # strong object identity, never id()
_CLONE_POOL_TERMINAL = False
_CLONE_CLOSE_RETRY: list = []
_CLONE_RETIREMENTS: set[object] = set()
_CLONE_EXECUTOR_DRAINS: dict[object, dict] = {}
# Admit a replacement while the previous scan still owns its clones. An
# admitted scan can hand over a displaced pool as well as its own executor.
_SCREENER_GENERATION_CAPACITY = 2
_SCREENER_RETIREMENT_DISPATCHER = None
_NATIVE_THREAD_START = threading.Thread.start
_SCREENER_ADMISSION_LOCK = threading.Lock()
_SCREENER_ACTIVE_SCANS: set[_ScreenerScanLease] = set()
_SCREENER_STARTUP_OWNER = None
_SCREENER_SCAN_LOCAL = threading.local()
_CLONE_DEFERRED_CLOSE: list = []
_SCREENER_SHUTDOWN_STATE: dict[str, object] | None = None


def _drain_screener_scan_returns_locked(*, wait_for_pool=False) -> bool:
    """Transfer completed leases while Admission is held, then release ownership."""
    returned = [lease for lease in _SCREENER_ACTIVE_SCANS if lease.checkout_return is not None]
    if not returned:
        return True
    if not _CLONE_POOL_LOCK.acquire(blocking=wait_for_pool):
        return False
    try:
        registered_drain = False
        for lease in returned:
            (checkout,) = lease.checkout_return
            if lease.executor_return is not None:
                _register_executor_drain_locked(*lease.executor_return)
                lease.executor_return = None
                registered_drain = True
            elif checkout is not None:
                generation, clones = checkout
                if generation is _CLONE_POOL_KEY["generation"]:
                    pool = list(clones)
                    pool.extend(existing for existing in _CLONE_POOL
                                if not any(existing is clone for clone in clones))
                    _retain_clone_close_retries_locked(pool[SCREENER_MAX_PARALLEL_WORKERS:])
                    _CLONE_POOL[:] = pool[:SCREENER_MAX_PARALLEL_WORKERS]
                else:
                    _retain_clone_close_retries_locked(clones)
            for clones in lease.pending_builds:
                _retain_clone_close_retries_locked(clones)
            # The displaced generation can still be used by another scan.
            _CLONE_DEFERRED_CLOSE.extend(lease.displaced_clones)
            lease.displaced_clones.clear()
            _SCREENER_ACTIVE_SCANS.discard(lease)
        if not _SCREENER_ACTIVE_SCANS:
            _retain_clone_close_retries_locked(_CLONE_DEFERRED_CLOSE)
            _CLONE_DEFERRED_CLOSE.clear()
        if registered_drain:
            _wake_retirement_dispatcher_locked()
    finally:
        _CLONE_POOL_LOCK.release()
    return True


def _retain_clone_close_retries_locked(clones) -> None:
    # The managed shutdown worker owns socket closes that cannot run on a
    # deadline-bound scout's return path.
    for clone in clones:
        if not any(clone is prior for prior in _CLONE_CLOSE_RETRY):
            _CLONE_CLOSE_RETRY.append(clone)


def _begin_screener_scan(*, deadline_monotonic=None) -> bool | None:
    """Admit a scan before exchange work, subject to the deadline and owned capacity."""
    with receipt_admission_lock(_SCREENER_ADMISSION_LOCK, deadline_monotonic) as acquired:
        if not acquired:
            return None
        if _CLONE_POOL_TERMINAL:
            return False
        if not _drain_screener_scan_returns_locked(wait_for_pool=deadline_monotonic is None):
            return None
        if not _screener_retirement_capacity_available(deadline_monotonic):
            return None
        if not hasattr(_SCREENER_SCAN_LOCAL, "outer_checkouts"):
            _SCREENER_SCAN_LOCAL.outer_checkouts = []
        _SCREENER_SCAN_LOCAL.outer_checkouts.append((getattr(_SCREENER_SCAN_LOCAL, "checkout", None),
                                                     getattr(_SCREENER_SCAN_LOCAL, "lease", None)))
        _SCREENER_SCAN_LOCAL.checkout = None
        lease = _ScreenerScanLease()
        _SCREENER_ACTIVE_SCANS.add(lease)
        _SCREENER_SCAN_LOCAL.lease = lease
        _SCREENER_SCAN_LOCAL.active = True
        return True


def _finish_clone_retirement(retirement: object) -> None:
    with _CLONE_RETIREMENTS_CHANGED:
        _CLONE_RETIREMENTS.discard(retirement)
        _CLONE_RETIREMENTS_CHANGED.notify_all()


def _retire_clones_async(clones: list, *, include_retries=False, displaced=None, deadline_monotonic=None) -> None:
    """Close a detached generation without blocking the scan that released it."""
    clones = list(clones)
    if not clones and not include_retries and not displaced:
        return
    retirement = object()
    claimed = False
    with receipt_admission_lock(_CLONE_POOL_LOCK, deadline_monotonic) as acquired:
        if not acquired:
            return
        if include_retries:
            clones.extend(_CLONE_CLOSE_RETRY)
        if displaced is not None:
            clones.extend(displaced)
        if not clones:
            return
        if deadline_monotonic is None:
            _CLONE_RETIREMENTS.add(retirement)
        else:
            _register_executor_drain_locked(retirement, _executor_drain(None, clones, cancel_futures=False,
                                                                        deferred=True))
        if include_retries:
            _CLONE_CLOSE_RETRY.clear()
        if displaced is not None:
            displaced.clear()
        if deadline_monotonic is not None:
            _wake_retirement_dispatcher_locked()
            return

    def _close_generation() -> None:
        nonlocal claimed
        with _CLONE_POOL_LOCK:
            if retirement not in _CLONE_RETIREMENTS:
                return
            claimed = True
        try:
            _close_detached_clones(clones)
        finally:
            _finish_clone_retirement(retirement)

    try:
        worker = threading.Thread(
            target=_close_generation,
            name="screener-clone-retirement",
            daemon=True,
        )
        worker.start()
    except BaseException:
        # A start error can arrive before or after the worker has claimed the
        # clones. Transfer only unclaimed work to the managed shutdown worker.
        with _CLONE_POOL_LOCK:
            if claimed:
                return
            _retain_clone_close_retries_locked(clones)
            _finish_clone_retirement(retirement)


def _end_screener_scan(*, deadline_monotonic=None) -> None:
    """Release one scan lease and retire deferred source generations."""
    lease = _SCREENER_SCAN_LOCAL.lease
    checkout = getattr(_SCREENER_SCAN_LOCAL, "checkout", None)
    deferred = (deadline_monotonic is not None or lease.executor_return is not None
                or any(lease.pending_builds) or bool(lease.displaced_clones))
    if deferred:
        # Publish once on the already registered lease without waiting on
        # Admission or the pool. Shutdown still sees the lease until transfer.
        lease.checkout_return = (checkout,)
    outer_checkouts = _SCREENER_SCAN_LOCAL.outer_checkouts
    _SCREENER_SCAN_LOCAL.checkout, _SCREENER_SCAN_LOCAL.lease = outer_checkouts.pop()
    _SCREENER_SCAN_LOCAL.active = bool(outer_checkouts)
    if deferred:
        if _SCREENER_ADMISSION_LOCK.acquire(blocking=False):
            try:
                _drain_screener_scan_returns_locked()
            finally:
                _SCREENER_ADMISSION_LOCK.release()
        return
    if checkout is not None:
        generation, clones = checkout
        with _CLONE_POOL_LOCK:
            if generation is _CLONE_POOL_KEY["generation"]:
                _CLONE_POOL[:0] = clones
                clones = _CLONE_POOL[SCREENER_MAX_PARALLEL_WORKERS:]
                del _CLONE_POOL[SCREENER_MAX_PARALLEL_WORKERS:]
        _retire_clones_async(clones)
    with _SCREENER_ADMISSION_LOCK:
        _SCREENER_ACTIVE_SCANS.discard(lease)
        if not _SCREENER_ACTIVE_SCANS and _CLONE_DEFERRED_CLOSE:
            deferred = list(_CLONE_DEFERRED_CLOSE)
            _CLONE_DEFERRED_CLOSE.clear()
            # Publish retirement ownership before active=0 becomes visible to
            # shutdown. This closes the detach -> marker handoff window.
            _retire_clones_async(deferred)


def _close_clone_or_queue(clone) -> bool:
    """Close a detached clone, retaining explicit failures for shutdown."""
    closed = _close_clone(clone)
    if closed is False:
        with _CLONE_POOL_LOCK:
            if not any(clone is prior for prior in _CLONE_CLOSE_RETRY):
                _CLONE_CLOSE_RETRY.append(clone)
    return closed is not False


def _close_detached_clones(clones: list) -> None:
    """Retain the unfinished part of a managed close batch on interruption."""
    for index, clone in enumerate(clones):
        try:
            _close_clone_or_queue(clone)
        except BaseException:
            with _CLONE_POOL_LOCK:
                _retain_clone_close_retries_locked(clones[index:])
            return


def _shutdown_clone_pool() -> None:
    """Synchronous compatibility helper used by focused pool tests."""
    with _CLONE_POOL_LOCK:
        clones = list(_CLONE_POOL)
        clones.extend(_CLONE_CLOSE_RETRY)
        _CLONE_POOL.clear()
        _CLONE_CLOSE_RETRY.clear()
        _CLONE_POOL_KEY["source"] = None
        _CLONE_POOL_KEY["generation"] = None
    with _SCREENER_ADMISSION_LOCK:
        clones.extend(_CLONE_DEFERRED_CLOSE)
        _CLONE_DEFERRED_CLOSE.clear()
    for c in clones:
        _close_clone(c)


def _run_screener_shutdown_generation(state: dict[str, object]) -> None:
    """Perform potentially blocking close/file I/O outside the caller."""
    result = False
    try:
        with _CLONE_POOL_LOCK:
            retries = [retirement for retirement, drain in _CLONE_EXECUTOR_DRAINS.items()
                       if _executor_drain_needs_worker(drain)]
            for retirement in retries:
                _CLONE_EXECUTOR_DRAINS[retirement]["worker"] = threading.current_thread()
        for retirement in retries:
            _complete_executor_retirement(retirement)
        with _CLONE_RETIREMENTS_CHANGED:
            if not _CLONE_RETIREMENTS_CHANGED.wait_for(
                lambda: not _CLONE_RETIREMENTS,
                timeout=max(0.0, state["deadline"] - time.monotonic()),
            ):
                return
        with _SCREENER_ADMISSION_LOCK:
            deferred = list(_CLONE_DEFERRED_CLOSE)
            _CLONE_DEFERRED_CLOSE.clear()
        with _CLONE_POOL_LOCK:
            retirements_pending = bool(_CLONE_RETIREMENTS)
            if not retirements_pending:
                clones = list(_CLONE_POOL)
                clones.extend(_CLONE_CLOSE_RETRY)
                clones.extend(deferred)
                _CLONE_POOL.clear()
                _CLONE_CLOSE_RETRY.clear()
                _CLONE_POOL_KEY["source"] = None
                _CLONE_POOL_KEY["generation"] = None
        if retirements_pending:
            with _SCREENER_ADMISSION_LOCK:
                _CLONE_DEFERRED_CLOSE.extend(deferred)
            return

        _close_detached_clones(clones)
        with _CLONE_POOL_LOCK:
            clones_closed = not _CLONE_CLOSE_RETRY and not _CLONE_RETIREMENTS

        # The failure backoff is part of the screener's restart behavior.
        # Persistence may include a bounded portalocker wait, so it belongs to
        # this owned worker rather than the bot's shutdown caller.
        with _fail_cache_lock:
            pending_flush = _fail_cache_flush_future
        if pending_flush is not None:
            try:
                pending_flush.exception()
            except CancelledError:
                pass
        cache_persisted = flush_fail_cache_at_exit()
        result = clones_closed and cache_persisted
    finally:
        state["result"] = result
        done = state.get("done")
        if isinstance(done, threading.Event):
            done.set()


def _screener_shutdown_state_unresolved(state: dict[str, object] | None) -> bool:
    if state is None:
        return False
    done = state.get("done")
    if not isinstance(done, threading.Event) or not done.is_set():
        return True
    worker = state.get("thread")
    if worker is None:
        return False
    try:
        return bool(worker.is_alive())
    except BaseException:
        return True


def shutdown_screener_resources(timeout: float = 1.0) -> bool:
    """Terminally close screener resources within one end-to-end deadline."""
    global _CLONE_POOL_TERMINAL, _SCREENER_SHUTDOWN_STATE
    if type(timeout) not in (int, float):
        return False
    try:
        requested_timeout = float(timeout)
    except Exception:
        return False
    if not math.isfinite(requested_timeout):
        return False
    budget = min(max(0.0, requested_timeout), threading.TIMEOUT_MAX)
    deadline = time.monotonic() + budget

    if not _SCREENER_ADMISSION_LOCK.acquire(
        timeout=max(0.0, deadline - time.monotonic())
    ):
        return False
    start_worker = None
    try:
        # Tests may explicitly install a fresh non-terminal lifecycle. In the
        # real process this transition is one-way.
        if not _CLONE_POOL_TERMINAL:
            _SCREENER_SHUTDOWN_STATE = None
        _CLONE_POOL_TERMINAL = True
        _drain_screener_scan_returns_locked()
        if _SCREENER_ACTIVE_SCANS or _SCREENER_STARTUP_OWNER is not None:
            return False
        dispatcher = _SCREENER_RETIREMENT_DISPATCHER
        if dispatcher is not None:
            dispatcher.request_stop()

        state = _SCREENER_SHUTDOWN_STATE
        if state is not None:
            if not _screener_shutdown_state_unresolved(state):
                if state.get("result") is True:
                    return _retirement_dispatcher_stopped(dispatcher)
                _SCREENER_SHUTDOWN_STATE = None
                state = None

        if state is None:
            done = threading.Event()
            state = {"done": done, "result": False, "deadline": deadline}
            try:
                worker = threading.Thread(
                    target=_run_screener_shutdown_generation,
                    args=(state,),
                    name="screener-shutdown",
                    daemon=True,
                )
                state["thread"] = worker
                _SCREENER_SHUTDOWN_STATE = state
            except BaseException:
                if (
                    _SCREENER_SHUTDOWN_STATE is state
                ):
                    _SCREENER_SHUTDOWN_STATE = None
                return False
            start_worker = worker
    finally:
        _SCREENER_ADMISSION_LOCK.release()

    if start_worker is not None:
        try:
            start_worker.start()
        except BaseException as exc:
            # After invoking start(), retain this exact state regardless of
            # ident/liveness visibility; a pre-bootstrap OS thread may own the
            # target already and will publish completion itself.
            if (
                isinstance(exc, Exception)
                and thread_definitely_never_started(start_worker)
            ):
                done.set()
                if _SCREENER_ADMISSION_LOCK.acquire(
                    timeout=max(0.0, deadline - time.monotonic())
                ):
                    try:
                        if _SCREENER_SHUTDOWN_STATE is state:
                            _SCREENER_SHUTDOWN_STATE = None
                    finally:
                        _SCREENER_ADMISSION_LOCK.release()
            return False

    worker = state.get("thread")
    if worker is not None and worker is not threading.current_thread():
        try:
            worker.join(timeout=max(0.0, deadline - time.monotonic()))
        except BaseException:
            return False
    if not _SCREENER_ADMISSION_LOCK.acquire(
        timeout=max(0.0, deadline - time.monotonic())
    ):
        return False
    try:
        return (
            _SCREENER_SHUTDOWN_STATE is state
            and state.get("result") is True
            and not _screener_shutdown_state_unresolved(state)
            and _retirement_dispatcher_stopped(dispatcher)
        )
    finally:
        _SCREENER_ADMISSION_LOCK.release()


def _shutdown_clone_pool_at_exit() -> bool:
    """Bounded interpreter-exit fallback for the managed runtime closer."""
    return shutdown_screener_resources(timeout=1.0)


atexit.register(_shutdown_clone_pool_at_exit)


def _detach_clone_pool_generation(clones: list, source) -> list:
    """Withdraw the calling scan's clones from reuse until its workers exit."""
    checkout = getattr(_SCREENER_SCAN_LOCAL, "checkout", None)
    if checkout is not None and checkout[1] is clones:
        _SCREENER_SCAN_LOCAL.checkout = None
        return clones
    expected = list(clones)
    with _CLONE_POOL_LOCK:
        if _CLONE_POOL_KEY["source"] is not source:
            return []
        if len(_CLONE_POOL) != len(expected) or any(
            current is not prior
            for current, prior in zip(_CLONE_POOL, expected, strict=True)
        ):
            return []
        detached = list(_CLONE_POOL)
        _CLONE_POOL.clear()
        _CLONE_POOL_KEY["source"] = None
        _CLONE_POOL_KEY["generation"] = None
        return detached


def _retire_clone_pool_after(clones: list, futures) -> None:
    """Close detached clones only after every submitted worker has stopped."""
    clones = list(clones)
    pending = list(dict.fromkeys(futures))
    if not clones:
        return
    if not pending:
        for clone in clones:
            _close_clone_or_queue(clone)
        return

    remaining = [len(pending)]
    close_lock = threading.Lock()
    retirement = object()
    with _CLONE_POOL_LOCK:
        _CLONE_RETIREMENTS.add(retirement)

    def _worker_done(_future) -> None:
        to_close = None
        with close_lock:
            remaining[0] -= 1
            if remaining[0] == 0:
                to_close = clones
        if to_close is not None:
            for clone in to_close:
                _close_clone_or_queue(clone)
            _finish_clone_retirement(retirement)

    for future in pending:
        future.add_done_callback(_worker_done)


def _complete_executor_retirement(retirement: object) -> None:
    with _CLONE_POOL_LOCK:
        drain = _CLONE_EXECUTOR_DRAINS.get(retirement)
        if drain is None or drain["worker"] is not threading.current_thread() or drain["running"]:
            return
        drain["running"] = True
    try:
        executor = drain["executor"]
        if executor is not None:
            executor.shutdown(wait=True, cancel_futures=drain["cancel_futures"])
        while drain["clones"]:
            _close_clone_or_queue(drain["clones"][-1])
            drain["clones"].pop()
    except BaseException:
        with _CLONE_POOL_LOCK:
            drain["running"] = False
            drain["worker"] = None
        return
    with _CLONE_POOL_LOCK:
        del _CLONE_EXECUTOR_DRAINS[retirement]
        _finish_clone_retirement(retirement)


def _register_executor_drain_locked(retirement, drain) -> None:
    _CLONE_RETIREMENTS.add(retirement)
    _CLONE_EXECUTOR_DRAINS[retirement] = drain


def _executor_drain(executor, clones, *, cancel_futures, deferred) -> dict:
    return {"executor": executor, "clones": clones, "worker": None, "running": False,
            "cancel_futures": cancel_futures, "deferred": deferred}


def _executor_drain_needs_worker(drain) -> bool:
    worker = drain["worker"]
    return not drain["running"] and (worker is None or worker is drain.get("failed_worker"))


def _start_executor_retirement(retirement, *, wait_for_pool) -> None:
    if not _CLONE_POOL_LOCK.acquire(blocking=wait_for_pool):
        return
    try:
        drain = _CLONE_EXECUTOR_DRAINS.get(retirement)
        if drain is None or not _executor_drain_needs_worker(drain):
            return
        try:
            worker = threading.Thread(target=_complete_executor_retirement, args=(retirement,),
                                      name="screener-executor-retirement", daemon=True)
        except Exception:
            return  # The owned shutdown worker can retry an unstarted drain.
        drain["worker"] = worker
        drain.pop("failed_worker", None)
    finally:
        _CLONE_POOL_LOCK.release()
    try:
        worker.start()
    except BaseException as error:
        # Only a worker which has not claimed this exact drain can be replaced.
        # Publish the start failure while preserving the exact worker identity.
        drain["failed_worker"] = worker
        if not isinstance(error, Exception):
            raise


class _RetirementDispatcher:
    def __init__(self):
        self.wake = SimpleQueue()
        self.done = threading.Event()
        self.scheduled = True
        self.stopping = False
        self.stop_signalled = False
        self.thread = threading.Thread(target=self.run, name="screener-retirement-dispatch", daemon=True)
        self.wake.put(None)

    def request_stop(self) -> None:
        self.stopping = True
        if not self.stop_signalled and not self.done.is_set():
            self.wake.put(None)
            self.stop_signalled = True

    def run(self) -> None:
        try:
            while True:
                self.wake.get()
                with _CLONE_POOL_LOCK:
                    self.scheduled = False
                    if self.stopping:
                        return
                    pending = [retirement for retirement, drain in _CLONE_EXECUTOR_DRAINS.items()
                               if drain["deferred"] and _executor_drain_needs_worker(drain)]
                for retirement in pending:
                    if self.stopping:
                        return
                    try:
                        _start_executor_retirement(retirement, wait_for_pool=True)
                    except BaseException:
                        # The registry retains the failed start for a retry or shutdown.
                        log_event("Screener executor retirement start interrupted", "WARN")
        finally:
            self.done.set()


def prepare_screener_executor_retirement() -> None:
    """Start the process-owned dispatcher before the deadline-bound scanner."""
    global _SCREENER_RETIREMENT_DISPATCHER
    with _SCREENER_ADMISSION_LOCK:
        if _CLONE_POOL_TERMINAL or _SCREENER_RETIREMENT_DISPATCHER is not None:
            return
        dispatcher = _RetirementDispatcher()
        _SCREENER_RETIREMENT_DISPATCHER = dispatcher
    start = dispatcher.thread.start
    try:
        start()
    except BaseException as error:
        if (isinstance(error, Exception) and getattr(start, "__func__", None) is _NATIVE_THREAD_START
                and thread_definitely_never_started(dispatcher.thread)):
            dispatcher.done.set()
        raise


def _wake_retirement_dispatcher_locked() -> None:
    dispatcher = _SCREENER_RETIREMENT_DISPATCHER
    if dispatcher is not None and not dispatcher.stopping and not dispatcher.scheduled and not dispatcher.done.is_set():
        dispatcher.wake.put(None)
        dispatcher.scheduled = True


def _retirement_dispatcher_stopped(dispatcher) -> bool:
    return dispatcher is None or (dispatcher.done.is_set() and not dispatcher.thread.is_alive())


def _retire_screener_executor(exchange, clones, executor, *, cancel_futures=True, handoff=None) -> None:
    """Transfer an executor, including submissions absent from the Future map."""
    lease = getattr(_SCREENER_SCAN_LOCAL, "lease", None) if handoff is not None else None
    checkout = getattr(_SCREENER_SCAN_LOCAL, "checkout", None)
    deferred = lease is not None and checkout is not None and checkout[1] is clones
    retired = clones if deferred else _detach_clone_pool_generation(clones, exchange)
    if not retired and handoff is None:
        return
    retirement = object()
    drain = _executor_drain(executor, list(retired), cancel_futures=cancel_futures, deferred=deferred)
    if deferred:
        # This lease was registered before the executor could acquire a clone.
        # Publish its drain before removing the checkout from the return path.
        lease.executor_return = (retirement, drain)
        _SCREENER_SCAN_LOCAL.checkout = None
        handoff[0] = True
    if not _CLONE_POOL_LOCK.acquire(blocking=not deferred):
        try_signal_executor_shutdown(executor)
        return
    try:
        _register_executor_drain_locked(retirement, drain)
        if deferred:
            lease.executor_return = None
            _wake_retirement_dispatcher_locked()
        elif handoff is not None:
            handoff[0] = True
    finally:
        _CLONE_POOL_LOCK.release()
    if not deferred:
        _start_executor_retirement(retirement, wait_for_pool=True)


def _screener_retirement_capacity_available(deadline_monotonic) -> bool:
    """Account for active leases and detached drains while holding Admission."""
    bounded = deadline_monotonic is not None
    active = len(_SCREENER_ACTIVE_SCANS)
    if not _CLONE_EXECUTOR_DRAINS:
        return not bounded or active < _SCREENER_GENERATION_CAPACITY
    if not _CLONE_POOL_LOCK.acquire(blocking=False):
        return not bounded
    try:
        drains = _CLONE_EXECUTOR_DRAINS.values()
        dispatcher = _SCREENER_RETIREMENT_DISPATCHER
        if dispatcher is None or dispatcher.done.is_set():
            # Without a dispatcher, deferred work belongs to managed shutdown.
            if bounded and any(drain["deferred"] for drain in drains):
                return False
        elif not bounded or time.monotonic() < deadline_monotonic:
            if any(drain["deferred"] and _executor_drain_needs_worker(drain) for drain in drains):
                # A rejected scan can still retry a failed worker start.
                _wake_retirement_dispatcher_locked()
        return not bounded or active + len(_CLONE_EXECUTOR_DRAINS) < _SCREENER_GENERATION_CAPACITY
    finally:
        _CLONE_POOL_LOCK.release()


def _begin_startup_clone_pool(owner):
    global _SCREENER_STARTUP_OWNER
    if not _SCREENER_ADMISSION_LOCK.acquire(blocking=False):
        return False
    try:
        _drain_screener_scan_returns_locked()
        if _CLONE_POOL_TERMINAL or _SCREENER_ACTIVE_SCANS or _SCREENER_STARTUP_OWNER is not None:
            return False
        _SCREENER_STARTUP_OWNER = owner
        return True
    finally:
        _SCREENER_ADMISSION_LOCK.release()


def _end_startup_clone_pool(owner):
    global _SCREENER_STARTUP_OWNER
    if _SCREENER_STARTUP_OWNER is owner:
        with _SCREENER_ADMISSION_LOCK:
            _SCREENER_STARTUP_OWNER = None


def _publish_startup_clone_pool(exchange, prepared, owner):
    """Transfer witnessed startup clones from the sole admitted owner."""
    if not prepared or not _SCREENER_ADMISSION_LOCK.acquire(blocking=False):
        return False
    try:
        if not _CLONE_POOL_LOCK.acquire(blocking=False):
            return False
        try:
            if (_CLONE_POOL_TERMINAL or _SCREENER_ACTIVE_SCANS or _SCREENER_STARTUP_OWNER is not owner
                    or _CLONE_POOL_KEY["source"] is not None or _CLONE_POOL):
                return False
            try:
                _CLONE_POOL[:] = prepared
                _CLONE_POOL_KEY.update(source=exchange, generation=object())
                prepared.clear()
            except BaseException:
                if prepared:
                    _CLONE_POOL.clear()
                    _CLONE_POOL_KEY["source"] = None
                    _CLONE_POOL_KEY["generation"] = None
                raise
            return True
        finally:
            _CLONE_POOL_LOCK.release()
    finally:
        _SCREENER_ADMISSION_LOCK.release()


def _get_clone_pool(exchange, n_workers: int, *, deadline_monotonic: float | None = None) -> list:
    """Return a clone pool of at LEAST ``n_workers`` size, keyed on the source
    exchange identity. Reuses across calls so we don't churn sockets.

    Strategy:
      First call (empty pool or different exchange):
          create n_workers clones, store them, return them.
      Subsequent call needing more workers:
          add the difference to the existing pool.
      Subsequent call needing same or fewer workers:
          slice the existing pool.

    An admitted scan checks out its selection until it returns or retires it.
    Idle clones live until managed process shutdown (with atexit as fallback).
    If the source exchange object changes
    (e.g. user reconnected), we drop the old pool and rebuild.
    """
    old = []
    abandoned = []
    retire_retries = False
    build_error = None
    selected = []
    lease = getattr(_SCREENER_SCAN_LOCAL, "lease", None) if deadline_monotonic is not None else None
    # An already admitted public scan remains entitled to finish after the
    # terminal transition. Direct/private pool admission after shutdown does
    # not acquire that lease and is rejected.
    if _CLONE_POOL_TERMINAL and not getattr(
        _SCREENER_SCAN_LOCAL, "active", False
    ):
        raise RuntimeError("screener resources are shutting down")

    def has_scan_time():
        return deadline_monotonic is None or time.monotonic() < deadline_monotonic

    with receipt_admission_lock(_CLONE_BUILD_LOCK, deadline_monotonic) as may_build:
        if not may_build:
            return []
        with receipt_admission_lock(_CLONE_POOL_LOCK, deadline_monotonic) as may_read:
            if not may_read:
                return []
            source = _CLONE_POOL_KEY["source"]
            generation = _CLONE_POOL_KEY["generation"]
            replacing = source is not exchange
            needed = max(0, n_workers if replacing else n_workers - len(_CLONE_POOL))

        # Constructors can perform substantial SDK work. An admitted scan
        # returning a lease must remain able to take the pool lock here.
        built = []
        if lease is not None and needed:
            lease.pending_builds.append(built)
        try:
            for _ in range(needed):
                if not has_scan_time():
                    break
                built.append(_clone_exchange(exchange))
        except Exception as exc:
            build_error = exc
        except BaseException:
            if lease is None:
                with _CLONE_POOL_LOCK:
                    _CLONE_CLOSE_RETRY.extend(built)
            raise

        publish_deadline = deadline_monotonic if lease is not None else None
        with receipt_admission_lock(_CLONE_POOL_LOCK, publish_deadline) as may_publish:
            if not may_publish:
                if build_error is not None:
                    raise build_error
                return []
            current = (source is _CLONE_POOL_KEY["source"] and generation is _CLONE_POOL_KEY["generation"]
                       and (not _CLONE_POOL_TERMINAL or getattr(_SCREENER_SCAN_LOCAL, "active", False)))
            if not current:
                abandoned = built
            elif replacing:
                # A failed or late replacement leaves the previous generation intact.
                if build_error is not None or not has_scan_time():
                    abandoned = built
                else:
                    old = list(_CLONE_POOL)
                    _CLONE_POOL[:] = built
                    _CLONE_POOL_KEY["source"] = exchange
                    _CLONE_POOL_KEY["generation"] = object()
            else:
                # A scan may have returned clones while we built the extension.
                slots = max(0, n_workers - len(_CLONE_POOL))
                if has_scan_time():
                    _CLONE_POOL.extend(built[:slots])
                    abandoned = built[slots:]
                else:
                    abandoned = built

            if current and build_error is None and has_scan_time():
                # Rebuilding the pool also drains completed clones which a
                # deadline-bound lease could not retire on its return path.
                retire_retries = bool(built and _CLONE_CLOSE_RETRY)
                selected = list(_CLONE_POOL[:n_workers])
                if selected and getattr(_SCREENER_SCAN_LOCAL, "active", False):
                    del _CLONE_POOL[:len(selected)]
                    _SCREENER_SCAN_LOCAL.checkout = (_CLONE_POOL_KEY["generation"], selected)
            if lease is not None:
                built[:] = abandoned
                lease.displaced_clones.extend(old)
    if lease is not None:
        displaced = None
        if lease.displaced_clones and _SCREENER_ADMISSION_LOCK.acquire(blocking=False):
            try:
                if len(_SCREENER_ACTIVE_SCANS) == 1:
                    # Further admissions can only see the new generation.
                    displaced = lease.displaced_clones
            finally:
                _SCREENER_ADMISSION_LOCK.release()
        if retire_retries or displaced:
            _retire_clones_async([], include_retries=retire_retries, displaced=displaced,
                                 deadline_monotonic=deadline_monotonic)
        if build_error is not None:
            raise build_error
        return selected if has_scan_time() else []
    if deadline_monotonic is not None and abandoned:
        if retire_retries:
            _retire_clones_async(abandoned, include_retries=True)
        else:
            _retire_clones_async(abandoned)
        abandoned = []
    elif retire_retries:
        _retire_clones_async([], include_retries=True)
    for clone in abandoned:
        _close_clone_or_queue(clone)
    if build_error is not None:
        raise build_error
    # A concurrent older scan may still use the replaced source generation.
    # Hold those clones until every admitted scan has released its lease.
    if old:
        with _SCREENER_ADMISSION_LOCK:
            if len(_SCREENER_ACTIVE_SCANS) > 1:
                _CLONE_DEFERRED_CLOSE.extend(old)
                old = []
            elif deadline_monotonic is not None:
                _retire_clones_async(old)
                old = []
    # Close old sessions after releasing both ownership locks.
    for clone in old:
        _close_clone_or_queue(clone)
    return selected


def _apply_quality_filters(
    candidates: "pd.DataFrame",
    results: dict,
    direction: str,
    is_futures_market: bool,
    quiet_market: bool = False,
) -> "pd.DataFrame":
    """Apply direction-aware indicator quality filters to screener candidates.

    Populates RSI/MACD/ATR/ columns from ``results`` dict, then gates
    on each indicator in the direction-appropriate direction:

    LONG  : MACD > 0  (bullish momentum),  RSI not overbought on all TFs,
            vol-surge  threshold, body-ratio  0.30, ATR 1-8%, EMA  -1%.
    SHORT : MACD < 0  (bearish momentum),  RSI not already oversold (> 25),
            vol-surge  threshold (confirmed dump), body-ratio  0.30,
            ATR 1-8%, EMA  1% (price at/below EMA = bearish context).

    ``quiet_market`` lowers the vol_surge threshold from 1.3 to 1.15 when
    market is in NEUTRAL regime with flat BTC. In quiet phases nothing
    reaches 1.3 because the 20-period avg is itself elevated by recent
    dumping  relative surges are smaller. Without this adjustment, spot
    bots can scan for 8+ hours with 0 trades.
    """
    def _valid_rsi(payload) -> bool:
        if not isinstance(payload, dict):
            return False
        value = payload.get("rsi")
        if isinstance(value, bool):
            return False
        try:
            parsed = float(value)
        except (TypeError, ValueError, OverflowError):
            return False
        return math.isfinite(parsed) and 0.0 <= parsed <= 100.0

    complete_symbols = {
        sym
        for sym in candidates["symbol"]
        if all(
            _valid_rsi(results.get((sym, timeframe)))
            for timeframe in ("15m", "1h", "4h")
        )
    }
    candidates = candidates[candidates["symbol"].isin(complete_symbols)].copy()

    rsi_15, rsi_1h, rsi_4h = [], [], []
    macd_1h, atr_1h, ema_1h, vsurge_1h, body_1h, cdir_1h = [], [], [], [], [], []
    for sym in candidates["symbol"]:
        rsi_15.append(results.get((sym, "15m"), {}).get("rsi", 50.0))
        rsi_1h.append(results.get((sym, "1h"), {}).get("rsi", 50.0))
        rsi_4h.append(results.get((sym, "4h"), {}).get("rsi", 50.0))
        r1h = results.get((sym, "1h"), {})
        macd_1h.append(r1h.get("macd_hist", 0.0))
        atr_1h.append(r1h.get("atr_pct", 0.0))
        ema_1h.append(r1h.get("ema_ratio", 0.0))
        vsurge_1h.append(r1h.get("vol_surge", 1.0))
        body_1h.append(r1h.get("body_ratio", 1.0))
        cdir_1h.append(r1h.get("candle_dir", 0.0))

    candidates = candidates.copy()
    candidates["rsi_15m"] = rsi_15
    candidates["rsi_1h"] = rsi_1h
    candidates["rsi_4h"] = rsi_4h
    candidates["macd_hist"] = macd_1h
    candidates["atr_pct"] = atr_1h
    candidates["ema_ratio"] = ema_1h
    candidates["vol_surge"] = vsurge_1h
    candidates["body_ratio"] = body_1h
    candidates["candle_dir"] = cdir_1h

    top = candidates.copy()
    before = len(top)
    vol_threshold = 1.15 if quiet_market else 1.3

    if direction == "long":
        top = top[top["macd_hist"] > 0].copy()
        after_macd = len(top)
        top = top[top["vol_surge"] >= vol_threshold].copy()
        after_vol = len(top)
        top = top[(top["atr_pct"] >= 1.0) & (top["atr_pct"] <= 8.0)].copy()
        after_atr = len(top)
        if not is_futures_market:
            top = top[top["ema_ratio"] >= -1.0].copy()
        after_ema = len(top)
        top = top[top["body_ratio"] >= 0.30].copy()
        after_body = len(top)

    else:  # short
        # MACD < 0 : bearish momentum confirmed
        top = top[top["macd_hist"] < 0].copy()
        after_macd = len(top)
        # vol_surge for SHORT: falling coins in a quiet bear market often have
        # NO volume spike  they bleed down, unlike pumps. So SHORT uses a
        # separate, lower threshold, tunable via FUT_SHORT_VOL_SURGE (default
        # 1.0 = no spike required, just non-declining volume). LONG is untouched.
        # Never make SHORT stricter than LONG  clamp to the LONG threshold.
        short_vol = min(FUT_SHORT_VOL_SURGE, vol_threshold)
        top = top[top["vol_surge"] >= short_vol].copy()
        after_vol = len(top)
        # ATR range: same (need reasonable volatility to trade)
        top = top[(top["atr_pct"] >= 1.0) & (top["atr_pct"] <= 8.0)].copy()
        after_atr = len(top)
        # EMA  1% : price at or below 1h EMA = bearish structural context.
        top = top[top["ema_ratio"] <= 1.0].copy()
        after_ema = len(top)
        # body_ratio  0.30 + red close: real red candle, not just a wick
        top = top[(top["body_ratio"] >= 0.30) & (top["candle_dir"] < 0)].copy()
        after_body = len(top)
        # RSI guard: don't short already-oversold coins (extreme
        # capitulation-bounce candidates, poor SHORT entries). OR-logic:
        # reject if RSI < 30 on 1h OR < 25 on 15m.
        top = top[~((top["rsi_1h"] < 30) | (top["rsi_15m"] < 25))].copy()
        after_rsi = len(top)
        # Additional 24h change guard for SHORTs: don't short coins that have
        # ALREADY dumped heavily  they're more likely to bounce than keep
        # falling, and the RSI guard misses them when RSI is still mid-range.
        # Skip if the coin already dropped > 15% in 24h. The candidate frame
        # carries the 24h move as `change_percent` (built in get_top_momentum_coins);
        # the old `change`/`percentage` names never existed here, so this guard
        # was silently dead and already-crashed coins passed straight to SHORTs.
        if "change_percent" in top.columns:
            top = top[top["change_percent"] >= -15.0].copy()
        after_dump = len(top)

    label = direction.upper()
    if before > 0:
        if direction == "long":
            log_event(
                f"Quality filters [{label}]: {before} -> MACD:{after_macd} -> "
                f"Vol:{after_vol} -> ATR:{after_atr} -> EMA:{after_ema} -> "
                f"Body:{after_body}",
                "INFO",
            )
        else:
            log_event(
                f"Quality filters [{label}]: {before} -> MACD:{after_macd} -> "
                f"Vol:{after_vol} -> ATR:{after_atr} -> EMA:{after_ema} -> "
                f"Body:{after_body} -> RSI-guard:{after_rsi} -> "
                f"Dump-guard:{after_dump}",
                "INFO",
            )

    return top


def _score_candidates(
    top_coins: "pd.DataFrame",
    bot_name: str,
    direction: str,
    *,
    deadline_monotonic: float | None = None,
) -> "pd.DataFrame":
    """Composite scoring (vol + RSI + history).  Direction-aware RSI bracket
    AND direction-filtered historical win-rate."""
    try:
        hist_wr: dict = {}
        if bot_name:
            from core.database import get_symbol_winrates

            # Pass direction so the win-rate query only counts past trades
            # of the SAME side. Mixing LONG and SHORT history for the
            # same coin produced misleading composite scores  a BTC
            # that wins 70% of shorts and loses 70% of longs would
            # otherwise score 50% for both directions.
            hist_wr = get_symbol_winrates(
                bot_name,
                list(top_coins["symbol"]),
                days=30,
                direction=direction.upper(),
                **({"deadline_monotonic": deadline_monotonic} if deadline_monotonic is not None else {}),
            )

        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()

        if direction == "long":

            def _rsi_score(rsi: float) -> float:
                if 45 <= rsi <= 65:
                    return 1.0
                if 65 < rsi <= 75:
                    return 0.5
                if 30 <= rsi < 45:
                    return 0.75
                return 0.0
        else:  # short: ideal RSI is overextended (55-80 range)

            def _rsi_score(rsi: float) -> float:
                if 55 <= rsi <= 75:
                    return 1.0  # overbought  prime short
                if 75 < rsi <= 85:
                    return 0.7  # very overbought
                if 40 <= rsi < 55:
                    return 0.5  # neutral, acceptable
                return 0.0

        vol_norm = top_coins["vol_surge"].clip(upper=6) / 6
        rsi_scores = top_coins["rsi_1h"].apply(_rsi_score)
        hist_scores = top_coins["symbol"].map(lambda s: hist_wr.get(s, 0.5))

        top_coins = top_coins.copy()
        top_coins["composite_score"] = (
            vol_norm * 0.40 + rsi_scores * 0.30 + hist_scores * 0.30
        )
        top_coins = top_coins.sort_values("composite_score", ascending=False)
        top_syms = list(top_coins["symbol"].head(3))
        log_event(
            f"Symbol scoring [{direction.upper()}]: "
            f"vol 40% + RSI 30% + history 30% -> top picks: {top_syms}",
            "INFO",
        )
    except Exception as score_err:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        log_event(f"Symbol scoring skipped ({score_err})", "WARN")

    return top_coins


@contextmanager
def owned_public_transport_timeout(exchange, bound_fetch, deadline_monotonic):
    """Cap the current thread's CCXT clone timeout for one public request."""
    if deadline_monotonic is None:
        yield True
        return
    from bot_utils.funding_schedule import _native_receiver

    receiver, local, _ = _native_receiver(exchange)
    if local is None:
        # A raw exchange can be shared. Its transport settings are not ours.
        yield True
        return
    if getattr(bound_fetch, "__self__", None) is not receiver:
        raise ValueError("public request receiver changed before dispatch")
    remaining_ms = int((deadline_monotonic - time.monotonic()) * 1000)
    if remaining_ms <= 0:
        yield False
        return
    timeout = receiver.timeout
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("public request receiver timeout unavailable")
    receiver.timeout = min(timeout, remaining_ms)
    try:
        from config.native_tls_policy import bound_public_read_transport

        with bound_public_read_transport(receiver, deadline_monotonic):
            yield True
    finally:
        receiver.timeout = timeout


def _get_top_momentum_coins_impl(
    limit: int = 5,
    exchange=None,
    min_pump: float = 3.0,
    bot_name: str = "",
    direction: str = "long",
    quiet_market: bool = False,
    *,
    deadline_monotonic: float | None = None,
) -> "pd.DataFrame":
    """Screen market for high-momentum LONG and/or SHORT candidates.

    Parameters
    ----------
    direction : "long" | "short" | "both"
        "long"  current behaviour: coins that PUMPED  min_pump%.
        "short"  coins that DUMPED  min_pump% (|change|  min_pump,
                  negative).  Indicator filters are inverted.
        "both"  runs both pipelines on a single ticker fetch.  Result
                  has a ``screener_direction`` column ("LONG" / "SHORT").
                  Spot and TREND/SPOT bots should always pass
                  "long" (default).  The FUTURES bot passes "both" so it
                  can find short candidates even in a BEAR market.
    quiet_market : bool
        Set by the bot when market regime is NEUTRAL with flat BTC.
        Lowers vol_surge threshold from 1.3 to 1.15 so spot bots can
        find candidates in low-volatility periods.
    """
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()
    if exchange is None:
        from config.exchange_config import get_spot_exchange_connection

        exchange = get_spot_exchange_connection()

    # Reset per-scan per-bot fail counter
    with receipt_admission_lock(_sym_scan_lock, deadline_monotonic) as acquired:
        if not acquired:
            return pd.DataFrame()
        keys_to_drop = [k for k in _sym_scan_fails if k[0] == bot_name]
        for k in keys_to_drop:
            _sym_scan_fails.pop(k, None)

    directions = ["long", "short"] if direction == "both" else [direction]

    move_sign = "" if direction == "both" else ("+" if "long" in directions else "-")
    log_event(
        f"Scanning market (15m, 1h, 4h) | Min move: {move_sign}{min_pump}% "
        f"| Direction: {direction.upper()} ...",
        "SCAN",
    )

    try:
        from bot_utils.api_budget import (
            ApiCallReservation,
            record_api_error,
            try_consume_api_call,
        )

        budget_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
        reservation = try_consume_api_call(
            "screener_fetch_tickers",
            return_reservation=True,
            **budget_options,
        )
    except Exception as exc:
        if (isinstance(exc, TimeoutError) and deadline_monotonic is not None
                and time.monotonic() >= deadline_monotonic):
            return pd.DataFrame()
        log_event(
            f"Ticker fetch skipped: API budget gate unavailable "
            f"({type(exc).__name__})",
            "WARN",
        )
        return pd.DataFrame()
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()
    if not reservation:
        log_event("Ticker fetch skipped: API budget exhausted", "WAIT")
        return pd.DataFrame()

    from trading.spot_upstream_capture import screener_upstream_data,observe_public_call,record_spot_tickers,record_spot_ticker_selection,consume_spot_indicators
    from trading.original_trend_worker_capture import (register_original_spot_pool_future,
        enter_original_spot_pool_data,finish_original_spot_pool_data,consume_original_spot_pool_data)
    upstream=screener_upstream_data()
    capture = active_futures_market_capture()
    dispatch_veto = None
    try:
        original_tickers_fetch=exchange.fetch_tickers
        observer = (nullcontext() if capture is None else
                    capture.observe_original_futures_public_call(exchange, 'fetch_tickers', original_tickers_fetch))
        with observer as native_trace:
            with observe_public_call(upstream,exchange,'fetch_tickers') as upstream_ticker_call:
                if getattr(native_trace, "pre_dispatch_aborted", False) is True:
                    transport = nullcontext(False)
                else:
                    transport = owned_public_transport_timeout(exchange, original_tickers_fetch, deadline_monotonic)
                with transport as within_budget:
                    if not within_budget or (deadline_monotonic is not None and time.monotonic() >= deadline_monotonic):
                        dispatch_veto = TimeoutError("screener scan deadline expired before ticker dispatch")
                        if native_trace is not None:
                            native_trace.scan_dispatch_veto = dispatch_veto
                        raise dispatch_veto
                    tickers = original_tickers_fetch()
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        if capture is not None:
            capture.record_original_futures_screener_tickers(exchange,tickers)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        record_spot_tickers(upstream,upstream_ticker_call,tickers)
        if not isinstance(tickers, dict) or any(
            not isinstance(symbol, str)
            or not isinstance(ticker, dict)
            or not explicit_trade_symbol_matches(ticker, symbol)
            for symbol, ticker in tickers.items()
        ):
            raise TypeError("screener ticker fetch returned invalid payload")
    except Exception as e:
        if e is dispatch_veto:
            return pd.DataFrame()
        if isinstance(reservation, ApiCallReservation):
            try:
                record_api_error(
                    "screener_fetch_tickers", reservation,
                    reservation_deadline_monotonic=deadline_monotonic,
                )
            except Exception:
                pass
        log_event(f"Ticker fetch failed: {e}", "WARN")
        return pd.DataFrame()

    # Keep the completed fetch and capture, but skip candidate processing once
    # the scan can no longer start its indicator workers.
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()

    is_futures_market = any(_is_futures_symbol(s) for s in tickers)
    min_volume = MIN_VOLUME_USDT_FUTURES if is_futures_market else MIN_VOLUME_USDT_SPOT

    if is_futures_market:
        log_event(
            f"Futures market detected (vol-threshold: {min_volume:,} USDT)", "INFO"
        )

    markets = getattr(exchange, "markets", None) or {}

    #  Collect raw ticker data, direction-filtered
    long_data: list = []
    short_data: list = []
    seen_total = seen_usdt = 0
    rej_no_vol = rej_no_pct = rej_volume = rej_stock = rej_new = 0

    for symbol, ticker in tickers.items():
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        seen_total += 1
        if not _is_usdt_pair(symbol):
            continue
        seen_usdt += 1

        try:
            record_seen(symbol, **budget_options)
        except SymbolTrackerDeadlineExpired:
            return pd.DataFrame()
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()

        if _is_stock_token(symbol, markets) or _is_noncrypto(symbol):
            rej_stock += 1
            continue
        try:
            too_new = _is_too_new(symbol, markets, **budget_options)
        except TimeoutError:
            return pd.DataFrame()
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        if too_new:
            rej_new += 1
            continue

        qv = safe_positive_float(ticker.get("quoteVolume"), 0.0)
        last = safe_positive_float(ticker.get("last"), 0.0)
        if last <= 0:
            last = safe_positive_float(ticker.get("close"), 0.0)
        if qv <= 0 and last > 0:
            bv = safe_positive_float(ticker.get("baseVolume"), 0.0)
            if bv > 0:
                qv = safe_positive_float(bv * last, 0.0)
        if qv <= 0 or last <= 0:
            rej_no_vol += 1
            continue
        raw_pct = ticker.get("percentage")
        if raw_pct is None or isinstance(raw_pct, bool):
            rej_no_pct += 1
            continue
        try:
            chg = float(raw_pct)
        except Exception:
            rej_no_pct += 1
            continue
        if not math.isfinite(chg):
            rej_no_pct += 1
            continue

        vol = qv
        if vol < min_volume:
            rej_volume += 1
            continue

        entry = {"symbol": symbol, "change_percent": chg, "price": last, "volume": vol}
        record_spot_ticker_selection(upstream,symbol,ticker,entry)

        if "long" in directions:
            if min_pump <= chg <= MAX_24H_PUMP:
                long_data.append(entry)

        if "short" in directions:
            # Mirror: same magnitude threshold, negative direction
            if -MAX_24H_PUMP <= chg <= -min_pump:
                short_data.append(entry)

    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()

    #  Build candidate DataFrames
    pre_limit = min(
        max(limit * SCREENER_PRE_LIMIT_MULT, SCREENER_PRE_LIMIT_MIN),
        SCREENER_PRE_LIMIT_MAX,
    )

    def _make_candidates(coin_data: list, asc: bool) -> "pd.DataFrame":
        if not coin_data:
            return pd.DataFrame()
        df = pd.DataFrame(coin_data)
        return df.sort_values("change_percent", ascending=asc).head(pre_limit).copy()

    long_candidates = _make_candidates(long_data, asc=False)  # top pumpers
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()
    short_candidates = _make_candidates(short_data, asc=True)  # top dumpers

    if long_candidates.empty and short_candidates.empty:
        log_event(
            f"No candidates found ({min_pump}% threshold). "
            f"Diagnostic: total={seen_total}, USDT={seen_usdt}, "
            f"rej stock={rej_stock}, rej new={rej_new}, "
            f"rej vol={rej_volume}, rej no_data={rej_no_vol + rej_no_pct}",
            "WAIT",
        )
        return pd.DataFrame()

    #  Fetch indicators for ALL unique symbols in ONE parallel pass
    all_syms = set()
    if not long_candidates.empty:
        all_syms.update(long_candidates["symbol"])
    if not short_candidates.empty:
        all_syms.update(short_candidates["symbol"])

    tasks = [(sym, tf) for sym in all_syms for tf in _SCREENER_TIMEFRAMES]

    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()
    n_workers = min(MAX_PARALLEL_WORKERS, max(1, len(tasks)))
    clone_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    clones = _get_clone_pool(exchange, n_workers, **clone_options)
    if not clones or (deadline_monotonic is not None and time.monotonic() >= deadline_monotonic):
        return pd.DataFrame()

    _tls = threading.local()
    _clone_counter = [0]
    _counter_lock = threading.Lock()

    def _my_clone():
        c = getattr(_tls, "clone", None)
        if c is not None:
            return c
        with _counter_lock:
            idx = _clone_counter[0] % len(clones)
            _clone_counter[0] += 1
        _tls.clone = clones[idx]
        return clones[idx]

    def _fetch_with_clone(sym, tf):
        clone=_my_clone()
        task=None
        if upstream is not None:
            try:task=enter_original_spot_pool_data(upstream,sym,tf,clone)
            except Exception:pass
        transport = nullcontext()
        if deadline_monotonic is not None:
            from config.native_tls_policy import bound_public_read_transport

            # This scan has checked out the clone until the executor drains.
            transport = bound_public_read_transport(clone, deadline_monotonic)
        with transport:
            result = _safe_get_indicators(
                clone, sym, tf, bot_name, _upstream=task, deadline_monotonic=deadline_monotonic,
            )
        if task is not None:
            try:finish_original_spot_pool_data(task,result)
            except Exception:pass
        return result

    _PER_FUTURE_TIMEOUT_SEC = 30.0
    _GATHER_TIMEOUT_SEC = max(60.0, _PER_FUTURE_TIMEOUT_SEC * 3)

    results: dict = {}
    pool = ThreadPoolExecutor(
        max_workers=n_workers, thread_name_prefix="screener-worker"
    )
    future_map = {}
    bounded_futures = deadline_monotonic is not None and bot_name == "FUTURES"
    clones_retired = False
    flush_queued = False
    executor_handoff = [False] if bounded_futures else None
    try:
        for sym, tf in tasks:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                break
            if capture is not None:
                capture_options = (deadline_monotonic, time.monotonic) if bounded_futures else ()
                future = capture.original_futures_pool_submit(pool, _fetch_with_clone, sym, tf, *capture_options)
            elif bounded_futures:
                future = submit_before_deadline(pool, deadline_monotonic, time.monotonic, _fetch_with_clone, sym, tf)
                if future is NOT_ENQUEUED:
                    break
            else:
                future = pool.submit(_fetch_with_clone, sym, tf)
            if future is None:
                break
            future_map[future]=(sym,tf)
            if upstream is not None:
                try:register_original_spot_pool_future(upstream,pool,future,_fetch_with_clone,sym,tf)
                except Exception:upstream['losses'].add('original_pool_submit_binding_unavailable')
        completed = []
        fallback_ready = set()
        gather_timed_out = False
        gather_timeout = _GATHER_TIMEOUT_SEC
        if future_map and capture is not None:
            gather_timeout = capture.original_futures_screener_gather_limit(
                exchange, deadline_monotonic, _GATHER_TIMEOUT_SEC,
            )
        if deadline_monotonic is not None:
            gather_timeout = min(gather_timeout, max(0.0, deadline_monotonic - time.monotonic()))
        try:
            # Keep receipt emission outside the timed Future collection.
            # extend retains the already yielded Futures when the iterator times out.
            completed.extend(as_completed(future_map, timeout=gather_timeout))
        except FuturesTimeout:
            gather_timed_out = True
            log_event(
                f"Screener gather hit {gather_timeout:.1f}s limit "
                f" some indicators empty",
                "WARN",
            )
            yielded = set(completed)
            for future, (sym, tf) in future_map.items():
                if future in yielded:
                    continue
                if future.done():
                    fallback_ready.add(future)
                    completed.append(future)
                else:
                    results[(sym, tf)] = {}
                    try:
                        future.cancel()
                    except Exception:
                        pass

        for future in completed:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                break
            sym, tf = future_map[future]
            fallback = future in fallback_ready
            try:
                result = future.result(timeout=0 if fallback else _PER_FUTURE_TIMEOUT_SEC)
                results[(sym, tf)] = result
                if capture is not None:
                    capture.consume_original_futures_pool_result(future, result, sym, tf)
                if upstream is not None:
                    try:
                        rows = consume_original_spot_pool_data(upstream, future, result, sym, tf)
                        consume_spot_indicators(upstream, rows, sym, tf, result)
                    except Exception:
                        pass
            except FuturesTimeout:
                results[(sym, tf)] = {}
                if not fallback:
                    log_event(
                        f"Indicator fetch timed out for {sym} {tf} "
                        f"(>{_PER_FUTURE_TIMEOUT_SEC:.0f}s)  using empty",
                        "WARN",
                    )
            except Exception:
                results[(sym, tf)] = {}

        if gather_timed_out:
            # Running futures cannot be cancelled safely. Detach this pool so
            # the next scan gets fresh sessions, but close it only after every
            # worker has actually returned.
            if deadline_monotonic is None:
                _retire_clone_pool_after(_detach_clone_pool_generation(clones, exchange), future_map)
            else:
                # A Future that becomes terminal at the gather timeout runs
                # add_done_callback inline. Keep clone closure off this scan.
                _retire_screener_executor(exchange, clones, pool, handoff=executor_handoff)
            clones_retired = True
        elif deadline_monotonic is not None:
            flush_queued = _queue_fail_cache_flush(
                pool, deadline_monotonic, bounded_executor=bounded_futures,
            )
    except BaseException:
        # A submit/as_completed failure can happen after earlier workers have
        # started. They must not remain attached to the reusable clone pool.
        if not clones_retired and not (executor_handoff and executor_handoff[0]):
            checkout = getattr(_SCREENER_SCAN_LOCAL, "checkout", None)
            if not bounded_futures:
                for future in future_map:
                    try:
                        future.cancel()
                    except Exception:
                        pass
            if bounded_futures or (checkout is not None and clones is checkout[1]):
                _retire_screener_executor(exchange, clones, pool, handoff=executor_handoff)
            else:
                _retire_clone_pool_after(_detach_clone_pool_generation(clones, exchange), future_map)
        raise
    finally:
        if not (executor_handoff and executor_handoff[0]):
            handled = try_signal_executor_shutdown(pool) if bounded_futures else None
            if handled is False:
                _retire_screener_executor(
                    exchange, clones, pool, cancel_futures=not flush_queued, handoff=executor_handoff,
                )
            elif handled is None:
                try:
                    pool.shutdown(wait=False, cancel_futures=not flush_queued)
                except TypeError:
                    pool.shutdown(wait=False)

    # Bounded scans leave file I/O to the executor or the shutdown flush.
    if deadline_monotonic is None:
        with _fail_cache_lock:
            _save_fail_cache_locked(force=True)
    elif time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()

    #  Apply quality filters per direction
    result_frames = []

    if not long_candidates.empty:
        top_long = _apply_quality_filters(
            long_candidates,
            results,
            "long",
            is_futures_market,
            quiet_market=quiet_market,
        )
        if not top_long.empty:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return pd.DataFrame()
            top_long = _score_candidates(top_long, bot_name, "long", **budget_options)
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return pd.DataFrame()
            top_long = top_long.head(limit).copy()
            top_long["screener_direction"] = "LONG"
            result_frames.append(top_long)

    if not short_candidates.empty:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return pd.DataFrame()
        top_short = _apply_quality_filters(
            short_candidates,
            results,
            "short",
            is_futures_market,
            quiet_market=quiet_market,
        )
        if not top_short.empty:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return pd.DataFrame()
            top_short = _score_candidates(top_short, bot_name, "short", **budget_options)
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                return pd.DataFrame()
            top_short = top_short.head(limit).copy()
            top_short["screener_direction"] = "SHORT"
            result_frames.append(top_short)

    if not result_frames or (deadline_monotonic is not None and time.monotonic() >= deadline_monotonic):
        return pd.DataFrame()

    if len(result_frames) == 1:
        return result_frames[0]

    # Merge LONG + SHORT. Use outer-merge on symbol: if the same coin
    # appears in both pipelines (unlikely but possible with volatile alts),
    # keep BOTH rows so the bot's direction logic can pick the stronger.
    combined = pd.concat(result_frames, ignore_index=True)
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        return pd.DataFrame()
    return combined


def get_top_momentum_coins(
    limit: int = 5,
    exchange=None,
    min_pump: float = 3.0,
    bot_name: str = "",
    direction: str = "long",
    quiet_market: bool = False,
    *,
    deadline_monotonic: float | None = None,
) -> "pd.DataFrame":
    """Run one terminally admitted market scan with an owned resource lease."""
    admitted = _begin_screener_scan(deadline_monotonic=deadline_monotonic)
    if admitted is None:
        return pd.DataFrame()
    if not admitted:
        log_event("Screener scan skipped: resources are shutting down", "WAIT")
        return pd.DataFrame()
    try:
        return _get_top_momentum_coins_impl(
            limit=limit,
            exchange=exchange,
            min_pump=min_pump,
            bot_name=bot_name,
            direction=direction,
            quiet_market=quiet_market,
            deadline_monotonic=deadline_monotonic,
        )
    finally:
        _end_screener_scan(deadline_monotonic=deadline_monotonic)
