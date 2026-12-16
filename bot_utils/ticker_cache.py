"""
bot_utils/ticker_cache.py  Bounded, thread-pooled ticker fetch with cache.

Uses an OrderedDict with move_to_end()/popitem(last=False) for O(1) LRU
eviction, so an eviction (cache_max=500) holds the lock only for a dict
mutation instead of an O(N log N) sort under load.

Public API:
  TickerCache(pool_size=8, in_flight_max=32, fresh_ttl=3.0, stale_max=8.0,
              cache_max=500)
    .get(ex, symbol_full, timeout=5.0)  dict
    .shutdown()  cancel pending work
"""
from __future__ import annotations

import math
import sys
import threading
import time
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as _FutTimeout
from contextlib import contextmanager, nullcontext
from trading.futures_market_observation import active_futures_market_capture
from queue import SimpleQueue
from weakref import WeakValueDictionary

from bot_utils.order_utils import explicit_trade_symbol_matches
from bot_utils.deadline_executor import NOT_ENQUEUED, submit_before_deadline
from bot_utils.runtime_threads import thread_definitely_never_started
from bot_utils.safe_numeric import safe_positive_float
from core.constants import API_RATE_DB_TIMEOUT_SEC


import concurrent.futures as _cf

# Preserve original unbound methods for exact Future class
_Future = _cf.Future
_fut_done = _Future.done
_fut_cancelled = _Future.cancelled
_fut_exception = _Future.exception

# Hold the original builtin TimeoutError type at import time
_BuiltinTimeoutError = TimeoutError

def _classify_timeout_origin(future: object, caught: BaseException, result_returned: bool) -> str:
    """Classify the origin of a timeout.

    Returns exactly one of: "wait_budget", "worker_timeout", "unknown".
    """
    # Accept only the exact stdlib Future class
    if type(future) is not _Future:
        return "unknown"
    # If we already observed a successful result, classification is unknown
    if result_returned:
        return "unknown"
    try:
        # If the future is not yet finished or was cancelled, it timed out while waiting
        if not _fut_done(future) or _fut_cancelled(future):
            return "wait_budget"
        # Future is done; fetch its exception without blocking
        exc = _fut_exception(future, timeout=0)
        # Determine origin based on the stored exception
        if exc is caught:
            return "worker_timeout"
        # Non‑identical stored exception: only None (success) or the original
        # builtin TimeoutError instance indicate a wait‑budget timeout.
        if exc is None or type(exc) is _BuiltinTimeoutError:
            return "wait_budget"
        # Any other stored exception type cannot be safely classified
        return "unknown"
    except Exception:
        # Any unexpected failure in the diagnostic path yields unknown
        return "unknown"


_TICKER_CLOCK_NS = time.monotonic_ns


def _ticker_deadline_remaining(deadline: float, symbol: str) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError(f"ticker deadline expired for {symbol}")
    return remaining


@contextmanager
def _ticker_symbol_lock_until(lock, deadline: float, symbol: str, *, optional: bool = False):
    acquired = False
    try:
        remaining = (
            deadline - time.monotonic()
            if optional
            else _ticker_deadline_remaining(deadline, symbol)
        )
        acquired = (not optional or remaining > 0) and lock.acquire(timeout=remaining)
        if not acquired and not optional:
            raise TimeoutError(f"ticker deadline expired waiting for {symbol}")
        yield acquired
    finally:
        if acquired:
            lock.release()


def _submit_ticker(pool, fetch, deadline: float | None, queue_handoff):
    return submit_before_deadline(pool, deadline, time.monotonic, fetch, queue_handoff=queue_handoff)


@contextmanager
def _ticker_stats_scope(lock, deadline: float | None):
    if deadline is None:
        with lock:
            yield True
    elif lock.acquire(blocking=False):
        # An expired request can still record its failure without waiting.
        try:
            yield True
        finally:
            lock.release()
    else:
        with _ticker_symbol_lock_until(lock, deadline, "statistics", optional=True) as acquired:
            yield acquired


def _timeout_worker_snapshot(future, snapshot, wait_before, caught_before,
                             caught_after, timeout, origin, worker_seen_before_wait):
    """Clock-tick DATA only; seen=True is the separate pre-wait causal witness."""
    seen = worker_seen_before_wait if type(worker_seen_before_wait) is bool else False
    unknown = ("unobserved", "unproven", None, None, False, seen)
    if type(future) is not _Future:
        return unknown
    try:
        if snapshot is None:
            if origin == "wait_budget" and _fut_cancelled(future):
                return ("pending_cancelled", "unproven", None, None, False, seen)
            return unknown
        if type(snapshot) is not tuple or len(snapshot) != 4:
            return unknown
        stage, entered, marked, returned = snapshot
        if (type(stage) is not str or stage not in (
                "worker_pre", "public_pre", "fetch_selected", "capture_pre", "capture_pre_veto", "public_dispatch",
                "fetch_call", "capture_post", "public_post",
                "worker_post", "finalize", "handoff")
                or type(returned) is not bool):
            return unknown
        if not all(type(value) is int and 0 <= value < 2**63
                   for value in (entered, marked, caught_before, caught_after)):
            return (stage, "unproven", None, None, returned, seen)
        if not entered <= marked <= caught_after or caught_before > caught_after:
            return (stage, "unproven", None, None, returned, seen)
        # Rounded native clock differences, NOT wall-time age/error bounds.
        delta_before_ms = (caught_before - marked) // 1_000_000
        delta_after_ms = (caught_after - marked) // 1_000_000
        clock_relation = "unproven"
        if origin == "wait_budget" and type(wait_before) is int and wait_before >= 0:
            if type(timeout) is float and math.isfinite(timeout):
                numerator, denominator = timeout.as_integer_ratio()
            elif type(timeout) is int:
                numerator, denominator = timeout, 1
            else:
                return (stage, clock_relation, delta_before_ms, delta_after_ms, returned, seen)
            if numerator >= 0:
                nominal_boundary = wait_before + numerator * 1_000_000_000 // denominator
                if entered < nominal_boundary <= caught_before:
                    clock_relation = "clock_before_nominal_wait_boundary"
        return (stage, clock_relation, delta_before_ms, delta_after_ms, returned, seen)
    except Exception:
        return unknown


class TickerOverloaded(Exception):
    """Raised when the ticker pool is saturated and a fetch is dropped.
    Callers should treat this like a timeout: try cached, else skip."""


def _normalize_ticker_price(
    ticker: dict | None,
    expected_symbol: str | None = None,
) -> dict | None:
    if not isinstance(ticker, dict):
        return None
    if (
        expected_symbol is not None
        and not explicit_trade_symbol_matches(ticker, expected_symbol)
    ):
        return None
    price = safe_positive_float(ticker.get("last"), 0.0)
    if price <= 0:
        price = safe_positive_float(ticker.get("close"), 0.0)
    if price <= 0:
        return None
    out = dict(ticker)
    out["last"] = price
    return out


def _wall_time_or_none() -> float | None:
    """Read diagnostic wall time without making it part of the price path."""
    try:
        value = float(time.time())
    except (OSError, TypeError, ValueError, OverflowError):
        return None
    return value if math.isfinite(value) else None


def _enqueue_ticker_cleanup(inbox, complete, accepted, *, retry=False):
    job = deque((complete,))
    try:
        inbox.put(job)
        accepted[0] = True
    except BaseException:
        if retry:
            # Retry the same cell. The worker can claim it only once.
            try:
                inbox.put(job)
            except BaseException:
                pass
            else:
                accepted[0] = True
                raise
        # An interruption can follow the put. A single popleft assigns the
        # cleanup either to the caller or to the mailbox consumer.
        try:
            job.popleft()
        except IndexError:
            accepted[0] = True
        else:
            accepted[0] = False
        raise


def _run_ticker_cleanup(job, note_failure):
    try:
        complete = job.popleft()
    except IndexError:
        return
    try:
        complete()
    except BaseException:
        try:
            note_failure("late_fetch_finalization_failures")
        except BaseException:
            pass


class _TickerErrorWriter:
    """Own the bounded backlog of reserved ticker ledger outcomes."""

    def __init__(self, capacity, name, note_failure):
        self._capacity = capacity
        self._name = name
        self._note_failure = note_failure
        self._condition = threading.Condition()
        self._jobs = deque()
        self._inbox = SimpleQueue()
        self._wake_queued = False
        self._reserved = {}
        self._thread = None
        self._closing = False
        self._close_requested = False
        self._closed = False
        self._close_deadline = None

    def reserve(self, lease, admitted, *, deadline_monotonic: float, symbol: str) -> bool:
        with _ticker_symbol_lock_until(self._condition, deadline_monotonic, symbol):
            _ticker_deadline_remaining(deadline_monotonic, symbol)
            if self._closing or len(self._reserved) >= self._capacity:
                return False
            if self._thread is None:
                thread = threading.Thread(
                    target=self._run, name=self._name, daemon=True,
                )
                self._thread = thread
                try:
                    thread.start()
                except BaseException as error:
                    if isinstance(error, Exception) and thread_definitely_never_started(thread):
                        self._thread = None
                    else:
                        self._closing = self._close_requested = True
                        try:
                            self._wake()
                        except BaseException as cleanup:
                            # Shutdown can retry an interrupted wakeup.
                            if isinstance(error, Exception) and not isinstance(cleanup, Exception):
                                raise
                    if not isinstance(error, Exception):
                        raise
                    return False
            if not self._thread.is_alive():
                return False
            _ticker_deadline_remaining(deadline_monotonic, symbol)
            try:
                self._reserved[lease] = False
            finally:
                # Publish ownership before returning to the caller's cleanup.
                admitted[0] = self._reserved.get(lease) is False
            return True

    def _wake(self, *, background=False):
        if not self._wake_queued:
            try:
                self._inbox.put(None)
            except BaseException as interruption:
                try:
                    self._inbox.put(None)
                except BaseException:
                    raise interruption
                self._wake_queued = True
                if not background:
                    raise
            else:
                self._wake_queued = True

    def defer(self, complete, accepted):
        # An existing lease keeps this worker alive while ownership moves.
        _enqueue_ticker_cleanup(self._inbox, complete, accepted, retry=True)

    def settle(self, lease, reservation=None, *, blocking=True):
        if not self._condition.acquire(blocking=blocking):
            return False
        try:
            if self._reserved.get(lease) is False:
                if reservation is None:
                    del self._reserved[lease]
                else:
                    self._jobs.append((lease, reservation))
                    self._reserved[lease] = True
            if self._jobs or (self._close_requested and not self._reserved):
                self._wake()
            return True
        finally:
            self._condition.release()

    def shutdown(self):
        with self._condition:
            self._closing = True
            if self._thread is None:
                return True
            if self._closed:
                return not self._thread.is_alive()
            if self._close_deadline is None:
                self._close_deadline = time.monotonic() + API_RATE_DB_TIMEOUT_SEC
            self._close_requested = True
            self._wake()
            return False

    def _run(self):
        while True:
            cleanup = self._inbox.get()
            if cleanup is not None:
                _run_ticker_cleanup(cleanup, self._note_failure)
                del cleanup
                continue
            with self._condition:
                self._wake_queued = False
                if not self._jobs and not (self._close_requested and not self._reserved):
                    continue
                job = self._jobs.popleft() if self._jobs else None
                if job is not None:
                    job_deadline = time.monotonic() + API_RATE_DB_TIMEOUT_SEC
                    if self._close_deadline is not None:
                        job_deadline = min(job_deadline, self._close_deadline)
                if job is None:
                    self._close_requested = False
            if job is None:
                try:
                    from core.database import close_thread_local_conn

                    closed = close_thread_local_conn()
                except BaseException:
                    closed = False
                if closed:
                    with self._condition:
                        self._closed = True
                    return
                continue
            lease, reservation = job
            recorded = False
            try:
                from bot_utils.api_budget import _resolve_bot_name
                from core.database import mark_global_api_call_error

                if time.monotonic() < job_deadline:
                    recorded = mark_global_api_call_error(
                        reservation.row_id, _resolve_bot_name(),
                        endpoint=reservation.ledger_endpoint or "fetch_ticker",
                        deadline_monotonic=job_deadline,
                    )
            except BaseException:
                pass
            finally:
                try:
                    if recorded is not True:
                        self._note_failure("api_error_writes_unconfirmed")
                except BaseException:
                    pass
                finally:
                    with self._condition:
                        del self._reserved[lease]
                        if self._jobs or (self._close_requested and not self._reserved):
                            self._wake(background=True)


class _TickerLateWriter:
    """Finish late results outside both the caller and venue pool."""

    def __init__(self, name, note_failure):
        self._name = name
        self._note_failure = note_failure
        self._lifecycle_lock = threading.Lock()
        self._jobs = SimpleQueue()
        self._thread = None
        self._closing = False
        self._accepting_thread = None
        self._stop_enqueued = False
        self._closed = False

    def start(self):
        with self._lifecycle_lock:
            if self._thread is not None or self._closing:
                return
            thread = threading.Thread(target=self._run, name=self._name, daemon=True)
            self._thread = thread
            try:
                thread.start()
            except BaseException as error:
                if isinstance(error, Exception) and thread_definitely_never_started(thread):
                    self._thread = None
                else:
                    try:
                        self._request_close()
                    except BaseException as cleanup:
                        # Shutdown retries a failed wakeup. Preserve control
                        # exceptions from the original start.
                        if isinstance(error, Exception) and not isinstance(cleanup, Exception):
                            raise
                if not isinstance(error, Exception):
                    raise
            else:
                self._accepting_thread = thread

    def defer(self, complete, accepted):
        # Active submissions still own a ledger lease and token. Cache shutdown
        # can close this mailbox only after all such owners are gone.
        thread = self._accepting_thread
        if thread is None or not thread.is_alive():
            return
        _enqueue_ticker_cleanup(self._jobs, complete, accepted)

    def _request_close(self):
        self._accepting_thread = None
        self._closing = True
        if self._thread is not None and not self._stop_enqueued:
            self._jobs.put(None)
            self._stop_enqueued = True

    def shutdown(self):
        with self._lifecycle_lock:
            self._request_close()
            return self._thread is None or self._closed and not self._thread.is_alive()

    def _run(self):
        while True:
            job = self._jobs.get()
            if job is None:
                self._closed = True
                return
            _run_ticker_cleanup(job, self._note_failure)
            del job


class _SymbolLock:
    """A coalescing lock kept alive by its active callers."""
    __slots__ = ("lock", "__weakref__")

    def __init__(self) -> None:
        self.lock = threading.Lock()


class TickerCache:
    def __init__(self,
                 pool_size: int = 8,
                 in_flight_max: int = 32,
                 fresh_ttl: float = 3.0,
                 stale_max: float = 8.0,
                 rate_limit_stale_max: float = 30.0,
                 rate_limit_backoff: float = 12.0,
                 cache_max: int = 500,
                 thread_name_prefix: str = "ticker"):
        self.fresh_ttl = fresh_ttl
        self.stale_max = stale_max
        self.rate_limit_stale_max = rate_limit_stale_max
        self.rate_limit_backoff = rate_limit_backoff
        self.cache_max = cache_max
        # OrderedDict gives O(1) LRU operations (move_to_end on access,
        # popitem(last=False) on evict).
        self._cache: "OrderedDict[str, tuple]" = OrderedDict()
        self._cache_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(
            max_workers=pool_size,
            thread_name_prefix=thread_name_prefix,
        )
        self._shutdown_lock = threading.Lock()
        self._shutdown_started = False
        self._shutdown_complete = False
        self._futures_lock = threading.Lock()
        self._ownership_tokens: set[object] = set()
        self._ambiguous_execution_tokens: set[object] = set()
        self._finalizing_execution_tokens: set[object] = set()
        self._inflight_sem = threading.Semaphore(in_flight_max)
        self._in_flight_max = in_flight_max
        self._symbol_locks_lock = threading.Lock()
        self._symbol_locks: WeakValueDictionary[tuple[int, str], _SymbolLock] = (
            WeakValueDictionary()
        )
        self._rate_limited_until = 0.0
        self._stats_lock = threading.Lock()
        self._stats = {
            "requests": 0,
            "fresh_hits": 0,
            "stale_hits": 0,
            "fetch_attempts": 0,
            "fetch_success": 0,
            "fetch_errors": 0,
            "invalid_payloads": 0,
            "budget_denied": 0,
            "api_error_writes_unconfirmed": 0,
            "overloaded": 0,
            "fetch_latency_ms_total": 0.0,
            "fetch_latency_ms_max": 0.0,
            "late_fetch_success": 0,
            "late_fetch_finalization_failures": 0,
            "late_invalid_payloads": 0,
            "late_fetch_superseded": 0,
            "consecutive_fetch_errors": 0,
            "first_consecutive_error_wall_ts": None,
            "last_fetch_success_wall_ts": None,
            "last_fetch_error_wall_ts": None,
            "consecutive_unavailable_requests": 0,
            "first_unavailable_request_wall_ts": None,
            "last_ticker_success_wall_ts": None,
            "last_ticker_unavailable_wall_ts": None,
        }
        self._error_writer = _TickerErrorWriter(
            in_flight_max, f"{thread_name_prefix}-ledger", self._note,
        )
        self._late_writer = _TickerLateWriter(f"{thread_name_prefix}-late", self._note)
        self._last_fetch_success_monotonic: float | None = None
        self._last_fetch_outcome_monotonic: float | None = None
        self._consecutive_error_started_monotonic: float | None = None
        self._last_ticker_success_monotonic: float | None = None
        self._unavailable_request_started_monotonic: float | None = None

    def _note(
        self, key: str, value: float = 1.0, *, deadline_monotonic: float | None = None,
    ) -> None:
        with _ticker_stats_scope(self._stats_lock, deadline_monotonic) as acquired:
            if acquired:
                self._stats[key] = self._stats.get(key, 0) + value

    def stats(self) -> dict:
        """Return a thread-safe aggregate snapshot without resetting it."""
        now = time.monotonic()
        with self._stats_lock:
            data = dict(self._stats)
            last_success = self._last_fetch_success_monotonic
            error_started = self._consecutive_error_started_monotonic
            last_ticker_success = self._last_ticker_success_monotonic
            unavailable_started = self._unavailable_request_started_monotonic

        timestamps_valid = True

        def age_seconds(anchor) -> float | None:
            nonlocal timestamps_valid
            if anchor is None:
                return None
            try:
                age = now - float(anchor)
            except BaseException:
                timestamps_valid = False
                return None
            if not math.isfinite(age) or age < 0.0:
                timestamps_valid = False
                return None
            return age

        attempts = int(data.get("fetch_attempts") or 0)
        total_ms = float(data.pop("fetch_latency_ms_total", 0.0) or 0.0)
        data["fetch_latency_ms_avg"] = (
            total_ms / attempts if attempts else 0.0)
        data["cache_hit_rate"] = (
            (float(data.get("fresh_hits") or 0)
             + float(data.get("stale_hits") or 0))
            / float(data.get("requests") or 1)
        )
        data["fetch_success_age_seconds"] = age_seconds(last_success)
        data["consecutive_error_age_seconds"] = age_seconds(error_started)
        data["ticker_success_age_seconds"] = age_seconds(last_ticker_success)
        data["unavailable_request_age_seconds"] = age_seconds(
            unavailable_started
        )
        data["monotonic_timestamps_valid"] = timestamps_valid
        return data

    def health(
        self,
        *,
        failure_threshold: int = 8,
        success_stale_after: float = 30.0,
    ) -> dict:
        """Return client-visible ticker health without penalizing idle caches.

        A cache is unhealthy only when both a sufficiently long consecutive
        unavailable-request streak and a sufficiently old last delivered
        ticker are present. Aggregate historical fetch errors alone never
        degrade readiness when callers still receive valid cached data.
        """
        threshold = max(1, int(failure_threshold))
        stale_after = max(0.0, float(success_stale_after))
        snapshot = self.stats()
        requests = int(snapshot.get("requests") or 0)
        attempts = int(snapshot.get("fetch_attempts") or 0)
        unavailable = int(
            snapshot.get("consecutive_unavailable_requests") or 0
        )
        fetch_errors = int(snapshot.get("consecutive_fetch_errors") or 0)
        ticker_success_age = snapshot.get("ticker_success_age_seconds")
        unavailable_age = snapshot.get("unavailable_request_age_seconds")
        fetch_success_age = snapshot.get("fetch_success_age_seconds")
        fetch_error_age = snapshot.get("consecutive_error_age_seconds")
        timestamps_valid = snapshot.get("monotonic_timestamps_valid") is True
        delivery_outage_age = (
            ticker_success_age
            if ticker_success_age is not None
            else unavailable_age
        )
        fetch_outage_age = (
            fetch_success_age
            if fetch_success_age is not None
            else fetch_error_age
        )
        delivery_outage = bool(
            requests > 0
            and unavailable >= threshold
            and delivery_outage_age is not None
            and float(delivery_outage_age) >= stale_after
        )
        fetch_outage = bool(
            attempts > 0
            and fetch_errors >= threshold
            and fetch_outage_age is not None
            and float(fetch_outage_age) >= stale_after
        )
        unhealthy = not timestamps_valid or delivery_outage or fetch_outage
        if not timestamps_valid:
            state = "invalid"
        elif requests <= 0 and attempts <= 0:
            state = "idle"
        elif unhealthy:
            state = "outage"
        elif unavailable:
            state = "unavailable_streak"
        elif fetch_errors:
            state = "fetch_error_streak"
        else:
            state = "healthy"
        if not timestamps_valid:
            reason = "ticker_timestamp_invalid"
        elif delivery_outage and fetch_outage:
            reason = "fetch_and_delivery_outage"
        elif delivery_outage:
            reason = "ticker_delivery_outage"
        elif fetch_outage:
            reason = "fetch_source_outage"
        else:
            reason = ""
        return {
            "ok": not unhealthy,
            "component": "ticker_cache",
            "state": state,
            "reason": reason,
            "consecutive_unavailable_requests": unavailable,
            "consecutive_fetch_errors": fetch_errors,
            "failure_threshold": threshold,
            "success_stale_after_seconds": stale_after,
            "monotonic_timestamps_valid": timestamps_valid,
            "ticker_success_age_seconds": ticker_success_age,
            "unavailable_request_age_seconds": unavailable_age,
            "fetch_success_age_seconds": fetch_success_age,
            "consecutive_error_age_seconds": fetch_error_age,
            "last_ticker_success_wall_ts": snapshot.get(
                "last_ticker_success_wall_ts"
            ),
            "last_ticker_unavailable_wall_ts": snapshot.get(
                "last_ticker_unavailable_wall_ts"
            ),
        }

    def _note_stale_hit(self, *, deadline_monotonic: float | None = None) -> None:
        self._note("stale_hits", deadline_monotonic=deadline_monotonic)

    def _note_request_result(
        self, *, ok: bool, deadline_monotonic: float | None = None,
    ) -> bool:
        with _ticker_stats_scope(self._stats_lock, deadline_monotonic) as acquired:
            if not acquired:
                return False
            completed_wall_ts = _wall_time_or_none()
            completed_at = time.monotonic()
            if deadline_monotonic is not None and completed_at >= deadline_monotonic:
                ok = False
            if ok:
                self._stats["consecutive_unavailable_requests"] = 0
                self._stats["first_unavailable_request_wall_ts"] = None
                if completed_wall_ts is not None:
                    self._stats["last_ticker_success_wall_ts"] = completed_wall_ts
                self._last_ticker_success_monotonic = completed_at
                self._unavailable_request_started_monotonic = None
            else:
                if not self._stats["consecutive_unavailable_requests"]:
                    if completed_wall_ts is not None:
                        self._stats[
                            "first_unavailable_request_wall_ts"
                        ] = completed_wall_ts
                    self._unavailable_request_started_monotonic = completed_at
                self._stats["consecutive_unavailable_requests"] += 1
                if completed_wall_ts is not None:
                    self._stats[
                        "last_ticker_unavailable_wall_ts"
                    ] = completed_wall_ts
        return ok

    def _note_fetch_result(
        self, started_at: float, *, ok: bool, deadline_monotonic: float | None = None,
    ) -> None:
        with _ticker_stats_scope(self._stats_lock, deadline_monotonic) as acquired:
            if not acquired:
                return
            completed_at = time.monotonic()
            completed_wall_ts = _wall_time_or_none()
            elapsed_ms = max(0.0, (completed_at - started_at) * 1000.0)
            key = "fetch_success" if ok else "fetch_errors"
            self._stats[key] += 1
            self._stats["fetch_latency_ms_total"] += elapsed_ms
            self._stats["fetch_latency_ms_max"] = max(
                self._stats["fetch_latency_ms_max"], elapsed_ms)
            self._last_fetch_outcome_monotonic = completed_at
            if ok:
                self._stats["consecutive_fetch_errors"] = 0
                self._stats["first_consecutive_error_wall_ts"] = None
                if completed_wall_ts is not None:
                    self._stats["last_fetch_success_wall_ts"] = completed_wall_ts
                self._last_fetch_success_monotonic = completed_at
                self._consecutive_error_started_monotonic = None
            else:
                if not self._stats["consecutive_fetch_errors"]:
                    if completed_wall_ts is not None:
                        self._stats[
                            "first_consecutive_error_wall_ts"
                        ] = completed_wall_ts
                    self._consecutive_error_started_monotonic = completed_at
                self._stats["consecutive_fetch_errors"] += 1
                if completed_wall_ts is not None:
                    self._stats["last_fetch_error_wall_ts"] = completed_wall_ts

    def _note_late_fetch_success(self, observation=None) -> None:
        """Reset current source-outage state without double-counting an attempt."""
        with self._stats_lock:
            completed_at, completed_wall_ts = (
                (time.monotonic(), _wall_time_or_none()) if observation is None else observation
            )
            self._stats["late_fetch_success"] += 1
            last_success = self._last_fetch_success_monotonic
            if observation is None or last_success is None or completed_at > last_success:
                if completed_wall_ts is not None:
                    self._stats["last_fetch_success_wall_ts"] = completed_wall_ts
                self._last_fetch_success_monotonic = completed_at
            last_outcome = self._last_fetch_outcome_monotonic
            if observation is not None and last_outcome is not None and completed_at <= last_outcome:
                return
            self._last_fetch_outcome_monotonic = completed_at
            self._stats["consecutive_fetch_errors"] = 0
            self._stats["first_consecutive_error_wall_ts"] = None
            self._consecutive_error_started_monotonic = None

    @staticmethod
    def _entry_matches_exchange(entry: tuple, exchange) -> bool:
        # Two-item entries are retained for compatibility with local probes
        # that seed this private cache directly. Runtime writes always carry
        # the owning exchange instance as their third item.
        return len(entry) < 3 or entry[2] is exchange

    def _stale(
        self,
        symbol_full: str,
        now: float,
        max_age: float,
        *,
        exchange=None,
        deadline_monotonic: float | None = None,
        quote_timing: dict | None = None,
    ) -> dict | None:
        lock_scope = self._cache_lock
        if deadline_monotonic is not None:
            # Exhausting the optional lookup must preserve the caller's failure.
            lock_scope = _ticker_symbol_lock_until(
                self._cache_lock, deadline_monotonic, symbol_full, optional=True,
            )
        with lock_scope as acquired:
            if deadline_monotonic is not None:
                if not acquired:
                    return None
                now = time.monotonic()
                if now >= deadline_monotonic:
                    return None
            stale = self._cache.get(symbol_full)
            if (
                stale
                and self._entry_matches_exchange(stale, exchange)
                and (now - stale[0]) < max_age
            ):
                self._cache.move_to_end(symbol_full)
                ticker = dict(stale[1])
                if quote_timing is not None:
                    received_at = stale[3] if len(stale) == 4 else None
                    quote_timing.update(result=ticker, received_at=received_at)
                return ticker
        return None

    def _store(
        self,
        symbol_full: str,
        ticker: dict,
        stored_at: float,
        *,
        superseded_after: float | None = None,
        exchange=None,
        deadline_monotonic: float | None = None,
        received_at: float | None = None,
    ) -> bool | None:
        """Return None when the deadline prevents any cache mutation."""
        snapshot = dict(ticker)
        lock_scope = self._cache_lock
        if deadline_monotonic is not None:
            lock_scope = _ticker_symbol_lock_until(
                self._cache_lock, deadline_monotonic, symbol_full, optional=True,
            )
        with lock_scope as acquired:
            if deadline_monotonic is not None and (
                not acquired or time.monotonic() >= deadline_monotonic
            ):
                return None
            current = self._cache.get(symbol_full)
            if (
                superseded_after is not None
                and current is not None
                and current[0] >= superseded_after
            ):
                return False
            if symbol_full in self._cache:
                del self._cache[symbol_full]
            self._cache[symbol_full] = (stored_at, snapshot, exchange, received_at)
            while len(self._cache) > self.cache_max:
                self._cache.popitem(last=False)
        return True

    def _cache_late_ticker(
        self,
        symbol_full: str,
        future,
        fetch_started_at: float,
        exchange=None,
        *,
        observation=None,
        prepared=None,
        received_at: float | None = None,
        quote_received_at: float | None = None,
    ) -> bool | None:
        """Retain a valid result that arrived after the caller timed out."""
        if prepared is None:
            try:
                ticker = _normalize_ticker_price(
                    future.result() or {},
                    symbol_full,
                )
            except Exception:
                return None
            if ticker is None:
                self._note("late_invalid_payloads")
                return False
            # Record source recovery before competing with a newer cache write.
            self._note_late_fetch_success(observation)
            stored_at = received_at
            if stored_at is None:
                stored_at = time.monotonic() if observation is None else observation[0]
        else:
            ticker, stored_at = prepared
            # The caller already confirmed the venue result and its health.
            self._note("late_fetch_success")
        stored = self._store(
            symbol_full,
            ticker,
            stored_at,
            superseded_after=fetch_started_at,
            exchange=exchange,
            received_at=quote_received_at,
        )
        if not stored:
            self._note("late_fetch_superseded")
        return True

    def _is_rate_limited(self, exc: BaseException) -> bool:
        try:
            from bot_utils.network_retry import is_rate_limited
            return is_rate_limited(exc)
        except Exception:
            s = str(exc).lower()
            return ("429" in s or "too frequent" in s
                    or "too many requests" in s or "rate limit" in s)

    def get(self, ex, symbol_full: str, timeout: float = 5.0,
            critical: bool = False,
            allow_extended_rate_limit_stale: bool = True, *,
            deadline_monotonic: float | None = None,
            quote_timing: dict | None = None) -> dict:
        """Fetch ticker with caching, timeout, and backpressure.

        ``critical=True`` marks an exit-critical fetch (price for an
        OPEN position): the cross-process API-budget gate is told NOT to
        starve it, so a DB-contention spike can't silently stop stop-loss
        monitoring. Backpressure (pool saturation) and timeout still apply.

        An optional absolute monotonic deadline bounds coalescing, backpressure
        and statistics waits. A contended statistics update may be omitted when
        time runs out. A quote requires a successful result before expiry.

        Raises:
          TimeoutError  fetch timed out AND no fresh-enough stale cache
          TickerOverloaded  pool saturated; stale cache also missing
        """
        # Publish local receive data only for the payload returned to this caller.
        selected_timing = {} if quote_timing is not None else None
        quote_options = {} if selected_timing is None else {"quote_timing": selected_timing}
        shutdown_scope = self._shutdown_lock
        if deadline_monotonic is not None:
            shutdown_scope = _ticker_symbol_lock_until(
                self._shutdown_lock, deadline_monotonic, symbol_full,
            )
        with shutdown_scope:
            if self._shutdown_started:
                raise RuntimeError("ticker cache is shut down")
            if deadline_monotonic is not None:
                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
        self._note("requests", deadline_monotonic=deadline_monotonic)
        fetch_key = (id(ex), symbol_full)
        registry_scope = self._symbol_locks_lock
        if deadline_monotonic is not None:
            registry_scope = _ticker_symbol_lock_until(
                self._symbol_locks_lock, deadline_monotonic, symbol_full,
            )
        lock_entry = None
        try:
            with registry_scope:
                if deadline_monotonic is not None:
                    _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                lock_entry = self._symbol_locks.get(fetch_key)
                if lock_entry is None:
                    lock_entry = _SymbolLock()
                    self._symbol_locks[fetch_key] = lock_entry
            symbol_lock = lock_entry.lock
            # Concurrent monitor/reconcile callers for one symbol share the
            # first completed fetch via the cache instead of multiplying the
            # same exchange request and its rate-limit pressure.
            lock_scope = symbol_lock
            if deadline_monotonic is not None:
                lock_scope = _ticker_symbol_lock_until(
                    symbol_lock, deadline_monotonic, symbol_full,
                )
            with lock_scope:
                ticker = self._get(
                    ex,
                    symbol_full,
                    timeout=timeout,
                    critical=critical,
                    allow_extended_rate_limit_stale=(
                        allow_extended_rate_limit_stale
                    ),
                    deadline_monotonic=deadline_monotonic,
                    **quote_options,
                )
        except Exception:
            self._note_request_result(ok=False, deadline_monotonic=deadline_monotonic)
            raise
        finally:
            # Drop our strong reference even when the traceback outlives us.
            del lock_entry
        if deadline_monotonic is None:
            self._note_request_result(ok=True)
        else:
            if not self._note_request_result(ok=True, deadline_monotonic=deadline_monotonic):
                raise TimeoutError(f"ticker deadline expired for {symbol_full}")
        if selected_timing is not None and selected_timing.get("result") is ticker:
            quote_timing.update(selected_timing)
        return ticker

    def _get(self, ex, symbol_full: str, timeout: float = 5.0,
             critical: bool = False,
             allow_extended_rate_limit_stale: bool = True, *,
             deadline_monotonic: float | None = None,
             quote_timing: dict | None = None) -> dict:
        if not isinstance(allow_extended_rate_limit_stale, bool):
            raise ValueError(
                "allow_extended_rate_limit_stale must be boolean"
            )
        stale_options = {} if quote_timing is None else {"quote_timing": quote_timing}
        pre_now = time.monotonic()
        if deadline_monotonic is not None:
            _ticker_deadline_remaining(deadline_monotonic, symbol_full)

        # Fast path: fresh cache hit. Touch LRU position on read.
        cache_lock_scope = self._cache_lock
        if deadline_monotonic is not None:
            cache_lock_scope = _ticker_symbol_lock_until(
                self._cache_lock, deadline_monotonic, symbol_full,
            )
        fresh_ticker = None
        with cache_lock_scope:
            if deadline_monotonic is not None:
                pre_now = time.monotonic()
                if pre_now >= deadline_monotonic:
                    raise TimeoutError(f"ticker deadline expired for {symbol_full}")
            cached = self._cache.get(symbol_full)
            if (
                cached
                and self._entry_matches_exchange(cached, ex)
                and (pre_now - cached[0]) < self.fresh_ttl
            ):
                # mark as recently used to keep popular symbols in cache
                # during eviction storms.
                self._cache.move_to_end(symbol_full)
                fresh_ticker = dict(cached[1])
                if quote_timing is not None:
                    received_at = cached[3] if len(cached) == 4 else None
                    quote_timing.update(result=fresh_ticker, received_at=received_at)
        if fresh_ticker is not None:
            self._note("fresh_hits", deadline_monotonic=deadline_monotonic)
            return fresh_ticker

        if pre_now < self._rate_limited_until:
            max_age = (
                self.rate_limit_stale_max
                if not critical and allow_extended_rate_limit_stale
                else self.stale_max
            )
            stale = self._stale(
                symbol_full,
                time.monotonic(),
                max_age,
                exchange=ex,
                deadline_monotonic=deadline_monotonic,
                **stale_options,
            )
            if stale is not None:
                self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                return stale
            raise TickerOverloaded(
                f"ticker fetch in rate-limit backoff for {symbol_full}"
            )

        # Acquire backpressure permit BEFORE submitting
        permit_wait = 0.2
        if deadline_monotonic is not None:
            permit_wait = min(
                permit_wait, _ticker_deadline_remaining(deadline_monotonic, symbol_full),
            )
        if not self._inflight_sem.acquire(timeout=permit_wait):
            if deadline_monotonic is not None:
                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
            stale = self._stale(
                symbol_full,
                time.monotonic(),
                self.stale_max,
                exchange=ex,
                deadline_monotonic=deadline_monotonic,
                **stale_options,
            )
            if stale is not None:
                self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                return stale
            self._note("overloaded", deadline_monotonic=deadline_monotonic)
            raise TickerOverloaded(
                f"ticker pool saturated ({self._in_flight_max} in flight)  "
                f"dropping fetch for {symbol_full}"
            )

        permit_owned_by_caller = True
        submission_token: object | None = None
        execution_token: object | None = None
        submission_owned_by_caller = False
        api_reservation = None
        ledger_lease = None
        ledger_admitted = [False] if deadline_monotonic is not None else None
        completion_state = None
        ledger_error = False
        venue_failed = False
        callback_ready = threading.Event() if deadline_monotonic is not None else None
        callback_registered = False

        def _settle_ledger(failed: bool, *, blocking=True) -> bool:
            reservation = None
            try:
                if failed:
                    from bot_utils.api_budget import ApiCallReservation

                    if isinstance(api_reservation, ApiCallReservation) and api_reservation.row_id is not None:
                        reservation = api_reservation
            finally:
                settled = self._error_writer.settle(ledger_lease, reservation, blocking=blocking)
            return settled

        def _record_fetch_api_error() -> None:
            try:
                from bot_utils.api_budget import (
                    ApiCallReservation,
                    record_api_error,
                )

                if isinstance(api_reservation, ApiCallReservation):
                    record_api_error("fetch_ticker", api_reservation)
            except Exception:
                # Health accounting must never replace the causal ticker
                # exception or disturb price-protection fallback behavior.
                pass

        try:
            if deadline_monotonic is not None:
                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                ledger_lease = object()
                if not self._error_writer.reserve(
                    ledger_lease, ledger_admitted, deadline_monotonic=deadline_monotonic,
                    symbol=symbol_full,
                ):
                    stale = self._stale(
                        symbol_full, time.monotonic(), self.stale_max, exchange=ex,
                        deadline_monotonic=deadline_monotonic,
                        **stale_options,
                    )
                    if stale is not None:
                        self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                        return stale
                    self._note("overloaded", deadline_monotonic=deadline_monotonic)
                    raise TickerOverloaded(f"ticker error ledger busy for {symbol_full}")
            # Atomic cross-process budget gate BEFORE the fetch (not just
            # record_api_call() after) so bot subprocesses can't collectively
            # overshoot the limit  429/IP-ban. On exhausted budget: serve the
            # freshest stale cache (exits still get a price < stale_max), else skip.
            try:
                from bot_utils.api_budget import try_consume_api_call
                deadline_arg = {}
                if deadline_monotonic is not None:
                    deadline_arg["deadline_monotonic"] = deadline_monotonic
                api_reservation = try_consume_api_call(
                    "fetch_ticker",
                    critical=critical,
                    return_reservation=True,
                    **deadline_arg,
                )
            except Exception as error:
                if deadline_monotonic is not None and isinstance(error, TimeoutError):
                    raise
                api_reservation = None
            if deadline_monotonic is not None:
                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
            if not api_reservation:
                self._note("budget_denied", deadline_monotonic=deadline_monotonic)
                stale = self._stale(
                    symbol_full,
                    time.monotonic(),
                    self.stale_max,
                    exchange=ex,
                    deadline_monotonic=deadline_monotonic,
                    **stale_options,
                )
                if stale is not None:
                    self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                    return stale
                raise TickerOverloaded(
                    f"API budget exhausted (cross-process)  dropping "
                    f"fetch for {symbol_full}, no fresh cache available"
                )

            self._note("fetch_attempts", deadline_monotonic=deadline_monotonic)
            fetch_started_at = time.monotonic()
            shutdown_scope = self._shutdown_lock
            if deadline_monotonic is not None:
                shutdown_scope = _ticker_symbol_lock_until(
                    self._shutdown_lock, deadline_monotonic, symbol_full,
                )
            with shutdown_scope:
                if self._shutdown_started:
                    raise RuntimeError("ticker cache is shut down")
                if deadline_monotonic is not None:
                    _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                    self._late_writer.start()
                    _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                submission_token = object()
                execution_token = object()
                def _finalize_execution() -> None:
                    with self._futures_lock:
                        if (
                            execution_token not in self._ownership_tokens
                            or execution_token
                            in self._finalizing_execution_tokens
                        ):
                            return
                        self._finalizing_execution_tokens.add(execution_token)
                    try:
                        self._inflight_sem.release()
                    except BaseException:
                        with self._futures_lock:
                            self._finalizing_execution_tokens.discard(
                                execution_token
                            )
                        raise
                    with self._futures_lock:
                        self._ownership_tokens.discard(execution_token)
                        self._ambiguous_execution_tokens.discard(
                            execution_token
                        )
                        self._finalizing_execution_tokens.discard(
                            execution_token
                        )

                # A task can only be installed by the already loaded optional
                # observer. Ordinary quotes do not wait for its module import.
                capture = active_futures_market_capture()
                futures_ticker_task = (
                    capture.original_futures_ticker_data() if capture is not None else None
                )
                worker_progress = [None]  # Private to this original submission/closure.
                worker_failure_phase = None
                received_at = None
                def _owned_fetch():
                    nonlocal venue_failed, received_at, worker_failure_phase
                    entered_ns = None
                    fetch_returned = False
                    try:
                        if callback_ready is not None:
                            callback_ready.wait()
                            if not callback_registered:
                                raise RuntimeError("ticker completion callback unavailable")
                            _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                        try:
                            entered_ns = _TICKER_CLOCK_NS()
                            worker_progress[0] = ("worker_pre", entered_ns, entered_ns, False)
                        except Exception:
                            worker_progress[0] = None
                        worker_capture = (nullcontext() if futures_ticker_task is None else
                                          capture.original_futures_ticker_worker(futures_ticker_task, ex, symbol_full))
                        with worker_capture:
                            try:
                                worker_progress[0] = ("public_pre", entered_ns, _TICKER_CLOCK_NS(), False)
                            except Exception:
                                worker_progress[0] = None
                            if deadline_monotonic is not None:
                                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                            original_fetch=ex.fetch_ticker
                            try:
                                worker_progress[0] = ("fetch_selected", entered_ns, _TICKER_CLOCK_NS(), False)
                            except Exception:
                                worker_progress[0] = None
                            if deadline_monotonic is not None:
                                _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                            if futures_ticker_task is not None:
                                try:
                                    worker_progress[0] = ("capture_pre", entered_ns, _TICKER_CLOCK_NS(), False)
                                except Exception:
                                    worker_progress[0] = None
                            public_capture = (nullcontext() if futures_ticker_task is None else
                                              capture.observe_original_futures_public_call(ex, 'fetch_ticker', original_fetch))
                            with public_capture as native_trace:
                                if futures_ticker_task is not None:
                                    try:
                                        stage = ("capture_pre_veto" if getattr(native_trace, "pre_dispatch_aborted", False)
                                                 is True else "public_dispatch")
                                        worker_progress[0] = (stage, entered_ns, _TICKER_CLOCK_NS(), False)
                                    except Exception:
                                        worker_progress[0] = None
                                capture_aborted = (
                                    futures_ticker_task is not None
                                    and "pre_dispatch_aborted" in futures_ticker_task
                                    and futures_ticker_task["pre_dispatch_aborted"] is True
                                )
                                try:
                                    fetch_call_progress = ("fetch_call", entered_ns, _TICKER_CLOCK_NS(), False)
                                except Exception:
                                    fetch_call_progress = None
                                if deadline_monotonic is not None:
                                    try:
                                        _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                                    except TimeoutError as dispatch_veto:
                                        if native_trace is not None:
                                            native_trace.scan_dispatch_veto = dispatch_veto
                                        raise
                                # A cooperatively aborted capture has no PRE
                                # proof. A changed clock or guard may not turn
                                # that state into an unobserved SDK dispatch.
                                if capture_aborted:
                                    raise RuntimeError("aborted ticker capture cannot dispatch")
                                transport = nullcontext(True)
                                if deadline_monotonic is not None and quote_timing is not None and not critical:
                                    from trading.screener import owned_public_transport_timeout

                                    transport = owned_public_transport_timeout(ex, original_fetch, deadline_monotonic)
                                with transport as admitted:
                                    if not admitted or (
                                        deadline_monotonic is not None and time.monotonic() >= deadline_monotonic
                                    ):
                                        dispatch_veto = TimeoutError(f"entry ticker deadline expired for {symbol_full}")
                                        if native_trace is not None:
                                            native_trace.scan_dispatch_veto = dispatch_veto
                                        raise dispatch_veto
                                    worker_progress[0] = fetch_call_progress
                                    try:
                                        worker_result = original_fetch(symbol_full)
                                    except Exception:
                                        venue_failed = True
                                        raise
                                    fetch_returned = True
                                    received_at = time.monotonic()
                                try:
                                    stage = "public_post" if futures_ticker_task is None else "capture_post"
                                    worker_progress[0] = (stage, entered_ns, _TICKER_CLOCK_NS(), True)
                                except Exception:
                                    worker_progress[0] = None
                            try:
                                worker_progress[0] = ("worker_post", entered_ns, _TICKER_CLOCK_NS(), True)
                            except Exception:
                                worker_progress[0] = None
                            return worker_result
                    except _FutTimeout as worker_error:
                        # Cleanup still publishes live progress. Preserve the
                        # failing phase without retaining the traceback.
                        progress = worker_progress[0]
                        if progress is not None:
                            progress = (*progress[:3], fetch_returned)
                        worker_failure_phase = (id(worker_error), progress)
                        raise
                    finally:
                        try:
                            try:
                                worker_progress[0] = ("finalize", entered_ns, _TICKER_CLOCK_NS(), fetch_returned)
                            except Exception:
                                worker_progress[0] = None
                        finally:
                            _finalize_execution()
                        try:
                            worker_progress[0] = ("handoff", entered_ns, _TICKER_CLOCK_NS(), fetch_returned)
                        except Exception:
                            worker_progress[0] = None

                # Capture binding above can consume the remaining caller budget.
                # Keep the permit caller-owned until the final pre-submit check.
                ownership_scope = self._futures_lock
                if deadline_monotonic is not None:
                    ownership_scope = _ticker_symbol_lock_until(
                        self._futures_lock, deadline_monotonic, symbol_full,
                    )
                registration_attempted = False
                queue_handoff = [False]
                try:
                    with ownership_scope:
                        if deadline_monotonic is not None:
                            _ticker_deadline_remaining(deadline_monotonic, symbol_full)
                        registration_attempted = True
                        self._ownership_tokens.update((submission_token, execution_token))
                    submission_owned_by_caller = True
                    permit_owned_by_caller = False
                    future = _submit_ticker(self._pool, _owned_fetch, deadline_monotonic, queue_handoff)
                except BaseException:
                    if registration_attempted:
                        with self._futures_lock:
                            if queue_handoff[0]:
                                if execution_token in self._ownership_tokens:
                                    self._ambiguous_execution_tokens.add(execution_token)
                            else:
                                self._ownership_tokens.difference_update((submission_token, execution_token))
                        if not queue_handoff[0]:
                            submission_owned_by_caller = False
                            permit_owned_by_caller = True
                    raise
                if future is NOT_ENQUEUED:
                    future = None
                    _finalize_execution()
                    raise TimeoutError(f"ticker submit deadline expired at shutdown lock for {symbol_full}")
                completion_lock = threading.Lock()
                completion_state = {
                    "decision": None,
                    "completed": False,
                    "late_claimed": None,
                    "store_late": True,
                    "observation": (fetch_started_at, None),
                    "prepared": None,
                }

                def _finish_submission(failed: bool) -> None:
                    try:
                        if ledger_lease is not None:
                            _settle_ledger(failed)
                    finally:
                        with self._futures_lock:
                            self._ownership_tokens.discard(submission_token)

                def _run_late_completion(completed, *, retain=True, observation=None) -> None:
                    invalid = False
                    try:
                        if retain and completion_state["store_late"]:
                            options = {} if observation is None else {"observation": observation}
                            if received_at is not None:
                                options["quote_received_at"] = received_at
                            if completion_state["prepared"] is not None:
                                options["prepared"] = completion_state["prepared"]
                            elif deadline_monotonic is not None and received_at is not None:
                                options["received_at"] = received_at
                            invalid = self._cache_late_ticker(
                                symbol_full,
                                completed,
                                fetch_started_at,
                                ex,
                                **options,
                            ) is False
                        elif retain and not completed.cancelled() and completed.exception() is None:
                            invalid = _normalize_ticker_price(
                                completed.result() or {}, symbol_full,
                            ) is None
                    finally:
                        _finish_submission(venue_failed or invalid)

                def _settle_late_if_ready(completed, *, from_caller=False) -> None:
                    claim = object()
                    try:
                        with completion_lock:
                            if (
                                completion_state["decision"] is True
                                and completion_state["completed"]
                                and completion_state["late_claimed"] is None
                            ):
                                completion_state["late_claimed"] = claim
                    finally:
                        if completion_state["late_claimed"] is claim:
                            retain = True
                            defer_store = from_caller and ledger_lease is not None
                            if defer_store:
                                retain = not completed.cancelled()
                                # A native cancellation may already have completed on shutdown.
                                # Its ledger settlement can still wait on the writer condition.
                                defer_store = retain or type(completed) is _Future
                            if (
                                not from_caller and ledger_lease is not None
                                and completion_state["store_late"] and type(completed) is _Future
                            ):
                                try:
                                    defer_store = _fut_exception(completed, timeout=0) is None
                                except Exception:
                                    pass
                                except BaseException as interruption:
                                    try:
                                        _run_late_completion(completed)
                                    finally:
                                        raise interruption
                            if defer_store:
                                accepted = [False]
                                primary = sys.exception()
                                handoff_interrupted = primary is not None and not isinstance(primary, Exception)
                                try:
                                    self._late_writer.defer(
                                        lambda: _run_late_completion(
                                            completed, retain=retain, observation=completion_state["observation"],
                                        ),
                                        accepted,
                                    )
                                except Exception:
                                    pass
                                except BaseException:
                                    if not handoff_interrupted:
                                        handoff_interrupted = True
                                        raise
                                finally:
                                    if not accepted[0] and from_caller:
                                        try:
                                            self._error_writer.defer(
                                                lambda: _finish_submission(venue_failed), accepted,
                                            )
                                        except Exception:
                                            pass
                                        except BaseException:
                                            if not handoff_interrupted:
                                                raise
                                        finally:
                                            if not accepted[0]:
                                                try:
                                                    _run_late_completion(completed, retain=False)
                                                except Exception:
                                                    pass
                                            try:
                                                self._note(
                                                    "late_fetch_finalization_failures",
                                                    deadline_monotonic=deadline_monotonic,
                                                )
                                            except Exception:
                                                pass
                                    elif not accepted[0]:
                                        _run_late_completion(completed)
                            else:
                                _run_late_completion(completed)

                def _publish_completion_decision(*, late: bool, store_late: bool = True, prepared=None) -> None:
                    try:
                        with completion_lock:
                            completion_state["store_late"] = store_late
                            completion_state["prepared"] = prepared
                            completion_state["decision"] = late
                    finally:
                        if late:
                            _settle_late_if_ready(future, from_caller=True)

                def _release_future(completed) -> None:
                    native_cancelled = False
                    late_cancel = False
                    try:
                        if ledger_lease is not None and type(completed) is _Future:
                            native_cancelled = _fut_cancelled(completed)
                            if native_cancelled:
                                with completion_lock:
                                    late_cancel = completion_state["decision"] is True
                    except Exception:
                        # A failed optional probe must still run the original cleanup.
                        late_cancel = False
                    finally:
                        if late_cancel:
                            # Future.cancel runs callbacks inline. Leave completion
                            # unpublished so the caller cannot reclaim the ledger.
                            def _finish_cancelled() -> None:
                                try:
                                    _run_late_completion(completed, retain=False)
                                finally:
                                    _finalize_execution()

                            accepted = [False]
                            try:
                                self._late_writer.defer(_finish_cancelled, accepted)
                            except Exception:
                                pass
                            finally:
                                if not accepted[0]:
                                    primary = sys.exception()
                                    try:
                                        self._error_writer.defer(_finish_cancelled, accepted)
                                    except Exception:
                                        pass
                                    except BaseException:
                                        if primary is None or isinstance(primary, Exception):
                                            raise
                                    finally:
                                        if not accepted[0]:
                                            _finish_cancelled()
                        else:
                            try:
                                observation = None
                                try:
                                    # No quote exists to timestamp. Registration can
                                    # invoke the callback inline for a cancelled Future.
                                    if ledger_lease is not None and not native_cancelled:
                                        observation = (time.monotonic(), _wall_time_or_none())
                                except Exception:
                                    pass
                                finally:
                                    # Publish the sample and completion together. The caller
                                    # can decide how to settle the Future while the clock runs.
                                    with completion_lock:
                                        if observation is not None:
                                            completion_state["observation"] = observation
                                        completion_state["completed"] = True
                            finally:
                                try:
                                    _settle_late_if_ready(completed)
                                finally:
                                    if completed.cancelled():
                                        _finalize_execution()

            # A timed-out Future may already be running, in which case
            # cancel() cannot stop it. Keep the backpressure permit attached
            # to the actual work item until it really finishes.
            try:
                future.add_done_callback(_release_future)
            except BaseException as registration_error:
                _publish_completion_decision(late=False)
                with self._futures_lock:
                    self._ownership_tokens.discard(submission_token)
                submission_owned_by_caller = False
                cancelled = False
                cancel_error: BaseException | None = None
                try:
                    cancelled = future.cancel()
                except BaseException as exc:
                    cancel_error = exc
                    try:
                        cancelled = future.cancelled() is True
                    except BaseException as probe_error:
                        try:
                            registration_error.add_note(
                                "ticker cancel state probe failed: "
                                f"{type(probe_error).__name__}: {probe_error}"
                            )
                        except BaseException:
                            pass
                if cancel_error is not None:
                    try:
                        registration_error.add_note(
                            "ticker cancel failed after callback registration "
                            f"error: {type(cancel_error).__name__}: {cancel_error}"
                        )
                    except BaseException:
                        pass
                if cancelled:
                    _finalize_execution()
                elif cancel_error is not None:
                    with self._futures_lock:
                        if execution_token in self._ownership_tokens:
                            self._ambiguous_execution_tokens.add(
                                execution_token
                            )
                raise
            result_returned = False
            wait_before_ns = None
            worker_seen_before_wait = False
            try:
                if callback_ready is not None:
                    callback_registered = True
                    callback_ready.set()
                try:
                    wait_before_ns = _TICKER_CLOCK_NS()
                except Exception:
                    pass
                worker_seen_before_wait = worker_progress[0] is not None
                wait_timeout = timeout
                if deadline_monotonic is not None:
                    wait_timeout = min(timeout, max(0.0, deadline_monotonic - time.monotonic()))
                ticker = future.result(timeout=wait_timeout)
                result_returned = True
                ticker = ticker or {}
            except _FutTimeout as caught_timeout:
                caught_before_ns = caught_after_ns = worker_at_timeout = None
                try:
                    caught_before_ns = _TICKER_CLOCK_NS()
                    worker_at_timeout = worker_progress[0]
                    caught_after_ns = _TICKER_CLOCK_NS()
                except Exception:
                    pass
                if deadline_monotonic is None:
                    submission_owned_by_caller = False
                _publish_completion_decision(late=True)
                if deadline_monotonic is None:
                    _record_fetch_api_error()
                self._note_fetch_result(fetch_started_at, ok=False, deadline_monotonic=deadline_monotonic)
                cancelled = False
                try:
                    cancelled = future.cancel()
                except Exception:
                    pass
                stale = self._stale(
                    symbol_full,
                    time.monotonic(),
                    self.stale_max,
                    exchange=ex,
                    deadline_monotonic=deadline_monotonic,
                    **stale_options,
                )
                if stale is not None:
                    self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                    return stale
                # Determine timeout origin and attach metadata
                te = TimeoutError(
                    f"fetch_ticker({symbol_full}) timed out after {wait_timeout}s "
                    f"and no fresh cache (<{self.stale_max}s) available"
                )
                try:
                    if type(te) is _BuiltinTimeoutError:
                        te.ticker_timeout_origin = 'unknown'
                        origin = _classify_timeout_origin(future, caught_timeout, result_returned)
                        if type(origin) is str and origin in ('wait_budget', 'worker_timeout', 'unknown'):
                            te.ticker_timeout_origin = origin
                        if (origin == 'worker_timeout' and worker_failure_phase is not None
                                and worker_failure_phase[0] == id(caught_timeout)):
                            worker_at_timeout = worker_failure_phase[1]
                        te.ticker_timeout_worker = _timeout_worker_snapshot(
                            future, worker_at_timeout, wait_before_ns,
                            caught_before_ns, caught_after_ns, wait_timeout, origin,
                            worker_seen_before_wait)
                except Exception:
                    pass
                # Optional same-submit join DATA; never a timeout/worker authority.
                try:
                    if (type(te) is _BuiltinTimeoutError
                            and type(future) is _Future
                            and type(futures_ticker_task) is dict
                            and all(type(key) is str for key in futures_ticker_task)
                            and futures_ticker_task.get('active') is True
                            and futures_ticker_task.get('started') is True
                            and futures_ticker_task.get('closed', False) is False
                            and futures_ticker_task.get('cache') is self
                            and futures_ticker_task.get('exchange') is ex
                            and (type(wait_timeout) is int or type(wait_timeout) is float)
                            and 0 <= wait_timeout < 2**31
                            and type(caught_after_ns) is int
                            and 0 <= caught_after_ns < 2**63):
                        future_id = id(future)
                        if type(future_id) is int and 0 < future_id < 2**64:
                            te.ticker_timeout_join_v1 = (future_id, wait_timeout, caught_after_ns)
                except BaseException:
                    pass
                raise te
            except Exception as e:
                _publish_completion_decision(late=False)
                if deadline_monotonic is None:
                    _record_fetch_api_error()
                else:
                    ledger_error = venue_failed
                self._note_fetch_result(fetch_started_at, ok=False, deadline_monotonic=deadline_monotonic)
                if self._is_rate_limited(e):
                    self._rate_limited_until = (
                        time.monotonic() + self.rate_limit_backoff
                    )
                    max_age = (
                        self.rate_limit_stale_max
                        if not critical and allow_extended_rate_limit_stale
                        else self.stale_max
                    )
                    stale = self._stale(
                        symbol_full,
                        time.monotonic(),
                        max_age,
                        exchange=ex,
                        deadline_monotonic=deadline_monotonic,
                        **stale_options,
                    )
                    if stale is not None:
                        self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                        return stale
                raise
            except BaseException:
                if deadline_monotonic is None:
                    _publish_completion_decision(late=False)
                else:
                    _publish_completion_decision(late=True, store_late=False)
                raise
            else:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    # The Future may already be done when result(0) is called.
                    # Cache its answer once without reporting a failed venue call.
                    _publish_completion_decision(late=True)
                    error = TimeoutError(f"ticker deadline expired after fetch for {symbol_full}")
                    error.ticker_timeout_origin = 'post_fetch_deadline'
                    raise error
                _publish_completion_decision(late=False)

            # Stale fallback uses the current time. Cache age for a bounded
            # fetch starts before worker POST and Future completion.
            post_now = time.monotonic()
            ticker = _normalize_ticker_price(ticker, symbol_full)
            if ticker is None:
                if deadline_monotonic is None:
                    _record_fetch_api_error()
                else:
                    ledger_error = True
                self._note("invalid_payloads", deadline_monotonic=deadline_monotonic)
                self._note_fetch_result(fetch_started_at, ok=False, deadline_monotonic=deadline_monotonic)
                stale = self._stale(
                    symbol_full,
                    post_now,
                    self.stale_max,
                    exchange=ex,
                    deadline_monotonic=deadline_monotonic,
                    **stale_options,
                )
                if stale is not None:
                    self._note_stale_hit(deadline_monotonic=deadline_monotonic)
                    return stale
                raise ValueError(f"invalid ticker price for {symbol_full}")
            self._note_fetch_result(fetch_started_at, ok=True, deadline_monotonic=deadline_monotonic)
            stored_at = received_at if deadline_monotonic is not None and received_at is not None else post_now
            stored = self._store(
                symbol_full,
                ticker,
                stored_at,
                superseded_after=fetch_started_at,
                exchange=ex,
                received_at=received_at,
                **deadline_arg,
            )
            if deadline_monotonic is not None and stored is None:
                _publish_completion_decision(late=True, prepared=(ticker, stored_at))
                error = TimeoutError(f"ticker deadline expired before cache store for {symbol_full}")
                error.ticker_timeout_origin = 'post_fetch_deadline'
                raise error
            if quote_timing is not None:
                quote_timing.update(result=ticker, received_at=received_at)
            return ticker
        finally:
            late_ledger = (
                ledger_lease is not None and completion_state is not None
                and completion_state["decision"] is True
            )
            try:
                if callback_ready is not None:
                    callback_ready.set()
                if late_ledger:
                    _settle_late_if_ready(future, from_caller=True)
                elif ledger_lease is not None and ledger_admitted[0]:
                    accepted = [False]
                    try:
                        if permit_owned_by_caller and not submission_owned_by_caller:
                            accepted[0] = _settle_ledger(ledger_error, blocking=False)
                            if not accepted[0]:
                                # No Future owns this lease. The ErrorWriter can
                                # release it without delaying the caller's permit.
                                self._error_writer.defer(lambda: _settle_ledger(ledger_error), accepted)
                        elif callback_registered and submission_owned_by_caller:
                            if self._futures_lock.acquire(blocking=False):
                                try:
                                    if _settle_ledger(ledger_error, blocking=False):
                                        self._ownership_tokens.discard(submission_token)
                                        accepted[0] = True
                                finally:
                                    self._futures_lock.release()
                            if not accepted[0]:
                                # Keep the ledger lease and submission token
                                # together until the background job finishes.
                                self._late_writer.defer(
                                    lambda: _finish_submission(ledger_error), accepted,
                                )
                    except Exception:
                        pass
                    finally:
                        if accepted[0]:
                            submission_owned_by_caller = False
                        else:
                            _settle_ledger(ledger_error)
            finally:
                if submission_owned_by_caller and not late_ledger:
                    with self._futures_lock:
                        self._ownership_tokens.discard(submission_token)
                if permit_owned_by_caller:
                    self._inflight_sem.release()

    def shutdown(self) -> bool:
        """Tear down the pool. Cancels queued work, doesn't wait for running.

        Workers are NOT daemon threads, so without this a stuck DNS/TLS
        operation keeps Python alive after the main thread exits. Return
        ``False`` while such work is still running so lifecycle owners can
        retry after their core-thread join.
        """
        with self._shutdown_lock:
            self._shutdown_started = True
            if self._shutdown_complete:
                return True
            with self._futures_lock:
                preserve_ambiguous = bool(
                    self._ambiguous_execution_tokens
                )
            try:
                self._pool.shutdown(
                    wait=False,
                    cancel_futures=not preserve_ambiguous,
                )
            except Exception as exc:
                try:
                    from bot_utils.silent_log import silent_log
                    silent_log("ticker cache shutdown", exc)
                except Exception:
                    pass
                return False
            with self._futures_lock:
                pending_count = len(self._ownership_tokens)
            if pending_count:
                try:
                    from bot_utils.silent_log import silent_log
                    silent_log(
                        "ticker cache shutdown",
                        RuntimeError(
                            f"{pending_count} ticker task owner(s) still active"
                        ),
                    )
                except Exception:
                    pass
                return False
            late_closed = self._late_writer.shutdown()
            ledger_closed = self._error_writer.shutdown()
            if not late_closed or not ledger_closed:
                return False
            self._shutdown_complete = True
            return True
