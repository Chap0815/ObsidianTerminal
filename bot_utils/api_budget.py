"""
bot_utils/api_budget.py  Cross-process API call budget guard.

Bots share the same API key/IP. Without a shared budget guard each bot
subprocess would count only its own calls and collectively blow past the
exchange rate limit  429 / IP ban. This delegates to
``core.database.check_and_consume_global_api`` (a shared SQLite
``api_rate_global`` table) for true cross-process counting; a process-local
counter is the fallback only when SQLite is unreachable.

The limit (MAX_API_CALLS_PER_MINUTE = 300) is shared by all five bot processes
and the launcher. It is configurable via the ``API_BUDGET_PER_MINUTE`` env var
(read once at import).

``try_consume_api_call(endpoint)`` does an atomic ``BEGIN IMMEDIATE``
check-and-consume  use it instead of the two-step ``if not budget_exhausted():
record_api_call()`` pattern, which races between the SELECT and the INSERT
(two bots both see a free slot and both consume):

    if not try_consume_api_call("fetch_ticker"):
        skip_this_tick()
    else:
        ex.fetch_ticker(...)

The older ``budget_remaining`` / ``budget_exhausted`` / ``record_api_call``
helpers are kept for diagnostics / back-compat.
"""
from __future__ import annotations

import os
import threading
import time
from contextlib import closing
from dataclasses import dataclass
from typing import Optional

from shared_limits import API_RATE_HARD_MAX_PER_MINUTE
from sqlite_safety import remaining_sqlite_timeout, retry_sqlite_busy_before_deadline


def _read_limit_from_env(default: int = 300) -> int:
    raw = os.getenv("API_BUDGET_PER_MINUTE", "").strip()
    if not raw:
        return default
    try:
        v = int(raw)
        if not 10 <= v <= API_RATE_HARD_MAX_PER_MINUTE:
            return default
        return v
    except (TypeError, ValueError):
        return default


_DEFAULT_API_CONSUMER_COUNT = 6  # five bot subprocesses plus the launcher
_SQLITE_MAX_ROW_ID = (1 << 63) - 1


def _read_expected_bot_count(default: int = _DEFAULT_API_CONSUMER_COUNT) -> int:
    try:
        count = int(os.environ.get("API_EXPECTED_BOT_COUNT", str(default)))
    except (TypeError, ValueError, OverflowError):
        return default
    # The deployment always has the five bot processes plus the launcher as
    # potential API consumers.  An understated override would multiply the
    # effective cluster allowance during a SQLite outage (each process applies
    # MAX/count locally), defeating the conservative fallback contract.
    return max(default, count) if count >= 1 else default


MAX_API_CALLS_PER_MINUTE = _read_limit_from_env()


def _validated_endpoint(value) -> str:
    if not isinstance(value, str):
        raise ValueError("endpoint must be text")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError("endpoint contains control characters")
    endpoint = value.strip()
    if len(endpoint) > 256:
        raise ValueError("endpoint exceeds 256 characters")
    return endpoint


def _validated_ok(value) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value not in (0, 1):
        raise ValueError("ok must be 0 or 1")
    return value


# Process-local fallback counter  used only if SQLite is unreachable.
_call_log_fallback: list = []
_burst_call_log_fallback: dict[str, list[float]] = {}
_lock = threading.Lock()

# Cached bot name to attribute calls in the DB.
_bot_name_cache: Optional[str] = None

# DB-failure throttling: if SQLite repeatedly errors, don't hammer it.
_db_failed_until: float = 0.0
_DB_FAILED_BACKOFF_SEC = 30.0


@dataclass(frozen=True)
class ApiCallReservation:
    """One admission decision plus the optional durable ledger row id."""

    allowed: bool
    row_id: Optional[int] = None
    ledger_endpoint: Optional[str] = None

    def __post_init__(self) -> None:
        if not isinstance(self.allowed, bool):
            raise ValueError("allowed must be boolean")
        if self.row_id is not None and (
            isinstance(self.row_id, bool)
            or not isinstance(self.row_id, int)
            or self.row_id <= 0
            or self.row_id > _SQLITE_MAX_ROW_ID
        ):
            raise ValueError("row_id must be a positive integer or None")
        if not self.allowed and self.row_id is not None:
            raise ValueError("a denied reservation cannot have a row_id")
        if self.ledger_endpoint is not None:
            _validated_endpoint(self.ledger_endpoint)

    def __bool__(self) -> bool:
        return self.allowed


_MEXC_CONTRACT_DEPTH_ENDPOINT = "mexc_contract_depth"
# Current venue contract: GET /api/v1/contract/depth/{symbol}, 10 calls/2s.
# https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-order-book-depth
# The older mexcdevelop documentation advertised a larger allowance. Keep all
# swap book consumers in this single durable scope, regardless of bot/client.
_MEXC_CONTRACT_DEPTH_BURST_MAX = 10
_MEXC_CONTRACT_DEPTH_BURST_WINDOW_SECONDS = 2
_MEXC_CONTRACT_BOTS = frozenset({"CROSS", "FUTURES", "FUTREND"})
_MEXC_CONTRACT_DEPTH_SOURCES = frozenset({
    "candidate_microstructure_fetch_order_book",
    "cross_entry_fetch_order_book",
    "cross_exit_fetch_order_book",
    "entry_executor_fetch_order_book",
    "futures_entry_fetch_spread_book",
    "futrend_shadow_fetch_order_book",
    "l2_snapshot_fetch_order_book",
    "market_filter_fetch_spread_order_book",
    "venue_recorder_fetch_order_book",
})


_MEXC_CONTRACT_ADMIN_ENDPOINT = 'mexc_contract_position_change_leverage'
# Current POST contract, distinct from GET position/leverage20/2s.
# https://www.mexc.com/api-docs/futures/account-and-trading-endpoints/modify-leverage
_MEXC_CONTRACT_ADMIN_SOURCES = frozenset({
    'mexc_contract_set_leverage', 'mexc_contract_set_margin_mode',
})


def _durable_endpoint_policy(
    bot_name: str,
    endpoint: str,
) -> tuple[str, Optional[int], Optional[int]]:
    """Return the shared ledger scope and optional short-window policy."""
    if (
        bot_name in _MEXC_CONTRACT_BOTS
        and endpoint in _MEXC_CONTRACT_DEPTH_SOURCES
    ):
        return (
            _MEXC_CONTRACT_DEPTH_ENDPOINT,
            _MEXC_CONTRACT_DEPTH_BURST_MAX,
            _MEXC_CONTRACT_DEPTH_BURST_WINDOW_SECONDS,
        )
    if endpoint in _MEXC_CONTRACT_ADMIN_SOURCES:
        return _MEXC_CONTRACT_ADMIN_ENDPOINT, 10, 10
    if endpoint == 'binance_um_oi_history_5m':
        # Shared IP history quota is 1000/5min, separate from request weight.
        # Existing durable SQL limiter supports <=60s windows. 100/60s is
        # conservative even across adjacent sliding-window boundaries.
        return endpoint, 100, 60
    return endpoint, None, None


def _resolve_bot_name() -> str:
    """Read BOT_NAME from env once (set by the launcher per subprocess)."""
    global _bot_name_cache
    if _bot_name_cache is None:
        raw = os.getenv("BOT_NAME", "")
        candidate = raw.strip().upper()
        if (
            not candidate
            or len(candidate) > 64
            or any(ord(char) < 32 or ord(char) == 127 for char in raw)
        ):
            candidate = "UNKNOWN"
        _bot_name_cache = candidate
    return _bot_name_cache


def _fallback_record(now: float) -> None:
    with _lock:
        _call_log_fallback.append(now)
        cutoff = now - 60.0
        _call_log_fallback[:] = [t for t in _call_log_fallback if t >= cutoff]


def _fallback_burst_record(scope: str, now: float, window_seconds: int) -> None:
    with _lock:
        cutoff = now - float(window_seconds)
        recent = [
            timestamp
            for timestamp in _burst_call_log_fallback.get(scope, ())
            if timestamp >= cutoff
        ]
        recent.append(now)
        _burst_call_log_fallback[scope] = recent


def _fallback_burst_count(scope: str, now: float, window_seconds: int) -> int:
    with _lock:
        cutoff = now - float(window_seconds)
        recent = [
            timestamp
            for timestamp in _burst_call_log_fallback.get(scope, ())
            if timestamp >= cutoff
        ]
        if recent:
            _burst_call_log_fallback[scope] = recent
        else:
            _burst_call_log_fallback.pop(scope, None)
        return len(recent)


def _fallback_count(now: float) -> int:
    with _lock:
        cutoff = now - 60.0
        return sum(1 for t in _call_log_fallback if t >= cutoff)


def _fallback_remaining(now: float) -> int:
    """Conservative local share while the global ledger is unavailable."""
    expected_consumers = _read_expected_bot_count()
    per_process_cap = max(
        1, MAX_API_CALLS_PER_MINUTE // expected_consumers
    )
    return max(0, per_process_cap - _fallback_count(now))


def _try_fallback_admission(
    *,
    expected_consumers: int,
    burst_scope: str,
    burst_max: Optional[int],
    burst_window: Optional[int],
    critical: bool,
) -> bool:
    """Atomically check and record one process-local fallback slot."""
    with _lock:
        now = time.monotonic()
        minute_cutoff = now - 60.0
        _call_log_fallback[:] = [
            timestamp
            for timestamp in _call_log_fallback
            if timestamp >= minute_cutoff
        ]
        per_process_cap = max(
            1, MAX_API_CALLS_PER_MINUTE // expected_consumers
        )
        exhausted = len(_call_log_fallback) >= per_process_cap

        recent_burst = None
        if burst_max is not None and burst_window is not None:
            burst_cutoff = now - float(burst_window)
            recent_burst = [
                timestamp
                for timestamp in _burst_call_log_fallback.get(
                    burst_scope, ()
                )
                if timestamp >= burst_cutoff
            ]
            burst_cap = max(1, burst_max // expected_consumers)
            exhausted = exhausted or len(recent_burst) >= burst_cap

        if exhausted and not critical:
            return False
        _call_log_fallback.append(now)
        if recent_burst is not None:
            recent_burst.append(now)
            _burst_call_log_fallback[burst_scope] = recent_burst
        return True


def _db_available() -> bool:
    return time.monotonic() >= _db_failed_until


def _mark_db_failed() -> None:
    global _db_failed_until
    _db_failed_until = time.monotonic() + _DB_FAILED_BACKOFF_SEC


def record_api_call(endpoint: str = "") -> None:
    """Call this whenever the bot issues an exchange API request.

    Writes to the shared SQLite ``api_rate_global`` table so all bots and the
    launcher see a unified count. Falls back to a process-local counter only if
    SQLite is unreachable for >30s.
    """
    endpoint = _validated_endpoint(endpoint)
    now_mono = time.monotonic()
    _fallback_record(now_mono)

    if not _db_available():
        return

    try:
        from core.database import check_and_consume_global_api
        # Used as record-only: ``max_per_minute`` is set very high so
        # the consume always succeeds. The real gate is ``budget_exhausted()``
        # which queries the count via a SELECT  this avoids races where
        # two bots both pass the gate and both consume.
        result = check_and_consume_global_api(
            _resolve_bot_name(),
            endpoint=endpoint,
            max_per_minute=10_000_000,
            ok=1,
        )
        if result is None:
            _mark_db_failed()
    except Exception:
        _mark_db_failed()


def record_api_error(
    endpoint: str = "",
    reservation: Optional[ApiCallReservation] = None,
    *,
    reservation_deadline_monotonic: float | None = None,
) -> None:
    """Record an error, optionally bounding the update of an existing row."""
    endpoint = _validated_endpoint(endpoint)
    if reservation is not None and not isinstance(
        reservation, ApiCallReservation
    ):
        raise ValueError("reservation must be an ApiCallReservation or None")
    ledger_endpoint = endpoint
    if reservation is not None and reservation.ledger_endpoint is not None:
        ledger_endpoint = _validated_endpoint(reservation.ledger_endpoint)
    if reservation is not None and not reservation.allowed:
        return
    now_mono = time.monotonic()
    already_counted = bool(reservation and reservation.allowed)

    # A successful admission already consumed both the durable and fallback
    # slot. Reclassify that row instead of recording the same network request
    # a second time.
    if reservation is not None and reservation.row_id is not None:
        if reservation_deadline_monotonic is not None and now_mono >= reservation_deadline_monotonic:
            return
        if not _db_available():
            return
        deadline_options = (
            {} if reservation_deadline_monotonic is None
            else {"deadline_monotonic": reservation_deadline_monotonic}
        )
        try:
            from core.database import mark_global_api_call_error
            marked = mark_global_api_call_error(
                reservation.row_id,
                _resolve_bot_name(),
                endpoint=ledger_endpoint,
                **deadline_options,
            )
            if marked is None:
                # Short caller budgets can expire on a healthy, busy ledger.
                if reservation_deadline_monotonic is None:
                    _mark_db_failed()
                return
            if marked:
                return
            # Preserve one-call/one-row accounting even if the reserved row
            # disappeared or SQLite was briefly locked. Under-reporting this
            # outcome is safer than consuming the budget twice.
            return
        except Exception:
            if reservation_deadline_monotonic is None:
                _mark_db_failed()
            return

    if already_counted:
        return

    _fallback_record(now_mono)

    if not _db_available():
        return

    try:
        from core.database import check_and_consume_global_api
        result = check_and_consume_global_api(
            _resolve_bot_name(),
            endpoint=ledger_endpoint,
            max_per_minute=10_000_000,
            ok=0,
        )
        if result is None:
            _mark_db_failed()
    except Exception:
        _mark_db_failed()


def budget_remaining(*, deadline_monotonic: float | None = None) -> int:
    """Approximate API calls remaining in the current 60s window.

    Queries the shared SQLite counter when available. The launcher poller AND
    all bots contribute, so this number reflects the true global budget  not a
    per-process illusion. During a DB outage it reports this process's
    conservative share, matching ``try_consume_api_call``.
    """
    now_mono = time.monotonic()
    if deadline_monotonic is not None:
        try:
            remaining_sqlite_timeout(deadline_monotonic)
        except TimeoutError:
            return 0

    if not _db_available():
        return _fallback_remaining(now_mono)

    try:
        from core.database import _idle_tight_connection, _tight_connection
        from datetime import datetime, timezone, timedelta
        from core.constants import (
            API_LEDGER_CLOCK_ROLLBACK_TOLERANCE_SECONDS,
        )
        # Match the exchange-anchored clock the rows were written with.
        try:
            from core.clock import now_utc as _now_utc
            _win_now = _now_utc()
        except Exception:
            _win_now = datetime.now(timezone.utc)
        cutoff = (_win_now - timedelta(seconds=60)
                   ).strftime("%Y-%m-%d %H:%M:%S")
        latest_recent = (
            _win_now
            + timedelta(
                seconds=API_LEDGER_CLOCK_ROLLBACK_TOLERANCE_SECONDS
            )
        ).strftime("%Y-%m-%d %H:%M:%S")
        statement = (
            "SELECT COUNT(*) FROM api_rate_global "
            "WHERE called_at >= ? AND called_at <= ?"
        )
        parameters = (cutoff, latest_recent)
        if deadline_monotonic is None:
            row = _tight_connection().execute(statement, parameters).fetchone()
        else:
            from core.constants import API_RATE_DB_TIMEOUT_SEC

            read_until = min(deadline_monotonic, now_mono + API_RATE_DB_TIMEOUT_SEC)
            connection = _idle_tight_connection(deadline=read_until, operation="API budget read")

            def count_recent_calls():
                with closing(connection.execute(statement, parameters)) as cursor:
                    return cursor.fetchone()

            connection.set_progress_handler(lambda: int(time.monotonic() >= read_until), 1000)
            try:
                row = retry_sqlite_busy_before_deadline(
                    connection, read_until, count_recent_calls, in_transaction=False,
                )
            finally:
                connection.set_progress_handler(None, 0)
        count = row[0] if row else 0
        return max(0, MAX_API_CALLS_PER_MINUTE - count)
    except Exception:
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            return 0
        _mark_db_failed()
        return _fallback_remaining(now_mono)


def budget_exhausted(*, deadline_monotonic: float | None = None) -> bool:
    """True if we're at/over the per-minute budget (cross-process)."""
    if deadline_monotonic is None:
        return budget_remaining() == 0
    return budget_remaining(deadline_monotonic=deadline_monotonic) == 0


#  atomic check-and-consume 

def try_consume_api_call(endpoint: str = "", ok: int = 1,
                         critical: bool = False,
                         return_reservation: bool = False, *,
                         deadline_monotonic: float | None = None):
    """Atomically check the global budget AND record the call in one
    SQLite transaction (BEGIN IMMEDIATE).

    Returns True if the call may proceed (the slot has been consumed),
    False if the cluster-wide budget is exhausted.
    An exhausted optional caller deadline raises TimeoutError.

    Use this INSTEAD of the two-step ``if not budget_exhausted(): ...
    record_api_call()`` pattern  the two-step version has a race
    between SELECT and INSERT where two bots can both pass the gate
    and then both consume.

    Falls back to a process-local counter on DB outage. The fallback
    is best-effort and CAN over-count across processes during the
    outage; this is intentional  we'd rather refuse some calls than
    over-fire and trigger an IP ban.
    """
    endpoint = _validated_endpoint(endpoint)
    ok = _validated_ok(ok)
    if not isinstance(critical, bool):
        raise ValueError("critical must be boolean")
    if not isinstance(return_reservation, bool):
        raise ValueError("return_reservation must be boolean")
    if deadline_monotonic is not None:
        remaining_sqlite_timeout(deadline_monotonic)

    bot_name = _resolve_bot_name()
    ledger_endpoint, burst_max, burst_window = _durable_endpoint_policy(
        bot_name,
        endpoint,
    )

    def _result(allowed: bool, row_id: Optional[int] = None):
        if return_reservation:
            return ApiCallReservation(
                bool(allowed),
                row_id,
                ledger_endpoint=ledger_endpoint,
            )
        return bool(allowed)

    # Per-process fallback divisor: consumer count from
    # API_EXPECTED_BOT_COUNT. The default includes all five bot subprocesses
    # plus the launcher, which also performs budgeted exchange calls.
    expected_bot_count = _read_expected_bot_count()

    def _record_fallback_admission() -> None:
        # The durable gate can consume the entire short burst window in a wait.
        now_mono = time.monotonic()
        _fallback_record(now_mono)
        if burst_max is not None and burst_window is not None:
            _fallback_burst_record(
                ledger_endpoint,
                now_mono,
                burst_window,
            )

    if not _db_available():
        # Process-local fallback. Conservative: each process enforces
        # its OWN budget so N bots at MAX/N each  MAX global.
        allowed = _try_fallback_admission(
            expected_consumers=expected_bot_count,
            burst_scope=ledger_endpoint,
            burst_max=burst_max,
            burst_window=burst_window,
            critical=critical,
        )
        return _result(allowed)

    try:
        from core.database import check_and_consume_global_api
        gate_kwargs = {
            "max_per_minute": MAX_API_CALLS_PER_MINUTE,
            "ok": ok,
            "return_reservation": True,
            "critical": critical,
        }
        if deadline_monotonic is not None:
            gate_kwargs["deadline_monotonic"] = deadline_monotonic
        if burst_max is not None and burst_window is not None:
            gate_kwargs.update({
                "burst_max_per_window": burst_max,
                "burst_window_seconds": burst_window,
            })
        ok_call = check_and_consume_global_api(
            bot_name,
            endpoint=ledger_endpoint,
            **gate_kwargs,
        )
        if ok_call is None:
            raise RuntimeError("global API budget gate unavailable")
        if ok_call is False:
            # The durable gate records critical bypasses even above the normal
            # cap, so False is a genuine non-critical budget denial.
            return _result(False)
        if ok_call is True:
            row_id = None
        elif (
            isinstance(ok_call, int)
            and not isinstance(ok_call, bool)
            and 0 < ok_call <= _SQLITE_MAX_ROW_ID
        ):
            row_id = ok_call
        else:
            raise RuntimeError("global API budget gate returned invalid result")
        # Mirror to fallback so a sudden DB outage still has recent data to
        # estimate from.
        _record_fallback_admission()
        return _result(True, row_id)
    except Exception as exc:
        if deadline_monotonic is not None:
            if isinstance(exc, TimeoutError):
                raise
            remaining_sqlite_timeout(deadline_monotonic)
        _mark_db_failed()
        # On unexpected exception, prefer fail-open with a per-proc
        # cap so trading continues during transient DB issues.
        allowed = _try_fallback_admission(
            expected_consumers=expected_bot_count,
            burst_scope=ledger_endpoint,
            burst_max=burst_max,
            burst_window=burst_window,
            critical=critical,
        )
        return _result(allowed)
