"""
database.py  SQLite database layer with futures support.
"""
import json
import math
import os
import re
import sqlite3
import sys
import threading
import time as _time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from time import monotonic as _steady_monotonic
from typing import Optional

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

# DB lives in data/trading_bot.db. core.paths is the single source of truth;
# runtime directories are created only when a connection is actually opened.
from sqlite_safety import (
    open_sqlite_rw, verify_sqlite_rw_policy, apply_remaining_busy_timeout,
    remaining_sqlite_timeout, execute_sqlite_before_deadline,
    rollback_sqlite_without_wait,
    retry_sqlite_busy_before_deadline,
)
from core.paths import DB_PATH_STR as DB_PATH, ensure_runtime_dirs
from core.constants import (
    MARKET_FILTER_CACHE_TTL_SECONDS,
    MARKET_REGIME_EVIDENCE_MAX_AGE_SECONDS,
    MAX_SLIPPAGE_PCT,
    SIM_CAPTURE_CONTRACT_SCHEMA,
)
from trading.experiment_registry_contract import (
    encode_experiment_params,
    normalize_experiment_metadata,
)
from bot_utils.runtime_threads import thread_definitely_never_started


MARKET_REGIME_RETENTION_DAYS = 45
MARKET_REGIME_MAX_PRODUCERS = 5
MARKET_REGIME_MIN_REFRESH_SECONDS = MARKET_FILTER_CACHE_TTL_SECONDS
# Covers the full retention window even if every bot process refreshes at the
# shortest production cache interval.  Time retention remains the primary GC.
MARKET_REGIME_RETENTION_ROWS = 75_000

# Make BOT_TIMEZONE (and the rest of .env) available in EVERY process that
# imports the DB layer  including the launcher poller. Otherwise the bot
# writes the daily_pnl day-key in local time while the launcher reads it in
# UTC  "today's PnL" shows the wrong row.
try:
    from dotenv import load_dotenv as _load_dotenv
    from core.paths import ENV_FILE as _ENV_FILE, PROJECT_ROOT as _DOTENV_SOURCE_ROOT
    from research_runtime import research_runtime_paths as _dotenv_research_paths
    if _dotenv_research_paths(_DOTENV_SOURCE_ROOT) is None:
        _load_dotenv(str(_ENV_FILE))
except Exception:
    pass


def _utcnow() -> datetime:
    # Exchange-anchored UTC (core.clock), lazily imported to avoid an import
    # cycle; falls back to the local clock when no exchange offset is known.
    try:
        from core.clock import now_utc
        return now_utc().replace(tzinfo=None)
    except Exception:
        return datetime.now(timezone.utc).replace(tzinfo=None)


def _utcnow_str() -> str:
    return _utcnow().strftime("%Y-%m-%d %H:%M:%S")


def _local_today_str() -> str:
    """Local date key for daily PnL and kill-switch buckets.

    buy_time/sell_time stay UTC. Only daily_pnl plus learning fields
    hour_of_day/day_of_week follow BOT_TIMEZONE. Falls back to UTC.
    """
    tz_name = os.getenv("BOT_TIMEZONE", "UTC")
    try:
        from zoneinfo import ZoneInfo
        from core.clock import now_utc

        return now_utc().astimezone(ZoneInfo(tz_name)).strftime("%Y-%m-%d")
    except Exception:
        return _utcnow().strftime("%Y-%m-%d")


def get_local_today_str() -> str:
    """Public alias for _local_today_str  BOT_TIMEZONE-anchored date string."""
    return _local_today_str()


def local_day_utc_bounds(day_str: str | None = None) -> tuple[str, str]:
    day = day_str or _local_today_str()
    try:
        y, m, d = (int(part) for part in str(day).split("-", 2))
        tz_name = os.getenv("BOT_TIMEZONE", "UTC")
        if tz_name and tz_name != "UTC":
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tz_name)
        else:
            tz = timezone.utc
        start = datetime(y, m, d, tzinfo=tz)
    except Exception:
        start = datetime.strptime(str(day), "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    return (
        start.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        end.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
    )


def utc_to_local_date_str(utc_value) -> str | None:
    try:
        if hasattr(utc_value, "to_pydatetime"):
            utc_value = utc_value.to_pydatetime()
        if isinstance(utc_value, datetime):
            dt = utc_value
        else:
            dt = datetime.strptime(str(utc_value), "%Y-%m-%d %H:%M:%S")
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)
        tz_name = os.getenv("BOT_TIMEZONE", "UTC")
        if tz_name and tz_name != "UTC":
            from zoneinfo import ZoneInfo
            dt = dt.astimezone(ZoneInfo(tz_name))
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return None


def opened_today_local(buy_time_utc_str) -> bool:
    """True if a UTC ``buy_time`` falls on the current BOT_TIMEZONE calendar day.

    The daily-loss kill-switch's "opened today" filter must compare in ONE time
    frame: ``buy_time`` is stamped UTC, but the daily bucket is local
    (BOT_TIMEZONE). A naive ``startswith(local_today)`` on a UTC string mismatches
    by the tz offset at the day boundary (e.g. UTC+8: a local-morning open carries
    yesterday's UTC date and is wrongly excluded). Convert UTClocal, then compare.

    An unparseable persisted timestamp or a buy date ahead of the current local
    date is conservatively assigned to today's risk bucket. This helper is used
    by the daily-loss kill-switches: treating unknown provenance or an entry
    made before a wall-clock rollback as an old position would exclude current
    unrealized loss and could leave the entry gate open past its soft limit.
    """
    try:
        dt = datetime.strptime(str(buy_time_utc_str), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return True
    tz_name = os.getenv("BOT_TIMEZONE", "UTC")
    if tz_name and tz_name != "UTC":
        try:
            from zoneinfo import ZoneInfo
            dt = dt.astimezone(ZoneInfo(tz_name))
        except Exception:
            pass
    return dt.strftime("%Y-%m-%d") >= _local_today_str()


def _local_hour_dow(utc_str: str):
    """hour_of_day/day_of_week in BOT_TIMEZONE.

    buy_time is interpreted as UTC, then converted so learned bad hours and the
    live bad-hour gate use the same calendar basis. Falls back to UTC.
    """
    dt = datetime.strptime(utc_str, "%Y-%m-%d %H:%M:%S").replace(
        tzinfo=timezone.utc)
    tz_name = os.getenv("BOT_TIMEZONE", "UTC")
    if tz_name and tz_name != "UTC":
        try:
            from zoneinfo import ZoneInfo
            dt = dt.astimezone(ZoneInfo(tz_name))
        except Exception:
            pass
    return dt.hour, dt.weekday()


#  SIM/LIVE metrics namespacing
# Trades, daily PnL and the futures dashboard are keyed by bot_name; SIM and
# LIVE must NOT share a row (a LIVE killswitch must not count paper losses).
# A bot process pins its mode at boot via set_metrics_sim_mode(); the launcher,
# which has no single mode, derives it per bot from the SIMULATION flag. SIM
# rows live under "<bot> (SIM)" so they also show separately in the dashboard.
_METRICS_SIM_OVERRIDE = None
_SIM_TAG = " (SIM)"
_CANONICAL_BOTS = ("TREND", "SPOT", "FUTURES", "CROSS", "FUTREND")
_SPOT_PORTFOLIO_BOTS = frozenset(("SPOT", "TREND"))
_FUTURES_PORTFOLIO_BOTS = frozenset(("FUTURES", "CROSS", "FUTREND"))
_PORTFOLIO_RESERVATION_STATUSES = frozenset(
    ("ACTIVE", "CONSUMED", "RELEASED", "EXPIRED")
)
# SIM/LIVE namespacing existed before the current production DB reset. Plain
# bot names after this point are LIVE rows; SIM rows are stored as "<BOT> (SIM)".
_METRICS_MODE_CUTOVER = "2026-06-18 00:00:00"


def set_metrics_sim_mode(is_sim: bool | None) -> None:
    global _METRICS_SIM_OVERRIDE
    parsed = _coerce_mode_is_sim(is_sim)
    _METRICS_SIM_OVERRIDE = parsed


def _coerce_mode_is_sim(value) -> bool | None:
    """Normalize persisted/runtime SIM flags without Python truthiness traps."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value == 0:
            return False
        if value == 1:
            return True
        return None
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        if value == 0.0:
            return False
        if value == 1.0:
            return True
        return None
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"1", "true", "t", "yes", "y", "sim", "paper"}:
            return True
        if normalized in {"0", "false", "f", "no", "n", "live", "real"}:
            return False
        return None
    return None


def _is_sim_for(bot_name: str) -> bool:
    if _METRICS_SIM_OVERRIDE is not None:
        return _METRICS_SIM_OVERRIDE
    try:
        from bot_utils.sim_flag import read_simulation_flag
        return bool(read_simulation_flag(bot_name))
    except Exception:
        # Fail SAFE to SIM (matches read_simulation_flag's own default=True).
        # read_simulation_flag RAISES on a corrupt/unreadable config; resolving
        # that to LIVE here would mislabel a paper bot's metrics under the LIVE
        # namespace. Unknown  SIM namespace, never LIVE.
        return True


def _metric_bot_for_mode(bot_name, mode_is_sim=None):
    if not bot_name or str(bot_name).endswith(_SIM_TAG):
        return bot_name
    parsed_mode = _coerce_mode_is_sim(mode_is_sim)
    if parsed_mode is None:
        parsed_mode = _is_sim_for(bot_name)
    return f"{bot_name}{_SIM_TAG}" if parsed_mode else bot_name


def _metric_bot(bot_name):
    return _metric_bot_for_mode(bot_name, None)


def metrics_bot_name(bot_name):
    """Public: the SIM/LIVE-namespaced key a bot's trades/PnL/futures_state are
    stored under. The launcher (which reads those tables with its own SQL) must
    use this so it reads a SIM bot's rows under "<bot> (SIM)", not the raw name."""
    return _metric_bot(bot_name)


def metrics_bot_name_for_mode(bot_name, is_sim: bool):
    """Explicit launcher/helper namespace. Does not read bot_config.json."""
    return _metric_bot_for_mode(bot_name, is_sim)


def _sanitize_float(v, default: float = 0.0) -> float:
    if v is None:
        return default
    if isinstance(v, bool):
        return default
    try:
        f = float(v)
    except (TypeError, ValueError, OverflowError):
        return default
    if math.isnan(f) or math.isinf(f):
        return default
    return f


def _optional_fear_greed_db(value) -> int | None:
    """Return a valid 0..100 Fear & Greed index or NULL-safe ``None``."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number) or not number.is_integer():
        return None
    normalized = int(number)
    return normalized if 0 <= normalized <= 100 else None


def _trade_exchange_order_id_db(value) -> str | None:
    """Normalize an optional exchange ID used as an accounting identity key."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("exchange_order_id must not be boolean")
    if isinstance(value, int):
        if value < 0:
            raise ValueError("exchange_order_id integer must be non-negative")
        text = str(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
    else:
        raise ValueError("exchange_order_id must be text or integer")
    if len(text) > 256:
        raise ValueError("exchange_order_id exceeds 256 characters")
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        raise ValueError("exchange_order_id contains control characters")
    return text


def _trade_timestamp_db(value, field_name: str) -> tuple[str, datetime]:
    """Validate one canonical naive-UTC trade timestamp."""
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be UTC timestamp text")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError(f"{field_name} contains control characters")
    text = value.strip()
    try:
        parsed = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
    except ValueError as exc:
        raise ValueError(
            f"{field_name} must use YYYY-MM-DD HH:MM:SS UTC"
        ) from exc
    if parsed.strftime("%Y-%m-%d %H:%M:%S") != text:
        raise ValueError(f"{field_name} must be a canonical UTC timestamp")
    return text, parsed


def _markout_measured_at_db(
    payload: dict,
    measured_at: str | None,
) -> tuple[str, str | None]:
    timing_keys = (
        "due_at",
        "observed_at",
        "measurement_lag_seconds",
    )
    present = [key in payload for key in timing_keys]
    if any(present) and not all(present):
        raise ValueError("markout timing evidence must be complete")
    payload_observed = payload.get("observed_at") if all(present) else None
    observed = (
        _utcnow_str()
        if measured_at is None and payload_observed is None
        else _trade_timestamp_db(
            payload_observed if measured_at is None else measured_at,
            "measured_at",
        )[0]
    )
    if not all(present):
        return observed, None

    due_text, due = _trade_timestamp_db(payload["due_at"], "due_at")
    payload_observed_text, payload_observed_dt = _trade_timestamp_db(
        payload["observed_at"], "observed_at"
    )
    if payload_observed_text != observed:
        raise ValueError("markout observation time conflicts with measured_at")
    lag = _optional_signed_finite_db(payload["measurement_lag_seconds"])
    expected_lag = (payload_observed_dt - due).total_seconds()
    if lag is None or expected_lag < 0.0 or not math.isclose(
        lag,
        expected_lag,
        rel_tol=0.0,
        abs_tol=1e-6,
    ):
        raise ValueError("markout measurement lag is inconsistent")
    if due_text != payload["due_at"]:
        raise ValueError("markout due time is inconsistent")
    return observed, due_text


def _causal_entry_id_db(value, *, required: bool) -> str | None:
    """Normalize an entry lifecycle ID without truncation or coercion."""
    if value is None:
        if required:
            raise ValueError("entry_id is required")
        return None
    if not isinstance(value, str):
        raise ValueError("entry_id must be text")
    text = value.strip()
    if not text:
        if required:
            raise ValueError("entry_id is required")
        return None
    if len(text) > 64:
        raise ValueError("entry_id exceeds 64 characters")
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        raise ValueError("entry_id contains control characters")
    return text


def _bounded_text_db(
    value, field_name: str, *, max_length: int, allow_empty: bool = False
) -> str:
    """Validate bounded identity/metadata text without lossy coercion."""
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be text")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError(f"{field_name} contains control characters")
    text = value.strip()
    if not text and not allow_empty:
        raise ValueError(f"{field_name} is required")
    if len(text) > max_length:
        raise ValueError(f"{field_name} exceeds {max_length} characters")
    return text


def _required_text_db(value, field_name: str, *, max_length: int) -> str:
    return _bounded_text_db(value, field_name, max_length=max_length)


def _canonical_bot_name_db(value) -> str:
    normalized = _required_text_db(
        value, "bot_name", max_length=32
    ).upper()
    if normalized not in _CANONICAL_BOTS:
        raise ValueError(f"unknown bot_name: {normalized}")
    return normalized


def _portfolio_account_type_for_bot(value) -> str | None:
    """Return the authoritative shared wallet for a canonical bot owner."""
    if not isinstance(value, str):
        return None
    normalized = value.strip().upper()
    if normalized in _SPOT_PORTFOLIO_BOTS:
        return "spot"
    if normalized in _FUTURES_PORTFOLIO_BOTS:
        return "futures"
    return None


def _canonical_or_sim_bot_name_db(value) -> str:
    normalized = _required_text_db(
        value, "bot_name", max_length=38
    ).upper()
    if normalized.endswith(_SIM_TAG):
        base = normalized[:-len(_SIM_TAG)].strip()
        return f"{_canonical_bot_name_db(base)}{_SIM_TAG}"
    return _canonical_bot_name_db(normalized)


def _required_finite_float_db(
    value,
    field_name: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be a finite number")
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{field_name} must be a finite number") from exc
    if not math.isfinite(number):
        raise ValueError(f"{field_name} must be a finite number")
    if minimum is not None and number < minimum:
        raise ValueError(f"{field_name} is below its minimum")
    if maximum is not None and number > maximum:
        raise ValueError(f"{field_name} exceeds its maximum")
    return number


def _optional_bounded_float_db(
    value, *, minimum: float, maximum: float
) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number) or not minimum <= number <= maximum:
        return None
    return number


def _optional_bounded_text_db(
    value,
    *,
    max_length: int,
    uppercase: bool = False,
    allowed: set[str] | None = None,
) -> str | None:
    if value is None or not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > max_length:
        return None
    if any(ord(char) < 32 or ord(char) == 127 for char in text):
        return None
    if uppercase:
        text = text.upper()
    if allowed is not None and text not in allowed:
        return None
    return text


#
# Connection
#

_conn_local = threading.local()
_tight_conn_local = threading.local()
_retired_conn_local = threading.local()
_retired_tight_conn_local = threading.local()


def _close_failed_connection_init(conn, retired_owner, primary) -> None:
    retired_owner.conn = conn
    try:
        conn.close()
    except BaseException as cleanup:
        primary.add_note('SQLite rejected handle close: ' + type(cleanup).__name__)
    else:
        retired_owner.conn = None


def _drain_retired_core_connection(owner, *, deadline=None):
    conn = getattr(owner, 'conn', None)
    if conn is not None:
        if deadline is not None:
            remaining_sqlite_timeout(deadline)
        conn.close()
        owner.conn = None
        if deadline is not None:
            remaining_sqlite_timeout(deadline)


def get_connection() -> sqlite3.Connection:
    _drain_retired_core_connection(_retired_conn_local)
    conn = getattr(_conn_local, "conn", None)
    if conn is not None:
        try:
            verify_sqlite_rw_policy(conn)
        except BaseException as primary:
            _close_failed_connection_init(conn, _retired_conn_local, primary)
            _conn_local.conn = None
            raise
        return conn
    ensure_runtime_dirs()
    conn = None
    def retain(handle):
        nonlocal conn
        conn = handle
        _retired_conn_local.conn = handle
    try:
        conn = open_sqlite_rw(DB_PATH, timeout=20.0, on_open=retain, close_on_failure=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=20000")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-20000")
    except BaseException as primary:
        if conn is not None:
            _close_failed_connection_init(conn, _retired_conn_local, primary)
        raise
    _conn_local.conn = conn
    _retired_conn_local.conn = None
    return conn


def _retire_failed_native_publication_connection_db(conn, primary):
    """Quarantine the actual main-thread handle after an unsuccessful rollback."""
    if type(conn) is not sqlite3.Connection or not isinstance(primary, BaseException):
        raise ValueError('actual SQLite connection and transaction primary failure required')
    if getattr(_conn_local, 'conn', None) is not conn:
        if getattr(_retired_conn_local, 'conn', None) is conn:
            _close_failed_connection_init(conn, _retired_conn_local, primary)
            return getattr(_retired_conn_local, 'conn', None) is None
        raise ValueError('actual original main SQLite owner changed before retirement')
    if getattr(_retired_conn_local, 'conn', None) not in (None, conn):
        # get_connection drains this slot before handing out the active handle.
        # Do not overwrite an unrelated retained resource.
        raise ValueError('actual original SQLite retired slot is unexpectedly occupied')
    _retired_conn_local.conn = conn
    _conn_local.conn = None
    _close_failed_connection_init(conn, _retired_conn_local, primary)
    return getattr(_retired_conn_local, 'conn', None) is None


def close_thread_local_conn(*, deadline: float | None = None) -> bool:
    """Close the per-thread SQLite connection for the CURRENT thread. Call from
    worker threads' ``finally`` block at shutdown (or a ``Thread`` join-wrapper)
    so the SQLite file descriptors are released  thread-pool
    threads in ws_feed and the screener spawn/die during normal operation and
    would otherwise accumulate FDs over multi-day uptime.

    Idempotent and bounded. A connection is removed from thread-local state
    only after ``close()`` succeeds, so a persistent failure remains retryable.
    """
    all_closed = True
    for local in (_conn_local, _tight_conn_local, _retired_conn_local, _retired_tight_conn_local):
        conn = getattr(local, "conn", None)
        if conn is None:
            continue
        if deadline is not None and _time.monotonic() >= deadline:
            all_closed = False
            continue
        last_error = None
        closed = False
        for _attempt in range(2):
            if deadline is not None and _time.monotonic() >= deadline:
                break
            try:
                conn.close()
                closed = True
                break
            except Exception as exc:
                last_error = exc
        if closed:
            try:
                del local.conn
            except AttributeError:
                pass
            continue
        all_closed = False
        try:
            from bot_utils.silent_log import silent_log
            silent_log(
                "close thread-local SQLite connection",
                last_error or RuntimeError("connection close returned false"),
            )
        except Exception:
            pass
    return all_closed


def _enable_full_sync_for_venue_boundary(conn) -> int:
    """Require at least FULL, preserving an actual EXTRA setting."""
    if getattr(conn, "in_transaction", False):
        raise RuntimeError(
            "venue-boundary durability must be selected before BEGIN"
        )
    row = conn.execute("PRAGMA synchronous").fetchone()
    if row is None:
        raise RuntimeError("SQLite synchronous mode is unavailable")
    previous = int(row[0])
    try:
        if previous < 2:
            conn.execute("PRAGMA synchronous=FULL")
        confirmed = conn.execute("PRAGMA synchronous").fetchone()
        if confirmed is None or int(confirmed[0]) < 2:
            raise RuntimeError("SQLite FULL durability could not be confirmed")
    except BaseException as exc:
        _restore_sync_after_venue_boundary(conn, previous, exc)
        raise
    return previous


def _restore_sync_after_venue_boundary(
    conn,
    previous: int,
    primary: BaseException | None = None,
) -> None:
    """Restore the default without masking an already durable commit."""
    try:
        conn.execute(f"PRAGMA synchronous={int(previous)}")
    except BaseException as exc:
        # Remaining at least FULL affects only this connection. Make a
        # failed performance-mode restore observable without downgrading the
        # already committed venue boundary.
        if primary is not None:
            try:
                primary.add_note(
                    "restore SQLite synchronous mode after venue boundary: "
                    f"{type(exc).__name__}: {exc}"
                )
            except BaseException:
                pass
        _log_db_background_failure_preserving(
            "restore SQLite synchronous mode after venue boundary",
            exc,
            primary=primary or exc,
        )
        if primary is None and not isinstance(exc, Exception):
            raise


def _tight_connection(*, deadline: float | None = None, retry_busy: bool = False) -> sqlite3.Connection:
    from core.constants import API_RATE_DB_TIMEOUT_SEC
    if deadline is None:
        deadline = _time.monotonic() + API_RATE_DB_TIMEOUT_SEC
    policy_options = {"retry_busy": True} if retry_busy else {}
    _drain_retired_core_connection(_retired_tight_conn_local, deadline=deadline)
    conn = getattr(_tight_conn_local, "conn", None)
    if conn is not None:
        try:
            verify_sqlite_rw_policy(conn, deadline=deadline, **policy_options)
        except BaseException as primary:
            _close_failed_connection_init(conn, _retired_tight_conn_local, primary)
            _tight_conn_local.conn = None
            raise
        return conn
    ensure_runtime_dirs()
    conn = None
    def retain(handle):
        nonlocal conn
        conn = handle
        _retired_tight_conn_local.conn = handle
    try:
        conn = open_sqlite_rw(DB_PATH, timeout=API_RATE_DB_TIMEOUT_SEC, deadline=deadline,
            on_open=retain, close_on_failure=False, **policy_options)
        conn.row_factory = sqlite3.Row
        apply_remaining_busy_timeout(conn, deadline)
    except BaseException as primary:
        if conn is not None:
            _close_failed_connection_init(conn, _retired_tight_conn_local, primary)
        raise
    _tight_conn_local.conn = conn
    _retired_tight_conn_local.conn = None
    return conn


def _rollback_api_gate(conn):
    """Retire a writer whose rollback could not be confirmed; retain ownership."""
    try:
        rollback_sqlite_without_wait(conn)
    except BaseException as primary:
        if getattr(_tight_conn_local, 'conn', None) is conn:
            _tight_conn_local.conn = None
        _close_failed_connection_init(conn, _retired_tight_conn_local, primary)
        raise


def _idle_tight_connection(*, deadline: float, operation: str) -> sqlite3.Connection:
    existing = getattr(_tight_conn_local, "conn", None)
    if existing is not None and existing.in_transaction:
        raise RuntimeError(f"bounded {operation} requires an idle connection")
    return _tight_connection(deadline=deadline, retry_busy=True)


def _read_risk_telemetry(connection, statement, parameters, *, deadline, one=True):
    if deadline is None:
        cursor = connection.execute(statement, parameters)
        return cursor.fetchone() if one else cursor.fetchall()

    def read():
        with closing(connection.execute(statement, parameters)) as cursor:
            return cursor.fetchone() if one else cursor.fetchall()

    connection.set_progress_handler(lambda: int(_time.monotonic() >= deadline), 1000)
    try:
        return retry_sqlite_busy_before_deadline(connection, deadline, read, in_transaction=False)
    finally:
        connection.set_progress_handler(None, 0)


def _write_risk_telemetry(statement, parameters, *, deadline, operation):
    connection = (get_connection() if deadline is None else
                  _idle_tight_connection(deadline=deadline, operation=operation))
    try:
        if deadline is None:
            connection.execute(statement, parameters)
            connection.commit()
            return

        retry_sqlite_busy_before_deadline(
            connection, deadline, lambda: connection.execute("BEGIN IMMEDIATE").close(),
            in_transaction=False,
        )
        connection.set_progress_handler(lambda: int(_time.monotonic() >= deadline), 1000)
        try:
            with closing(connection.execute(statement, parameters)):
                remaining_sqlite_timeout(deadline)
        finally:
            connection.set_progress_handler(None, 0)
        retry_sqlite_busy_before_deadline(
            connection, deadline, connection.commit, in_transaction=True,
            check_completion_deadline=False,
        )
    except BaseException as exc:
        try:
            if deadline is None:
                connection.rollback()
            else:
                _rollback_api_gate(connection)
        except BaseException as rollback_error:
            try:
                exc.add_note(f"rollback {operation}: {type(rollback_error).__name__}: {rollback_error}")
            except BaseException:
                pass
        raise


_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SQL_DDL_RE   = re.compile(r"^[A-Za-z0-9_ ()'\"\.\-]+$")  # column-type only


def _safe_ident(s: str) -> str:
    """Whitelist-validated SQL identifier.

    Raises ValueError for anything outside ``[A-Za-z_][A-Za-z0-9_]*``. Used
    where identifiers must be interpolated into SQL (PRAGMA, ALTER TABLE)
    because they can't be parametrized.
    """
    if not isinstance(s, str) or not _SQL_IDENT_RE.fullmatch(s):
        raise ValueError(f"Unsafe SQL identifier: {s!r}")
    return s


def _safe_ddl(s: str) -> str:
    """Very narrow whitelist for DDL fragments like 'INTEGER DEFAULT 0'."""
    if not isinstance(s, str) or not _SQL_DDL_RE.fullmatch(s):
        raise ValueError(f"Unsafe DDL fragment: {s!r}")
    return s


def _column_exists(conn, table: str, column: str) -> bool:
    # validate identifiers before interpolation
    table = _safe_ident(table)
    rows = conn.execute(f"PRAGMA table_info({table})").fetchall()
    return any(r["name"] == column for r in rows)


def _add_column_if_missing(conn, table: str, column: str, ddl: str) -> None:
    # validate identifiers + DDL
    table = _safe_ident(table)
    column = _safe_ident(column)
    ddl = _safe_ddl(ddl)
    if not _column_exists(conn, table, column):
        try:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
        except Exception as e:
            if _column_exists(conn, table, column):
                return
            raise RuntimeError(
                f"Migration failed for {table}.{column}: {e}"
            ) from e


_INIT_DB_LOCK = threading.Lock()
_INIT_DB_DONE = False
_SCHEMA_LOCK_NAME = "schema_migration"
# VACUUM coordinator lock  only one process per cluster vacuums
_VACUUM_LOCK_NAME = "vacuum_coordinator"
_MAINTENANCE_LOCK_NAME = "maintenance_coordinator"
_ADVISORY_LOCK_MAX_TTL_SEC = 24 * 3600
_VACUUM_LOCK_TTL_SEC = 7 * 24 * 3600


class AdvisoryLockIntegrityError(ValueError):
    """Persisted lock metadata cannot establish a safe lease boundary."""


def _validated_advisory_lock_db(
    lock_name, holder_id, ttl_sec=None, *, validate_ttl: bool = False
) -> tuple[str, str, int | float | None]:
    validated_lock = _required_text_db(
        lock_name, "lock_name", max_length=128
    )
    validated_holder = _required_text_db(
        holder_id, "holder_id", max_length=128
    )
    if not validate_ttl:
        return validated_lock, validated_holder, None
    if isinstance(ttl_sec, bool) or not isinstance(ttl_sec, (int, float)):
        raise ValueError("ttl_sec must be a finite number")
    max_ttl_sec = (
        _VACUUM_LOCK_TTL_SEC
        if validated_lock == _VACUUM_LOCK_NAME
        else _ADVISORY_LOCK_MAX_TTL_SEC
    )
    if not math.isfinite(ttl_sec) or not 0 < ttl_sec <= max_ttl_sec:
        raise ValueError(
            f"ttl_sec must be above 0 and at most {max_ttl_sec}"
        )
    return validated_lock, validated_holder, ttl_sec


def _validated_advisory_expiry_db(value) -> str:
    if not isinstance(value, str):
        raise AdvisoryLockIntegrityError("advisory lock expiry is invalid")
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError) as exc:
        raise AdvisoryLockIntegrityError(
            "advisory lock expiry is invalid"
        ) from exc
    if parsed.strftime("%Y-%m-%d %H:%M:%S") != value:
        raise AdvisoryLockIntegrityError("advisory lock expiry is invalid")
    return value


def _rollback_transaction_preserving(
    conn,
    primary: BaseException,
    context: str,
) -> bool:
    """Attempt one rollback without replacing the authoritative failure."""
    try:
        conn.rollback()
        return True
    except BaseException as rollback_error:
        try:
            primary.add_note(
                f"rollback {context}: "
                f"{type(rollback_error).__name__}: {rollback_error}"
            )
        except BaseException:
            pass
        return False


def _rollback_order_intent_transaction(conn, primary: BaseException, context: str, *, tight: bool) -> bool:
    if not tight:
        return _rollback_transaction_preserving(conn, primary, context)
    try:
        _rollback_api_gate(conn)
        return True
    except BaseException as rollback_error:
        try:
            primary.add_note(
                f"rollback {context}: "
                f"{type(rollback_error).__name__}: {rollback_error}"
            )
        except BaseException:
            pass
        return False


def _rollback_advisory_transaction(
    conn,
    primary: BaseException,
    context: str,
) -> bool:
    return _rollback_transaction_preserving(conn, primary, context)


def _try_advisory_lock(conn, lock_name: str, holder_id: str,
                        ttl_sec: int = 60,
                        raise_operational: bool = False) -> bool:
    """Try to acquire a named cross-process advisory lock backed by the
    ``advisory_locks`` table. Returns True if we got the lock, False if
    another holder has it.

    Generalised so the vacuum scheduler and any future cross-process
    coordinator can reuse the same mechanism instead of per-process timers.
    """
    lock_name, holder_id, validated_ttl = _validated_advisory_lock_db(
        lock_name, holder_id, ttl_sec, validate_ttl=True
    )
    assert validated_ttl is not None
    ttl_sec = validated_ttl
    now = _utcnow()
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    expires_at = (now + timedelta(seconds=ttl_sec)).strftime(
        "%Y-%m-%d %H:%M:%S")
    transaction_maybe_active = False
    try:
        transaction_maybe_active = True
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT expires_at FROM advisory_locks WHERE lock_name=?",
            (lock_name,),
        ).fetchone()
        if existing is not None:
            _validated_advisory_expiry_db(existing[0])
        # Sweep expired holders before contesting
        conn.execute(
            "DELETE FROM advisory_locks WHERE expires_at < ? "
            "AND strftime('%Y-%m-%d %H:%M:%S', julianday(expires_at))="
            "expires_at",
            (now_str,),
        )
        try:
            conn.execute(
                "INSERT INTO advisory_locks "
                "(lock_name, holder_id, acquired_at, expires_at) "
                "VALUES (?,?,?,?)",
                (lock_name, holder_id, now_str, expires_at))
            conn.commit()
            return True
        except sqlite3.IntegrityError as exc:
            rollback_ok = _rollback_advisory_transaction(
                conn,
                exc,
                "advisory-lock conflict",
            )
            transaction_maybe_active = False
            if rollback_ok:
                return False
            raise
    except BaseException as exc:
        if transaction_maybe_active:
            _rollback_advisory_transaction(
                conn,
                exc,
                "advisory-lock acquisition",
            )
        if isinstance(exc, sqlite3.OperationalError) and not raise_operational:
            return False
        raise


def _try_or_renew_advisory_lease(
    conn,
    lock_name: str,
    holder_id: str,
    *,
    ttl_sec: int | float,
) -> bool:
    """Acquire or renew one process lease without write-locking followers.

    The optimistic read keeps non-owners out of ``BEGIN IMMEDIATE`` during a
    healthy lease. The transaction repeats the ownership check so expiry and
    concurrent acquisition remain race-free.
    """
    lock_name, holder_id, validated_ttl = _validated_advisory_lock_db(
        lock_name,
        holder_id,
        ttl_sec,
        validate_ttl=True,
    )
    assert validated_ttl is not None
    now = _utcnow()
    now_str = now.strftime("%Y-%m-%d %H:%M:%S")
    expires_at = (now + timedelta(seconds=validated_ttl)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    transaction_maybe_active = False
    owner_conflict = False
    try:
        row = conn.execute(
            "SELECT holder_id, expires_at FROM advisory_locks WHERE lock_name=?",
            (lock_name,),
        ).fetchone()
        if row is not None:
            _validated_advisory_expiry_db(row[1])
        if (
            row is not None
            and str(row[0]) != holder_id
            and str(row[1]) >= now_str
        ):
            return False
        transaction_maybe_active = True
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "DELETE FROM advisory_locks WHERE lock_name=? AND expires_at < ? "
            "AND strftime('%Y-%m-%d %H:%M:%S', julianday(expires_at))="
            "expires_at",
            (lock_name, now_str),
        )
        row = conn.execute(
            "SELECT holder_id, expires_at FROM advisory_locks WHERE lock_name=?",
            (lock_name,),
        ).fetchone()
        if row is not None:
            _validated_advisory_expiry_db(row[1])
        if row is None:
            conn.execute(
                "INSERT INTO advisory_locks "
                "(lock_name, holder_id, acquired_at, expires_at) "
                "VALUES (?,?,?,?)",
                (lock_name, holder_id, now_str, expires_at),
            )
        elif str(row[0]) == holder_id:
            conn.execute(
                "UPDATE advisory_locks SET expires_at="
                "CASE WHEN expires_at>? THEN expires_at ELSE ? END "
                "WHERE lock_name=? AND holder_id=?",
                (expires_at, expires_at, lock_name, holder_id),
            )
        else:
            owner_conflict = True
        if not owner_conflict:
            conn.commit()
            transaction_maybe_active = False
            return True
    except BaseException as exc:
        if transaction_maybe_active:
            _rollback_advisory_transaction(
                conn,
                exc,
                "advisory-lease acquisition",
            )
        if isinstance(exc, sqlite3.OperationalError):
            return False
        raise
    # A raced owner conflict is a normal denial only after the transaction is
    # demonstrably closed. A rollback failure is its own authoritative error.
    conn.rollback()
    return False


def _log_db_background_failure(context: str, exc: BaseException) -> None:
    try:
        from bot_utils.silent_log import silent_log
        silent_log(context, exc)
    except Exception:
        pass


def _log_db_background_failure_preserving(
    context: str,
    exc: BaseException,
    *,
    primary: BaseException | None = None,
) -> None:
    """Keep diagnostics strictly secondary to an authoritative failure."""
    try:
        _log_db_background_failure(context, exc)
    except BaseException as log_error:
        target = primary if primary is not None else exc
        try:
            target.add_note(
                "DB background failure logger failed: "
                f"{type(log_error).__name__}: {log_error}"
            )
        except BaseException:
            pass


def _release_advisory_lock(conn, lock_name: str, holder_id: str) -> bool:
    """Release an internal lease with bounded retry and clean transactions."""
    last_error = None
    for _attempt in range(2):
        try:
            conn.execute(
                "DELETE FROM advisory_locks WHERE lock_name=? AND holder_id=?",
                (lock_name, holder_id),
            )
            conn.commit()
            return True
        except BaseException as exc:
            last_error = exc
            rollback_ok = _rollback_advisory_transaction(
                conn,
                exc,
                "internal advisory-lock release",
            )
            if not isinstance(exc, Exception):
                raise
            if not rollback_ok:
                break
    _log_db_background_failure_preserving(
        "release internal advisory lock",
        last_error or RuntimeError("advisory lock release failed"),
        primary=last_error,
    )
    return False


def _release_advisory_lock_before_deadline(
    conn,
    lock_name: str,
    holder_id: str,
    *,
    deadline: float,
) -> bool:
    """Single exact-holder release bounded by one shared monotonic deadline."""

    def apply_remaining_busy_timeout() -> None:
        remaining = max(0.0, deadline - _steady_monotonic())
        milliseconds = min(int(remaining * 1000), 2_147_483_647)
        conn.execute(f"PRAGMA busy_timeout={milliseconds}")

    try:
        apply_remaining_busy_timeout()
        conn.execute(
            "DELETE FROM advisory_locks WHERE lock_name=? AND holder_id=?",
            (lock_name, holder_id),
        )
        apply_remaining_busy_timeout()
        conn.commit()
        return True
    except BaseException as exc:
        cleanup_errors: list[tuple[str, BaseException]] = []
        try:
            apply_remaining_busy_timeout()
        except BaseException as timeout_exc:
            cleanup_errors.append(
                ("set rollback busy timeout", timeout_exc)
            )
        try:
            conn.rollback()
        except BaseException as rollback_exc:
            cleanup_errors.append(
                ("rollback deadline-bounded advisory lock release", rollback_exc)
            )
        for context, cleanup_error in cleanup_errors:
            try:
                exc.add_note(
                    f"{context}: {type(cleanup_error).__name__}: "
                    f"{cleanup_error}"
                )
            except BaseException:
                pass
        _log_db_background_failure_preserving(
            "deadline-bounded advisory lock release",
            exc,
            primary=exc,
        )
        if not isinstance(exc, Exception):
            raise
        return False


def _try_schema_lock(conn, holder_id: str, ttl_sec: int = 60) -> bool:
    """Back-compat shim  delegates to the generalised advisory lock."""
    return _try_advisory_lock(conn, _SCHEMA_LOCK_NAME, holder_id, ttl_sec)


def _release_schema_lock(conn, holder_id: str) -> bool:
    """Back-compat shim  delegates to the generalised advisory lock."""
    return _release_advisory_lock(conn, _SCHEMA_LOCK_NAME, holder_id)


def _ensure_advisory_locks_table(conn) -> None:
    conn.execute("""
    CREATE TABLE IF NOT EXISTS advisory_locks (
        lock_name   TEXT PRIMARY KEY,
        holder_id   TEXT NOT NULL,
        acquired_at TEXT NOT NULL,
        expires_at  TEXT NOT NULL
    )""")
    conn.commit()


_AUTO_TRANSIENT_CLAIM_TTL_MINUTES = 30

# Process-local edge notification for newly committed markout work.  SQLite
# remains the durable/cross-process source of truth; workers retain a bounded
# fallback poll for producer crashes and rolling upgrades.
_MARKOUT_QUEUE_WAKEUP_EVENT = threading.Event()
_MARKOUT_QUEUE_WAKEUP_EVENTS = {
    "futures": threading.Event(),
    "spot": threading.Event(),
}


def get_markout_queue_wakeup_event(
    worker_family: str | None = None,
) -> threading.Event:
    """Return an independently consumable process-local markout wakeup edge."""
    if worker_family is None:
        return _MARKOUT_QUEUE_WAKEUP_EVENT
    if not isinstance(worker_family, str):
        raise ValueError("markout worker family is invalid")
    family = worker_family.strip().lower()
    try:
        return _MARKOUT_QUEUE_WAKEUP_EVENTS[family]
    except KeyError as exc:
        raise ValueError("markout worker family is unsupported") from exc


def _notify_markout_queue_changed() -> None:
    _MARKOUT_QUEUE_WAKEUP_EVENT.set()
    # Each family clears only its own edge.  A single shared Event lets (for
    # example) the SPOT worker consume a FUTURES wakeup before the FUTURES
    # worker observes it.  SQLite remains authoritative; these independent
    # edges preserve prompt delivery without changing durable queue semantics.
    for wakeup_event in _MARKOUT_QUEUE_WAKEUP_EVENTS.values():
        wakeup_event.set()

_MARKOUT_TIME_VALID_SQL = """(
    strftime('%Y-%m-%d %H:%M:%S', julianday(due_at))=due_at
    AND (
        next_attempt_at IS NULL
        OR strftime(
            '%Y-%m-%d %H:%M:%S', julianday(next_attempt_at)
        )=next_attempt_at
    )
)"""
_MARKOUT_TIME_INVALID_SQL = """(
    strftime('%Y-%m-%d %H:%M:%S', julianday(due_at)) IS NULL
    OR strftime('%Y-%m-%d %H:%M:%S', julianday(due_at))!=due_at
    OR (
        next_attempt_at IS NOT NULL
        AND (
            strftime(
                '%Y-%m-%d %H:%M:%S', julianday(next_attempt_at)
            ) IS NULL
            OR strftime(
                '%Y-%m-%d %H:%M:%S', julianday(next_attempt_at)
            )!=next_attempt_at
        )
    )
)"""


def _strict_claim_extra_object(raw) -> dict | None:
    """Parse bounded claim metadata without ambiguous JSON semantics."""
    if raw is None:
        return {}
    if not isinstance(raw, str) or len(raw) > 64 * 1024:
        return None

    def without_duplicates(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate claim metadata key: {key}")
            result[key] = value
        return result

    def reject_constant(value):
        raise ValueError(f"invalid claim metadata constant: {value}")

    try:
        parsed = json.loads(
            raw,
            object_pairs_hook=without_duplicates,
            parse_constant=reject_constant,
        )
    except (TypeError, ValueError, json.JSONDecodeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _physical_claim_generic_delete_allowed_db(raw):
    """Absent-carrier legacy cleanup only; no Anchorfinalizer authority here."""
    extra = _strict_claim_extra_object(raw)
    return (extra is not None and 'futures_physical_close_pending_v1' not in extra
        and 'futrend_cash_abort_fence_v1' not in extra
        and 'futrend_exit_reporting_v1' not in extra
        and 'futrend_zero_terminal_checkpoint_v1' not in extra
        and 'futrend_cash_retired_batch_v1' not in extra

        and 'futrend_locally_unsent_full_checkpoint_v1' not in extra)


def _assert_no_generic_futrend_cash_write_db(conn, *, bot_name, symbol, trade_is_sim, is_futures,
        entry_id=None, exchange_order_id=None):
    """Protected carrier cash may only use the original typed fenced writer.

    The old generic trade writer has no full batch/source/event/Fence protocol;
    it cannot bypass a pending carrier through an otherwise valid API payload.
    """
    if bot_name != 'FUTREND' or trade_is_sim != 0 or not is_futures:
        return
    if not conn.in_transaction:
        raise ValueError('original generic trade transaction required')
    rows = conn.execute('''SELECT CASE WHEN extra_json IS NULL THEN NULL
        WHEN length(CAST(extra_json AS BLOB))<=65536
        THEN extra_json ELSE '' END FROM bot_open_positions WHERE bot_name='FUTREND'
        AND (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!'
            OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') LIMIT 2''',
        _literal_symbol_match_params(_base_symbol(symbol))).fetchall()
    if len(rows) > 1 or any(not _physical_claim_generic_delete_allowed_db(row[0]) for row in rows):
        raise ValueError('protected FUTREND cash requires actual typed plan/event/fence writer')
    _assert_no_closed_futrend_generic_trade_db(conn, symbol=symbol,
        entry_id=entry_id, exchange_order_id=exchange_order_id)


def _assert_no_physical_claim_delete_db(conn, bot_name, symbol, *, aliases=False):
    if not conn.in_transaction:
        raise ValueError('physical claim cleanup guard requires original transaction')
    if aliases:
        rows = conn.execute('''SELECT CASE WHEN extra_json IS NULL THEN NULL
            WHEN length(CAST(extra_json AS BLOB))<=65536
            THEN extra_json ELSE '' END FROM bot_open_positions WHERE bot_name=?
            AND (symbol=? OR symbol LIKE ? ESCAPE '!' OR symbol LIKE ? ESCAPE '!') LIMIT 129''',
            (bot_name, *_literal_symbol_match_params(_base_symbol(symbol)))).fetchall()
    else:
        rows = conn.execute('''SELECT CASE WHEN extra_json IS NULL THEN NULL
            WHEN length(CAST(extra_json AS BLOB))<=65536
            THEN extra_json ELSE '' END FROM bot_open_positions WHERE bot_name=? AND symbol=? LIMIT 2''',
            (bot_name, symbol)).fetchall()
    if len(rows) > (128 if aliases else 1):
        raise ValueError('ambiguous physical claim cleanup scope')
    if any(not _physical_claim_generic_delete_allowed_db(row[0]) for row in rows):
        raise ValueError('physical pending claim requires original atomic anchor finalizer')


def _assert_physical_claim_upsert_db(conn, *, bot_name, symbol, incoming_row,
        state, physical_carrier_runtime_scope):
    """Validate actual old/new SQL claim DATA in the original write transaction."""
    if not conn.in_transaction:
        raise ValueError('physical claim transition requires original transaction')
    _assert_no_closed_futrend_claim_recreation_db(conn, bot_name=bot_name,
        symbol=symbol, incoming_row=incoming_row)
    field = 'futures_physical_close_pending_v1'
    abort_field = 'futrend_cash_abort_fence_v1'
    reporting_field = 'futrend_exit_reporting_v1'
    zero_field = 'futrend_zero_terminal_checkpoint_v1'
    retired_field = 'futrend_cash_retired_batch_v1'
    unsent_field = 'futrend_locally_unsent_full_checkpoint_v1'
    rows = conn.execute('''SELECT CASE WHEN extra_json IS NULL THEN NULL
        WHEN length(CAST(extra_json AS BLOB))<=65536
        THEN extra_json ELSE '' END,buy_price,buy_time,amount,invested_usdt,leverage,position_type,state
        FROM bot_open_positions WHERE bot_name=? AND symbol=? LIMIT 2''',
        (bot_name, symbol)).fetchall()
    if len(rows) > 1:
        raise ValueError('ambiguous actual claim row')
    previous = _strict_claim_extra_object(rows[0][0]) if rows else {}
    if previous is None:
        raise ValueError('malformed actual claim preimage')
    if rows:
        previous = dict(previous, buy=rows[0][1], buy_price=rows[0][1], buy_time=rows[0][2],
            amount=rows[0][3], invested_usdt=rows[0][4], leverage=rows[0][5], position_type=rows[0][6])
    from core.futrend_cash_orphan_sql import assert_retained_restore_claim_cas_db
    assert_retained_restore_claim_cas_db(conn, incoming_row,
        runtime_scope=physical_carrier_runtime_scope, symbol=symbol)
    if (bot_name == 'FUTREND' and rows and field not in previous
            and any(key in previous or key in incoming_row for key in
                    ('futrend_open_funding_revision', 'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1'))):
        from trading.futrend_cash_batch_plan import canonical
        funding_keys = ('funding_paid', 'funding_next_check_at', 'futrend_open_funding_revision',
                        'futrend_open_funding_observation_v1', 'futrend_open_source_body_ref_v1')
        prior = {key: previous[key] for key in funding_keys if key in previous}
        incoming = {key: incoming_row[key] for key in funding_keys if key in incoming_row}
        if canonical(prior) != canonical(incoming):
            raise ValueError('generic OPEN claim mirror cannot change protected funding revision')
    recovery_flag = 'futrend_open_source_recovery_unverified_v1'
    if bot_name == 'FUTREND' and (recovery_flag in incoming_row or recovery_flag in previous):
        if (recovery_flag in incoming_row and incoming_row[recovery_flag] is not True
                or previous.get(recovery_flag) is True and incoming_row.get(recovery_flag) is not True):
            raise ValueError('generic claim mirror cannot heal OPEN source recovery data')
    if not any(key in previous or key in incoming_row for key in (field, abort_field, reporting_field, zero_field, retired_field, unsent_field)):
        return
    if rows and rows[0][7] != 'OPEN':
        raise ValueError('actual protected claim must already be OPEN')
    if field in previous and field not in incoming_row:
        raise ValueError('physical carrier cannot disappear from claim mirror')
    if bot_name != 'FUTREND' or state != 'OPEN' or physical_carrier_runtime_scope is None:
        raise ValueError('physical carrier requires actual LIVE runtime context and open claim')
    if incoming_row.get('claim_release_pending', False) is not False:
        raise ValueError('physical pending claim cannot stage generic release')
    from trading.futures_physical_close_pending import (validate_physical_pending,
        assert_carrier_transition, assert_reporting_transition, validate_zero_terminal_checkpoint)
    if field in previous:
        validate_physical_pending(previous[field], row=previous, bot_name=bot_name,
            mode_is_sim=False, symbol=symbol, runtime_scope=physical_carrier_runtime_scope)
    if field in incoming_row:
        validate_physical_pending(incoming_row[field], row=incoming_row, bot_name=bot_name,
            mode_is_sim=False, symbol=symbol, runtime_scope=physical_carrier_runtime_scope)
    if previous.get(zero_field) is not None:
        validate_zero_terminal_checkpoint(previous[zero_field], row=previous,
            runtime_scope=physical_carrier_runtime_scope)
        if incoming_row.get(zero_field) is None:
            raise ValueError('generic claim mirror cannot remove terminal-zero checkpoint')
    if incoming_row.get(zero_field) is not None:
        validate_zero_terminal_checkpoint(incoming_row[zero_field], row=incoming_row,
            runtime_scope=physical_carrier_runtime_scope)
    retired_mirror = False
    if previous.get(retired_field) is not None or incoming_row.get(retired_field) is not None:
        from trading.futures_physical_close_pending import validate_retired_batch_checkpoint
        if previous.get(retired_field) is not None:
            validate_retired_batch_checkpoint(previous[retired_field], row=previous,
                runtime_scope=physical_carrier_runtime_scope)
            if incoming_row.get(retired_field) is None:
                raise ValueError('generic claim mirror cannot remove retired-batch checkpoint')
        if incoming_row.get(retired_field) is not None:
            validate_retired_batch_checkpoint(incoming_row[retired_field], row=incoming_row,
                runtime_scope=physical_carrier_runtime_scope)
        retired_mirror = _is_futrend_completed_batch_mirror_db(conn, previous, incoming_row,
            runtime_scope=physical_carrier_runtime_scope, symbol=symbol)
    zero_mirror = _is_futrend_zero_terminal_mirror_db(conn, previous, incoming_row,
        runtime_scope=physical_carrier_runtime_scope, symbol=symbol)
    if abort_field in previous:
        _verify_futrend_cash_abort_fence_reference_db(conn, previous[abort_field],
            runtime_scope=physical_carrier_runtime_scope, entry_id=previous.get('entry_id'))
        if abort_field not in incoming_row:
            raise ValueError('generic claim mirror cannot remove retained abort fence')
    if abort_field in incoming_row:
        _verify_futrend_cash_abort_fence_reference_db(conn, incoming_row[abort_field],
            runtime_scope=physical_carrier_runtime_scope, entry_id=incoming_row.get('entry_id'))
        if incoming_row.get(abort_field) != previous.get(abort_field):
            if _is_futrend_fenced_reset_mirror_db(conn, previous, incoming_row,
                    runtime_scope=physical_carrier_runtime_scope, symbol=symbol):
                return
    unsent_mirror = _is_futrend_locally_unsent_claim_mirror(
        previous, incoming_row, runtime_scope=physical_carrier_runtime_scope, symbol=symbol,
    )
    if zero_mirror or retired_mirror or unsent_mirror:
        return
    # Original trigger telemetry was frozen by TradeState before submit; stale
    # SQL quote/reporting columns cannot reconstruct its historical values.
    assert_reporting_transition(previous, incoming_row)
    assert_carrier_transition(previous, incoming_row)
    from core.futrend_cash_orphan_sql import assert_new_claim_wal_db
    assert_new_claim_wal_db(conn, previous, incoming_row,
        runtime_scope=physical_carrier_runtime_scope, symbol=symbol)


def _purge_junk_claims(conn) -> None:
    """One-shot startup cleanup of the claims registry:
      old, exactly empty CLAIMING/ADOPTING placeholders = leaked transients
        (a real open upgrades to state='OPEN' within seconds).

    Malformed ownership or money evidence is never cleanup fodder.  In
    particular, market-shaped bot names, negative values, invalid timestamps
    and unreadable metadata remain visible for fail-closed reconciliation.
    """
    try:
        conn.execute("BEGIN IMMEDIATE")
        cutoff = (
            _utcnow() - timedelta(minutes=_AUTO_TRANSIENT_CLAIM_TTL_MINUTES)
        ).strftime("%Y-%m-%d %H:%M:%S")
        stale_rows = conn.execute(
            "SELECT bot_name, symbol, extra_json "
            "FROM bot_open_positions "
            "WHERE state IN ('CLAIMING','ADOPTING') "
            "AND amount = 0 "
            "AND invested_usdt = 0 "
            "AND buy_price = 0 "
            "AND buy_time = '' "
            "AND leverage = 1 "
            "AND position_type IN ('SPOT','FUTURES','LONG','SHORT') "
            "AND strftime('%Y-%m-%d %H:%M:%S', julianday(opened_at)) "
            "    = opened_at "
            "AND opened_at < ?",
            (cutoff,),
        ).fetchall()
        for bot_name, symbol, extra_json in stale_rows:
            extra = _strict_claim_extra_object(extra_json)
            if extra is None or not _physical_claim_generic_delete_allowed_db(extra_json):
                continue
            entry_id = None
            if "entry_id" in extra:
                try:
                    entry_id = _causal_entry_id_db(
                        extra.get("entry_id"), required=True
                    )
                except (TypeError, ValueError):
                    continue
            if entry_id is not None:
                intent_row = conn.execute(
                    "SELECT 1 FROM order_intents "
                    "WHERE intent_id=?",
                    (entry_id,),
                ).fetchone()
                if intent_row is not None:
                    # Any journal row with this immutable entry id is durable
                    # recovery evidence. A scope mismatch is contradictory,
                    # not proof that the claim is disposable; reconciliation
                    # must keep it visible and fail closed.
                    continue
            conn.execute(
                "DELETE FROM bot_open_positions "
                "WHERE bot_name=? AND symbol=? "
                "AND state IN ('CLAIMING','ADOPTING') "
                "AND amount = 0 "
                "AND invested_usdt = 0 "
                "AND buy_price = 0 "
                "AND buy_time = '' "
                "AND leverage = 1 "
                "AND position_type IN ('SPOT','FUTURES','LONG','SHORT') "
                "AND strftime('%Y-%m-%d %H:%M:%S', julianday(opened_at)) "
                "    = opened_at "
                "AND opened_at < ?",
                (bot_name, symbol, cutoff),
            )
        conn.commit()
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_exc:
            try:
                exc.add_note(
                    "rollback junk claim purge: "
                    f"{type(rollback_exc).__name__}: {rollback_exc}"
                )
            except BaseException:
                pass
            _log_db_background_failure_preserving(
                "rollback junk claim purge",
                rollback_exc,
                primary=exc,
            )
        raise


def _portfolio_reservation_matches_intent_db(
    reservation,
    *,
    intent_id,
    bot_name,
    mode,
    symbol,
    allowed_statuses: frozenset[str],
) -> bool:
    """Validate one durable reservation against its authoritative intent."""
    try:
        expected_intent = _causal_entry_id_db(intent_id, required=True)
        reservation_intent = _causal_entry_id_db(
            reservation["intent_id"], required=True
        )
        expected_bot = _canonical_bot_name_db(bot_name)
        reservation_bot = _canonical_bot_name_db(reservation["bot_name"])
        created_at, created_dt = _trade_timestamp_db(
            reservation["created_at"], "reservation created_at"
        )
        expires_at, expires_dt = _trade_timestamp_db(
            reservation["expires_at"], "reservation expires_at"
        )
        notional = _optional_finite_db(reservation["notional_usdt"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    expected_base = _base_symbol(symbol)
    reservation_symbol = reservation["symbol"]
    reservation_status = reservation["status"]
    return (
        intent_id == expected_intent
        and reservation["intent_id"] == reservation_intent == expected_intent
        and reservation["reservation_id"] == f"res:{expected_intent}"
        and bot_name == expected_bot
        and reservation["bot_name"] == reservation_bot == expected_bot
        and mode == "LIVE"
        and reservation["mode"] == "LIVE"
        and isinstance(symbol, str)
        and bool(expected_base)
        and isinstance(reservation_symbol, str)
        and reservation_symbol == _base_symbol(reservation_symbol) == expected_base
        and isinstance(reservation_status, str)
        and reservation_status in allowed_statuses
        and reservation_status in _PORTFOLIO_RESERVATION_STATUSES
        and reservation["created_at"] == created_at
        and reservation["expires_at"] == expires_at
        and expires_dt > created_dt
        and notional is not None
        and notional > 0.0
    )


def _portfolio_claim_matches_intent_db(
    claim,
    *,
    intent_id,
    bot_name,
    symbol,
    direction,
) -> bool:
    """Validate one surviving claim against its causal LIVE entry intent."""
    try:
        expected_intent = _causal_entry_id_db(intent_id, required=True)
        expected_bot = _canonical_bot_name_db(bot_name)
        expected_base = _base_symbol(symbol)
        raw_direction = direction
        expected_direction = _required_text_db(
            direction, "order intent direction", max_length=5
        ).upper()
        claim_bot = _canonical_bot_name_db(claim["bot_name"])
        claim_symbol = claim["symbol"]
        raw_position_type = claim["position_type"]
        raw_state = claim["state"]
        claim_extra = _strict_claim_extra_object(claim["extra_json"])
        raw_claim_intent = (
            claim_extra.get("entry_id")
            if claim_extra is not None else None
        )
        claim_intent = _causal_entry_id_db(
            raw_claim_intent,
            required=True,
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    if not isinstance(raw_position_type, str) or not isinstance(raw_state, str):
        return False
    position_type = raw_position_type.strip().upper()
    claim_state = raw_state.strip().upper()
    if (
        not expected_base
        or expected_direction not in {"LONG", "SHORT"}
        or raw_direction != expected_direction
        or claim["bot_name"] != claim_bot
        or claim_bot != expected_bot
        or not isinstance(claim_symbol, str)
        or not claim_symbol
        or claim_symbol != _base_symbol(claim_symbol)
        or claim_symbol != expected_base
        or raw_position_type != position_type
        or position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}
        or raw_state != claim_state
        or claim_state not in {"CLAIMING", "ADOPTING", "OPEN"}
        or raw_claim_intent != claim_intent
        or claim_intent != expected_intent
    ):
        return False
    owner_account = _portfolio_account_type_for_bot(claim_bot)
    position_account = (
        "futures" if _is_futures_ptype(position_type) else "spot"
    )
    if owner_account is None or owner_account != position_account:
        return False
    claim_direction = {
        "SPOT": "LONG",
        "LONG": "LONG",
        "SHORT": "SHORT",
    }.get(position_type)
    return claim_direction is None or claim_direction == expected_direction


def _reconcile_portfolio_reservations(conn) -> tuple[int, int]:
    """Repair durable reservation state from authoritative entry evidence.

    Finalized order intents own the consumed/released decision.  An expired
    reservation without either a journal row or a surviving claim is a
    pre-journal crash remnant and can no longer represent an admitted entry.
    Ambiguous rows remain ACTIVE so restart recovery stays fail-closed.
    """
    try:
        conn.execute("BEGIN IMMEDIATE")
        terminal_candidates = conn.execute(
            """SELECT reservation.reservation_id,
                      reservation.intent_id,
                      reservation.bot_name,
                      reservation.symbol,
                      reservation.notional_usdt,
                      reservation.mode,
                      reservation.status,
                      reservation.created_at,
                      reservation.expires_at,
                      intent.intent_id,
                      intent.bot_name,
                      intent.mode,
                      intent.symbol,
                      intent.direction,
                      intent.filled_amount
                 FROM portfolio_reservations AS reservation
                 JOIN order_intents AS intent
                   ON intent.intent_id=reservation.intent_id
                WHERE reservation.status IN ('ACTIVE', 'CONSUMED')
                  AND intent.status='FINALIZED'
                  AND intent.filled_amount >= 0
                  AND (
                      reservation.status='ACTIVE'
                      OR intent.filled_amount=0
                  )"""
        ).fetchall()
        terminal = 0
        for candidate in terminal_candidates:
            (
                reservation_id,
                intent_id,
                reservation_bot,
                reservation_symbol,
                reservation_notional,
                reservation_mode,
                reservation_status,
                reservation_created_at,
                reservation_expires_at,
                journal_intent_id,
                intent_bot,
                intent_mode,
                intent_symbol,
                intent_direction,
                raw_filled_amount,
            ) = candidate
            filled_amount = _optional_finite_db(raw_filled_amount)
            reservation = {
                "reservation_id": reservation_id,
                "intent_id": intent_id,
                "bot_name": reservation_bot,
                "symbol": reservation_symbol,
                "notional_usdt": reservation_notional,
                "mode": reservation_mode,
                "status": reservation_status,
                "created_at": reservation_created_at,
                "expires_at": reservation_expires_at,
            }
            if filled_amount is None or filled_amount < 0.0 or not (
                _portfolio_reservation_matches_intent_db(
                    reservation,
                    intent_id=journal_intent_id,
                    bot_name=intent_bot,
                    mode=intent_mode,
                    symbol=intent_symbol,
                    allowed_statuses=frozenset(("ACTIVE", "CONSUMED")),
                )
            ):
                continue
            if filled_amount > 0.0:
                claim = conn.execute(
                    """SELECT bot_name, symbol, position_type, state,
                              extra_json
                         FROM bot_open_positions
                        WHERE bot_name=? AND symbol=?""",
                    (reservation_bot, reservation_symbol),
                ).fetchone()
                if claim is not None and not _portfolio_claim_matches_intent_db(
                    claim,
                    intent_id=journal_intent_id,
                    bot_name=intent_bot,
                    symbol=intent_symbol,
                    direction=intent_direction,
                ):
                    continue
            next_status = "CONSUMED" if filled_amount > 0.0 else "RELEASED"
            cursor = conn.execute(
                """UPDATE portfolio_reservations
                      SET status=?
                    WHERE reservation_id=?
                      AND intent_id=?
                      AND bot_name=?
                      AND symbol=?
                      AND mode=?
                      AND status=?""",
                (
                    next_status,
                    reservation_id,
                    intent_id,
                    reservation_bot,
                    reservation_symbol,
                    reservation_mode,
                    reservation_status,
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError(
                    "terminal reservation reconciliation lost generation"
                )
            terminal += 1
        expiry_candidates = conn.execute(
            """SELECT reservation.reservation_id,
                      reservation.intent_id,
                      reservation.bot_name,
                      reservation.symbol,
                      reservation.notional_usdt,
                      reservation.mode,
                      reservation.created_at,
                      reservation.expires_at
                 FROM portfolio_reservations AS reservation
                WHERE reservation.status='ACTIVE'
                  AND strftime(
                      '%Y-%m-%d %H:%M:%S', reservation.expires_at
                  )=reservation.expires_at
                  AND reservation.expires_at <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM order_intents AS intent
                       WHERE intent.intent_id=reservation.intent_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM bot_open_positions AS claim
                       WHERE claim.bot_name=reservation.bot_name
                         AND claim.symbol=reservation.symbol
                         AND UPPER(TRIM(COALESCE(claim.state, '')))
                             NOT IN ('CLOSED', 'FLAT')
                  )""",
            (_utcnow_str(),),
        ).fetchall()
        expired = 0
        for candidate in expiry_candidates:
            (
                reservation_id,
                raw_intent_id,
                raw_bot_name,
                raw_symbol,
                raw_notional,
                raw_mode,
                raw_created_at,
                raw_expires_at,
            ) = candidate
            try:
                intent_id = _causal_entry_id_db(raw_intent_id, required=True)
                bot_name = _canonical_bot_name_db(raw_bot_name)
                created_at, _created_dt = _trade_timestamp_db(
                    raw_created_at, "reservation created_at"
                )
                expires_at, _expires_dt = _trade_timestamp_db(
                    raw_expires_at, "reservation expires_at"
                )
                notional = _optional_finite_db(raw_notional)
            except (TypeError, ValueError, OverflowError):
                continue
            if (
                raw_intent_id != intent_id
                or reservation_id != f"res:{intent_id}"
                or raw_bot_name != bot_name
                or not isinstance(raw_symbol, str)
                or raw_symbol != _base_symbol(raw_symbol)
                or not raw_symbol
                or raw_mode != "LIVE"
                or raw_created_at != created_at
                or raw_expires_at != expires_at
                or notional is None
                or notional <= 0.0
            ):
                continue
            cursor = conn.execute(
                """UPDATE portfolio_reservations
                      SET status='EXPIRED'
                    WHERE reservation_id=?
                      AND intent_id=?
                      AND status='ACTIVE'""",
                (reservation_id, intent_id),
            )
            if cursor.rowcount != 1:
                raise ValueError(
                    "expired reservation reconciliation lost generation"
                )
            expired += 1
        conn.commit()
        return terminal, expired
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_exc:
            try:
                exc.add_note(
                    "rollback portfolio-reservation reconciliation: "
                    f"{type(rollback_exc).__name__}: {rollback_exc}"
                )
            except BaseException:
                pass
        raise


def init_db(*, start_background_workers: bool = True) -> None:
    global _INIT_DB_DONE
    with _INIT_DB_LOCK:
        if _INIT_DB_DONE:
            return
    conn = get_connection()
    _ensure_advisory_locks_table(conn)
    holder_id = f"{os.getpid()}-{_time.time()}"
    deadline = _time.monotonic() + 30.0
    got_lock = False
    while _time.monotonic() < deadline:
        if _try_schema_lock(conn, holder_id):
            got_lock = True
            break
        _time.sleep(0.5)
    if not got_lock:
        raise RuntimeError(
            "Database schema lock timeout; migrations were not run. "
            "Stop other bot processes or remove a stale schema lock after "
            "verifying no migration is active."
        )
    schema_lock_released = False
    startup_error = None
    release_allowed = True
    try:
        try:
            _run_migrations(conn)
            if conn.in_transaction:
                raise RuntimeError("schema migration returned with an active transaction")
            try:
                _purge_junk_claims(conn)
            except Exception as exc:
                _log_db_background_failure("startup junk claim purge", exc)
            _reconcile_portfolio_reservations(conn)
        except BaseException as error:
            startup_error = error
            rolled_back = _rollback_transaction_preserving(conn, error, "database startup")
            try:
                release_allowed = rolled_back and conn.in_transaction is False
            except BaseException:
                release_allowed = False
            if not release_allowed:
                try:
                    error.add_note("schema lock retained until TTL: failed startup transaction was not rolled back")
                except BaseException:
                    pass
            raise
    finally:
        if release_allowed:
            try:
                schema_lock_released = _release_schema_lock(conn, holder_id)
            except BaseException as release_error:
                if startup_error is None:
                    raise
                _log_db_background_failure_preserving(
                    "release schema migration lock", release_error, primary=startup_error)
        if schema_lock_released is False:
            lock_error = RuntimeError("schema lock remains until TTL expiry")
            if startup_error is not None:
                _log_db_background_failure_preserving(
                    "release schema migration lock", lock_error, primary=startup_error)
            else:
                _log_db_background_failure("release schema migration lock", lock_error)
    if not schema_lock_released:
        raise RuntimeError(
            "Database schema migration lock release failed; "
            "startup remains incomplete until the lock can be reacquired."
        )
    with _INIT_DB_LOCK:
        _INIT_DB_DONE = True
    if start_background_workers:
        _start_maintenance_thread()
        _start_vacuum_scheduler()
    # Use log_event instead of print so the message goes through the
    # structured logger. Also: every bot subprocess calls init_db()
    # at startup  using print wrote "Database initialized" once per
    # process to raw stdout, flooding the launcher log with duplicates.
    try:
        from core.logger import log_event as _le
        _le(f"Database ready: {DB_PATH}", "INFO")
    except Exception:
        pass   # log_event may not be wired up yet in very early boot


def _migrate_cross_rebalance_schema28_db(conn) -> None:
    """Add the CROSS protection terminal phase without rewriting journal data."""
    previous_schema = """(
        operation_id TEXT PRIMARY KEY,
        scope TEXT NOT NULL CHECK(length(CAST(scope AS BLOB))<=64),
        revision INTEGER NOT NULL CHECK(revision >= 0),
        owner_nonce TEXT NOT NULL CHECK(length(CAST(owner_nonce AS BLOB))=32),
        phase TEXT NOT NULL CHECK(phase IN
            ('CLOSES','OPEN_READY','APPLYING','READY_COMMIT','COMMITTED','UNCHANGED')),
        plan_json TEXT NOT NULL CHECK(length(CAST(plan_json AS BLOB)) <= 262144),
        plan_sha256 TEXT NOT NULL CHECK(length(CAST(plan_sha256 AS BLOB))=64),
        before_risk TEXT NOT NULL CHECK(length(CAST(before_risk AS BLOB))<=2048),
        pending_risk TEXT NOT NULL CHECK(length(CAST(pending_risk AS BLOB))<=2048),
        target_risk TEXT NOT NULL CHECK(length(CAST(target_risk AS BLOB))<=2048),
        open_budget_json TEXT,
        progress_json TEXT NOT NULL DEFAULT '{}',
        CHECK(open_budget_json IS NULL OR length(CAST(open_budget_json AS BLOB)) <= 32768),
        CHECK(length(CAST(progress_json AS BLOB)) <= 32768)
    )"""
    current_schema = previous_schema.replace(
        "'COMMITTED','UNCHANGED'", "'COMMITTED','UNCHANGED','SUPERSEDED'"
    )
    conn.execute("BEGIN IMMEDIATE")
    try:
        marked = conn.execute("SELECT 1 FROM main.schema_versions WHERE version=28").fetchone()
        existing = conn.execute(
            "SELECT sql FROM main.sqlite_schema WHERE type='table' AND name='cross_rebalance_operations'"
        ).fetchone()
        if existing is None and not marked:
            conn.execute("CREATE TABLE main.cross_rebalance_operations " + current_schema)
        else:
            body = " ".join(existing[0].partition("(")[2].split()) if existing else None
            if body == " ".join(previous_schema[1:].split()) and not marked:
                # Preserve explicit schema objects. The primary-key autoindex
                # is recreated by the table definition itself.
                objects = conn.execute(
                    "SELECT sql FROM main.sqlite_schema WHERE tbl_name='cross_rebalance_operations' "
                    "AND type IN ('index','trigger') AND sql IS NOT NULL ORDER BY rowid"
                ).fetchall()
                conn.execute("CREATE TABLE main.cross_rebalance_operations_v28 " + current_schema)
                conn.execute("""
                    INSERT INTO main.cross_rebalance_operations_v28 (
                        rowid, operation_id, scope, revision, owner_nonce, phase,
                        plan_json, plan_sha256, before_risk, pending_risk, target_risk,
                        open_budget_json, progress_json
                    ) SELECT rowid, operation_id, scope, revision, owner_nonce, phase,
                        plan_json, plan_sha256, before_risk, pending_risk, target_risk,
                        open_budget_json, progress_json
                    FROM main.cross_rebalance_operations
                """)
                conn.execute("DROP TABLE main.cross_rebalance_operations")
                conn.execute("ALTER TABLE main.cross_rebalance_operations_v28 RENAME TO cross_rebalance_operations")
                for (sql,) in objects:
                    statement = re.sub(
                        r"\A(CREATE\s+(?:UNIQUE\s+)?(?:INDEX|TRIGGER)\s+(?:IF\s+NOT\s+EXISTS\s+)?)",
                        r"\g<1>main.", sql, count=1, flags=re.IGNORECASE,
                    )
                    if statement == sql:
                        raise ValueError("CROSS journal schema object differs")
                    conn.execute(statement)
            elif body != " ".join(current_schema[1:].split()):
                raise ValueError("CROSS journal schema28 table differs")
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS main.cross_rebalance_one_active_scope
            ON cross_rebalance_operations(scope)
            WHERE phase IN ('CLOSES','OPEN_READY','APPLYING','READY_COMMIT')
        """)
        if not marked:
            conn.execute("INSERT INTO main.schema_versions(version, applied_at) VALUES (28, ?)", (_utcnow_str(),))
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn, error, "CROSS journal schema28 migration")
        raise


def _initialize_bot_params_db(conn) -> None:
    # Publish the genesis marker with the first product table so migration
    # retries can still distinguish a new database from an existing one.
    conn.execute("SAVEPOINT cross_sim_database_genesis")
    try:
        fresh_database = conn.execute(
            "SELECT 1 FROM main.sqlite_master "
            "WHERE name NOT GLOB 'sqlite_*' AND name<>'advisory_locks' LIMIT 1"
        ).fetchone() is None
        conn.execute("""
            CREATE TABLE IF NOT EXISTS bot_params (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_name    TEXT    NOT NULL,
                param_name  TEXT    NOT NULL,
                param_value TEXT    NOT NULL,
                updated_at  TEXT    NOT NULL,
                reason      TEXT,
                UNIQUE(bot_name, param_name)
            )""")
        if fresh_database:
            conn.execute(
                """INSERT INTO bot_params(bot_name,param_name,param_value,updated_at,reason)
                   VALUES('CROSS','SIM_EPOCH_BOOTSTRAP_V1','1',?,'fresh database')""",
                (_utcnow_str(),),
            )
    except BaseException as error:
        try:
            conn.execute("ROLLBACK TO SAVEPOINT cross_sim_database_genesis")
            conn.execute("RELEASE SAVEPOINT cross_sim_database_genesis")
        except BaseException as cleanup_error:
            error.add_note(f"CROSS genesis cleanup failed: {type(cleanup_error).__name__}")
        raise
    else:
        conn.execute("RELEASE SAVEPOINT cross_sim_database_genesis")


def _run_migrations(conn) -> None:
    from trading.native_training_qualification import _origin

    if not conn.in_transaction:
        # Prime the source compiler before acquiring the SQLite writer lock.
        # Nested migrations still read and verify fresh source bytes in place.
        _origin('core.futrend_allocation_sql_v3', 'migrate_futrend_allocation_schema19')
        _origin('core.futrend_cash_day_v4', 'verified_day_schema_extensions_db')
        _origin('core.futrend_cash_publication_sql_v1', 'verified_legacy_publication_schema_extension_db')
        _origin(__name__, '_run_migrations')
    _initialize_bot_params_db(conn)
    c = conn.cursor()
    c.execute("""
    CREATE TABLE IF NOT EXISTS schema_versions (
        version    INTEGER PRIMARY KEY,
        applied_at TEXT    NOT NULL
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS trades (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        bot_name      TEXT    NOT NULL,
        symbol        TEXT    NOT NULL,
        buy_price     REAL    NOT NULL,
        sell_price    REAL    NOT NULL,
        buy_time      TEXT    NOT NULL,
        sell_time     TEXT    NOT NULL,
        profit_pct    REAL    NOT NULL,
        profit_usdt   REAL    NOT NULL,
        invested_usdt REAL    NOT NULL,
        reason        TEXT    NOT NULL,
        rsi_15m       REAL,
        rsi_1h        REAL,
        rsi_4h        REAL,
        change_pct    REAL,
        hour_of_day   INTEGER,
        day_of_week   INTEGER,
        is_win        INTEGER NOT NULL,
        is_partial    INTEGER DEFAULT 0,
        btc_trend     REAL,
        fear_greed    INTEGER
    )""")
    _add_column_if_missing(conn, "trades", "is_futures",        "INTEGER DEFAULT 0")
    _add_column_if_missing(conn, "trades", "position_type",     "TEXT")
    _add_column_if_missing(conn, "trades", "leverage",          "REAL")
    _add_column_if_missing(conn, "trades", "liquidation_price", "REAL")
    _add_column_if_missing(conn, "trades", "funding_paid",      "REAL DEFAULT 0.0")
    _add_column_if_missing(conn, "trades", "funding_evidence_json", "TEXT")
    _add_column_if_missing(conn, "trades", "fees_usdt",         "REAL DEFAULT 0.0")
    _add_column_if_missing(conn, "trades", "mfe_pct",           "REAL")
    _add_column_if_missing(conn, "trades", "mae_pct",           "REAL")
    _add_column_if_missing(conn, "trades", "giveback_pct",      "REAL")
    _add_column_if_missing(conn, "trades", "is_sim",            "INTEGER")
    _add_column_if_missing(conn, "trades", "mode_source",       "TEXT")
    _add_column_if_missing(conn, "trades", "entry_quality_score", "REAL")
    _add_column_if_missing(conn, "trades", "entry_quality_label", "TEXT")
    _add_column_if_missing(conn, "trades", "entry_quality_reasons", "TEXT")
    _add_column_if_missing(conn, "trades", "entry_id", "TEXT")
    _add_column_if_missing(conn, "trades", "spot_acquisition_record_json", "TEXT")
    _add_column_if_missing(conn, "trades", "cross_terminal_close_json", "TEXT")
    # exchange order id participates in the dedup key so two genuinely distinct
    # LIVE trades on the same symbol in the same wall-clock second can't
    # collapse into one row (which would drop the second trade's PnL from
    # daily_pnl  MAX_DAILY_LOSS tripping late).
    _add_column_if_missing(conn, "trades", "exchange_order_id", "TEXT")

    dedup_index_sql = """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_trades_dedup
    ON trades(bot_name, symbol, buy_time, sell_time, is_partial,
              COALESCE(is_futures, 0), COALESCE(exchange_order_id, ''),
              COALESCE(entry_id, ''))"""
    existing_dedup = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
        ("idx_trades_dedup",),
    ).fetchone()
    def normalized_index_sql(sql):
        return re.sub(r"\s+", "", str(sql).lower()).replace("ifnotexists", "")
    if existing_dedup and (
        normalized_index_sql(existing_dedup[0]) != normalized_index_sql(dedup_index_sql)
    ):
        c.execute("DROP INDEX idx_trades_dedup")
    c.execute(dedup_index_sql)
    c.execute("CREATE INDEX IF NOT EXISTS idx_trades_bot_partial ON trades(bot_name, is_partial, sell_time)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_trades_futures ON trades(is_futures, sell_time)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_trades_mode ON trades(is_sim, sell_time)")

    # Backfill mode evidence for old rows. This is deliberately conservative:
    # explicit " (SIM)" suffix is always paper; plain canonical bot names after
    # the SIM/LIVE namespace cutover are LIVE. Older plain rows stay NULL and
    # the dashboard treats them as LEGACY, not real money.
    c.execute("""
    UPDATE trades
       SET is_sim=1, mode_source='suffix_backfill'
     WHERE is_sim IS NULL
       AND bot_name LIKE ?
    """, (f"%{_SIM_TAG}",))
    placeholders = ",".join("?" for _ in _CANONICAL_BOTS)
    c.execute(f"""
    UPDATE trades
       SET is_sim=0, mode_source='post_namespace_plain_backfill'
     WHERE is_sim IS NULL
       AND bot_name IN ({placeholders})
       AND sell_time >= ?
    """, (*_CANONICAL_BOTS, _METRICS_MODE_CUTOVER))

    c.execute("""
    CREATE TABLE IF NOT EXISTS coin_blacklist (
        id                INTEGER PRIMARY KEY AUTOINCREMENT,
        symbol            TEXT    NOT NULL,
        bot_name          TEXT    NOT NULL,
        loss_count        INTEGER DEFAULT 1,
        total_loss_usdt   REAL    DEFAULT 0.0,
        blacklisted_at    TEXT    NOT NULL,
        blacklisted_until TEXT    NOT NULL,
        reason            TEXT,
        UNIQUE(symbol, bot_name)
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS coin_blacklist_events (
        symbol       TEXT NOT NULL,
        bot_name     TEXT NOT NULL,
        event_key    TEXT NOT NULL,
        loss_usdt    REAL NOT NULL,
        hours        INTEGER NOT NULL,
        reason       TEXT NOT NULL,
        incremental  INTEGER NOT NULL,
        created_at   TEXT NOT NULL,
        PRIMARY KEY(symbol, bot_name, event_key)
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS learning_log (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp       TEXT    NOT NULL,
        bot_name        TEXT    NOT NULL,
        action          TEXT    NOT NULL,
        param_name      TEXT,
        old_value       TEXT,
        new_value       TEXT,
        reason          TEXT,
        trades_analyzed INTEGER DEFAULT 0
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS daily_pnl (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        bot_name     TEXT    NOT NULL,
        trade_date   TEXT    NOT NULL,
        total_profit REAL    DEFAULT 0.0,
        trade_count  INTEGER DEFAULT 0,
        is_paused    INTEGER DEFAULT 0,
        UNIQUE(bot_name, trade_date)
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS market_regime (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp   TEXT    NOT NULL,
        regime      TEXT    NOT NULL,
        btc_24h     REAL,
        btc_7d      REAL,
        fear_greed  INTEGER
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_market_regime_ts ON market_regime(timestamp DESC)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS futures_state (
        symbol             TEXT  NOT NULL,
        bot_name           TEXT  NOT NULL,
        entry_id           TEXT,
        position_type      TEXT  NOT NULL,
        entry_price        REAL  NOT NULL,
        current_price      REAL  NOT NULL,
        leverage           REAL  NOT NULL,
        margin_usdt        REAL  NOT NULL,
        position_size_usdt REAL  NOT NULL,
        unrealized_pnl     REAL  NOT NULL,
        unrealized_pct     REAL  NOT NULL,
        liquidation_price  REAL  NOT NULL,
        liq_distance_pct   REAL  NOT NULL,
        funding_paid       REAL  DEFAULT 0.0,
        opened_at          TEXT  NOT NULL,
        last_update        TEXT  NOT NULL,
        PRIMARY KEY (symbol, bot_name)
    )""")
    _add_column_if_missing(conn, "futures_state", "entry_id", "TEXT")
    c.execute("CREATE INDEX IF NOT EXISTS idx_futures_state_opened ON futures_state(opened_at)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS api_rate_global (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        called_at TEXT    NOT NULL,
        bot_name  TEXT    NOT NULL,
        endpoint  TEXT,
        ok        INTEGER DEFAULT 1
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_api_rate_time ON api_rate_global(called_at)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS bot_open_positions (
        bot_name        TEXT NOT NULL,
        symbol          TEXT NOT NULL,
        buy_price       REAL NOT NULL,
        buy_time        TEXT NOT NULL,
        amount          REAL NOT NULL,
        invested_usdt   REAL NOT NULL,
        position_type   TEXT DEFAULT 'SPOT',
        leverage        REAL DEFAULT 1.0,
        state           TEXT DEFAULT 'OPEN',
        rsi_15m         REAL,
        rsi_1h          REAL,
        rsi_4h          REAL,
        change_pct      REAL,
        btc_trend       REAL,
        fear_greed      INTEGER,
        extra_json      TEXT,
        opened_at       TEXT NOT NULL,
        PRIMARY KEY (bot_name, symbol)
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_bot_open_opened ON bot_open_positions(opened_at)")
    _add_column_if_missing(conn, "bot_open_positions", "state", "TEXT DEFAULT 'OPEN'")
    c.execute("""
    CREATE TABLE IF NOT EXISTS order_intents (
        intent_id          TEXT PRIMARY KEY,
        bot_name           TEXT NOT NULL,
        mode               TEXT NOT NULL DEFAULT 'UNKNOWN',
        symbol             TEXT NOT NULL,
        direction          TEXT NOT NULL,
        target_amount      REAL NOT NULL,
        target_price       REAL,
        client_order_id    TEXT NOT NULL UNIQUE,
        fallback_client_order_id TEXT,
        fallback_exchange_order_id TEXT,
        exchange_order_id  TEXT,
        status             TEXT NOT NULL,
        filled_amount      REAL NOT NULL DEFAULT 0,
        filled_notional    REAL NOT NULL DEFAULT 0,
        fee_usdt           REAL NOT NULL DEFAULT 0,
        fallback_filled_amount REAL NOT NULL DEFAULT 0,
        fallback_filled_notional REAL NOT NULL DEFAULT 0,
        fallback_notional_complete INTEGER NOT NULL DEFAULT 0,
        fallback_fee_usdt  REAL NOT NULL DEFAULT 0,
        pre_submit_deadline_epoch REAL,
        last_error         TEXT,
        created_at         TEXT NOT NULL,
        updated_at         TEXT NOT NULL
    )""")
    # Exact episode owner objects are created only by this administrative pass.
    if not conn.in_transaction:
        conn.execute('BEGIN IMMEDIATE')
    from core.futrend_episode_intent_v1 import ensure_episode_schema_v1
    ensure_episode_schema_v1(conn)
    _add_column_if_missing(
        conn, "order_intents", "mode", "TEXT NOT NULL DEFAULT 'UNKNOWN'"
    )
    _add_column_if_missing(
        conn, "order_intents", "fallback_client_order_id", "TEXT"
    )
    _add_column_if_missing(
        conn, "order_intents", "fallback_exchange_order_id", "TEXT"
    )
    _add_column_if_missing(
        conn,
        "order_intents",
        "fallback_filled_amount",
        "REAL NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "order_intents",
        "fallback_filled_notional",
        "REAL NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "order_intents",
        "fallback_notional_complete",
        "INTEGER NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "order_intents",
        "fallback_fee_usdt",
        "REAL NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(conn, "order_intents", "pre_submit_deadline_epoch", "REAL")
    c.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_order_intents_fallback_client_id "
        "ON order_intents(fallback_client_order_id) "
        "WHERE fallback_client_order_id IS NOT NULL"
    )
    # Replace the legacy status/updated_at index once.  Startup recovery reads
    # only nonterminal rows for one bot and must preserve causal creation
    # order, so the old shape still required a full temporary sort.  Verify
    # the named replacement's real definition as IF NOT EXISTS alone accepts
    # a drifted/manual index forever.
    c.execute("DROP INDEX IF EXISTS idx_order_intents_recovery")
    recovery_queue_index_sql = (
        "CREATE INDEX idx_order_intents_recovery_queue "
        "ON order_intents(bot_name, created_at, intent_id) "
        "WHERE status != 'FINALIZED'"
    )
    existing_recovery_index = c.execute(
        "SELECT sql FROM sqlite_master WHERE type='index' AND name=?",
        ("idx_order_intents_recovery_queue",),
    ).fetchone()
    if existing_recovery_index is not None:
        existing_sql = re.sub(
            r"\s+", " ", str(existing_recovery_index[0] or "").strip()
        ).casefold()
        expected_sql = re.sub(
            r"\s+", " ", recovery_queue_index_sql
        ).casefold()
        if existing_sql != expected_sql:
            c.execute("DROP INDEX idx_order_intents_recovery_queue")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_order_intents_recovery_queue "
        "ON order_intents(bot_name, created_at, intent_id) "
        "WHERE status != 'FINALIZED'"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS order_intent_recovery_state (
        intent_id          TEXT PRIMARY KEY,
        bot_name           TEXT NOT NULL,
        attempt_count      INTEGER NOT NULL DEFAULT 0,
        last_attempt_at    TEXT,
        next_attempt_at    TEXT,
        evidence_state     TEXT NOT NULL DEFAULT 'unattempted',
        source_status_json TEXT NOT NULL DEFAULT '{}',
        budget_denied      INTEGER NOT NULL DEFAULT 0,
        updated_at         TEXT NOT NULL,
        FOREIGN KEY(intent_id) REFERENCES order_intents(intent_id)
    )""")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_order_intent_recovery_due "
        "ON order_intent_recovery_state(bot_name, next_attempt_at, intent_id)"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS order_intent_zero_fill_quorum (
        intent_id          TEXT PRIMARY KEY,
        bot_name           TEXT NOT NULL,
        observation_count  INTEGER NOT NULL DEFAULT 0,
        last_attempt_count INTEGER NOT NULL,
        first_observed_at  TEXT NOT NULL,
        last_observed_at   TEXT NOT NULL,
        source_status_json TEXT NOT NULL,
        qualified_at       TEXT,
        resolved_at        TEXT,
        updated_at         TEXT NOT NULL,
        FOREIGN KEY(intent_id) REFERENCES order_intents(intent_id)
    )""")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_order_zero_fill_qualified "
        "ON order_intent_zero_fill_quorum(bot_name, qualified_at, intent_id)"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS execution_tca (
        id                 INTEGER PRIMARY KEY AUTOINCREMENT,
        intent_id          TEXT NOT NULL,
        measured_at        TEXT NOT NULL,
        stage              TEXT NOT NULL,
        payload_json       TEXT NOT NULL,
        FOREIGN KEY(intent_id) REFERENCES order_intents(intent_id)
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_execution_tca_intent "
              "ON execution_tca(intent_id, measured_at)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_execution_tca_measured "
              "ON execution_tca(measured_at, id)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS execution_markouts (
        intent_id          TEXT NOT NULL,
        horizon_seconds    INTEGER NOT NULL,
        symbol             TEXT NOT NULL,
        side               TEXT NOT NULL,
        reference_price    REAL NOT NULL,
        due_at             TEXT NOT NULL,
        status             TEXT NOT NULL DEFAULT 'PENDING',
        attempts           INTEGER NOT NULL DEFAULT 0,
        last_error         TEXT,
        next_attempt_at    TEXT,
        failed_at          TEXT,
        measured_at        TEXT,
        mark_price         REAL,
        markout_bps        REAL,
        PRIMARY KEY(intent_id, horizon_seconds),
        FOREIGN KEY(intent_id) REFERENCES order_intents(intent_id)
    )""")
    _add_column_if_missing(
        conn, "execution_markouts", "next_attempt_at", "TEXT"
    )
    _add_column_if_missing(conn, "execution_markouts", "failed_at", "TEXT")
    c.execute("CREATE INDEX IF NOT EXISTS idx_execution_markouts_due "
              "ON execution_markouts(status, due_at)")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_execution_markouts_retry "
        "ON execution_markouts(status, next_attempt_at, due_at)"
    )
    c.execute("CREATE INDEX IF NOT EXISTS idx_execution_markouts_measured "
              "ON execution_markouts(status, measured_at, due_at)")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_execution_markouts_invalid_time_v2 "
        "ON execution_markouts(status) WHERE status='PENDING' AND "
        f"{_MARKOUT_TIME_INVALID_SQL}"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS sim_execution_tca (
        id                 INTEGER PRIMARY KEY AUTOINCREMENT,
        entry_id           TEXT NOT NULL,
        measured_at        TEXT NOT NULL,
        stage              TEXT NOT NULL,
        payload_json       TEXT NOT NULL
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_sim_execution_tca_entry "
              "ON sim_execution_tca(entry_id, measured_at)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_sim_execution_tca_entry_stage "
              "ON sim_execution_tca(entry_id, stage, measured_at)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_sim_execution_tca_measured "
              "ON sim_execution_tca(measured_at, id)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS sim_execution_markouts (
        entry_id           TEXT NOT NULL,
        horizon_seconds    INTEGER NOT NULL,
        symbol             TEXT NOT NULL,
        side               TEXT NOT NULL,
        reference_price    REAL NOT NULL,
        due_at             TEXT NOT NULL,
        status             TEXT NOT NULL DEFAULT 'PENDING',
        attempts           INTEGER NOT NULL DEFAULT 0,
        last_error         TEXT,
        next_attempt_at    TEXT,
        failed_at          TEXT,
        measured_at        TEXT,
        mark_price         REAL,
        markout_bps        REAL,
        PRIMARY KEY(entry_id, horizon_seconds)
    )""")
    _add_column_if_missing(
        conn, "sim_execution_markouts", "next_attempt_at", "TEXT"
    )
    _add_column_if_missing(
        conn, "sim_execution_markouts", "failed_at", "TEXT"
    )
    c.execute("CREATE INDEX IF NOT EXISTS idx_sim_execution_markouts_due "
              "ON sim_execution_markouts(status, due_at)")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_sim_execution_markouts_retry "
        "ON sim_execution_markouts(status, next_attempt_at, due_at)"
    )
    c.execute("CREATE INDEX IF NOT EXISTS idx_sim_execution_markouts_measured "
              "ON sim_execution_markouts(status, measured_at, due_at)")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_sim_execution_markouts_invalid_time_v2 "
        "ON sim_execution_markouts(status) WHERE status='PENDING' AND "
        f"{_MARKOUT_TIME_INVALID_SQL}"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS portfolio_snapshot_header (
        snapshot_id        TEXT PRIMARY KEY,
        measured_at        TEXT NOT NULL,
        equity_usdt        REAL,
        free_usdt          REAL,
        known              INTEGER NOT NULL,
        reason             TEXT
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS portfolio_snapshot_positions (
        snapshot_id        TEXT NOT NULL,
        symbol             TEXT NOT NULL,
        side               TEXT NOT NULL,
        notional_usdt      REAL NOT NULL,
        cluster_name       TEXT,
        beta               REAL NOT NULL DEFAULT 1,
        PRIMARY KEY(snapshot_id, symbol, side),
        FOREIGN KEY(snapshot_id) REFERENCES portfolio_snapshot_header(snapshot_id)
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS portfolio_reservations (
        reservation_id     TEXT PRIMARY KEY,
        intent_id          TEXT NOT NULL UNIQUE,
        bot_name           TEXT NOT NULL,
        symbol             TEXT NOT NULL,
        notional_usdt      REAL NOT NULL,
        mode               TEXT NOT NULL,
        status             TEXT NOT NULL,
        created_at         TEXT NOT NULL,
        expires_at         TEXT NOT NULL
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS portfolio_decisions (
        id                 INTEGER PRIMARY KEY AUTOINCREMENT,
        intent_id          TEXT NOT NULL,
        snapshot_id        TEXT,
        decided_at         TEXT NOT NULL,
        mode               TEXT NOT NULL,
        allowed            INTEGER NOT NULL,
        shadow_allowed     INTEGER NOT NULL,
        reasons_json       TEXT NOT NULL,
        requested_usdt     REAL NOT NULL,
        approved_usdt      REAL NOT NULL
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS experiment_registry (
        trial_id           TEXT PRIMARY KEY,
        experiment_name    TEXT NOT NULL,
        params_json        TEXT NOT NULL,
        status             TEXT NOT NULL,
        created_at         TEXT NOT NULL
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_experiment_registry_name "
              "ON experiment_registry(experiment_name, created_at)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS expectancy_candidates (
        entry_id           TEXT PRIMARY KEY,
        bot_name           TEXT NOT NULL,
        symbol             TEXT NOT NULL,
        mode               TEXT NOT NULL,
        candidate_time     TEXT NOT NULL,
        schema_version     INTEGER NOT NULL,
        features_json      TEXT NOT NULL,
        created_at         TEXT NOT NULL
    )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_expectancy_candidates_scope "
              "ON expectancy_candidates(bot_name, mode, candidate_time)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_expectancy_candidates_time "
              "ON expectancy_candidates(candidate_time, entry_id)")
    c.execute("""
    CREATE TABLE IF NOT EXISTS expectancy_candidate_context (
        entry_id           TEXT PRIMARY KEY,
        direction          TEXT NOT NULL CHECK(direction IN ('LONG','SHORT')),
        created_at         TEXT NOT NULL,
        FOREIGN KEY(entry_id) REFERENCES expectancy_candidates(entry_id)
            ON DELETE CASCADE
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS expectancy_candidate_regime_context (
        entry_id           TEXT PRIMARY KEY,
        evidence_state     TEXT NOT NULL CHECK(evidence_state IN (
            'CAPTURED','MISSING','STALE','INVALID'
        )),
        reason             TEXT NOT NULL,
        regime             TEXT CHECK(regime IN ('BULL','BEAR','NEUTRAL')),
        observed_at        TEXT,
        btc_24h            REAL,
        btc_7d             REAL,
        fear_greed         INTEGER CHECK(fear_greed BETWEEN 0 AND 100),
        source             TEXT NOT NULL CHECK(source='market_regime_snapshot'),
        created_at         TEXT NOT NULL,
        CHECK (
            (evidence_state='CAPTURED' AND reason='' AND regime IS NOT NULL
             AND observed_at IS NOT NULL AND btc_24h IS NOT NULL
             AND btc_7d IS NOT NULL AND fear_greed IS NOT NULL)
            OR
            (evidence_state<>'CAPTURED' AND reason<>'' AND regime IS NULL
             AND observed_at IS NULL AND btc_24h IS NULL
             AND btc_7d IS NULL AND fear_greed IS NULL)
        ),
        FOREIGN KEY(entry_id) REFERENCES expectancy_candidates(entry_id)
            ON DELETE CASCADE
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS expectancy_candidate_decisions (
        entry_id           TEXT PRIMARY KEY,
        score              REAL NOT NULL,
        minimum_score      REAL NOT NULL,
        label              TEXT NOT NULL,
        reasons_json       TEXT NOT NULL,
        would_block        INTEGER NOT NULL CHECK(would_block IN (0,1)),
        created_at         TEXT NOT NULL,
        FOREIGN KEY(entry_id) REFERENCES expectancy_candidates(entry_id)
            ON DELETE CASCADE
    )""")
    c.execute("""
    CREATE TABLE IF NOT EXISTS entry_lifecycle_events (
        entry_id           TEXT NOT NULL,
        stage              TEXT NOT NULL CHECK(stage IN (
            'candidate','order_attempt','order_unknown','opened','blocked',
            'aborted','order_failed','state_failed'
        )),
        bot_name           TEXT NOT NULL,
        mode               TEXT NOT NULL,
        symbol             TEXT NOT NULL,
        reason             TEXT NOT NULL,
        observed_at        TEXT NOT NULL,
        PRIMARY KEY(entry_id, stage),
        FOREIGN KEY(entry_id) REFERENCES expectancy_candidates(entry_id)
            ON DELETE CASCADE
    )""")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_entry_lifecycle_scope "
        "ON entry_lifecycle_events(bot_name, mode, observed_at, entry_id)"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS candidate_microstructure (
        entry_id           TEXT NOT NULL,
        stage              TEXT NOT NULL,
        bot_name           TEXT NOT NULL,
        mode               TEXT NOT NULL,
        symbol             TEXT NOT NULL,
        measured_at        TEXT NOT NULL,
        source             TEXT NOT NULL,
        sequence_status    TEXT NOT NULL,
        payload_json       TEXT NOT NULL,
        PRIMARY KEY(entry_id, stage)
    )""")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_candidate_microstructure_scope "
        "ON candidate_microstructure(bot_name, mode, measured_at)"
    )
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_candidate_microstructure_measured "
        "ON candidate_microstructure(measured_at, entry_id, stage)"
    )
    _ensure_sim_execution_availability_schema(conn)
    _ensure_sim_trade_fragment_availability_schema(conn)
    _ensure_candidate_feature_availability_schema(conn)
    from trading.funding_forward_corpus import initialize_forward_corpus_schema
    initialize_forward_corpus_schema(conn)
    c.execute("""
    CREATE TABLE IF NOT EXISTS venue_capture_priority (
        symbol             TEXT PRIMARY KEY,
        bot_name           TEXT NOT NULL,
        mode               TEXT NOT NULL,
        reason             TEXT NOT NULL,
        requested_at       TEXT NOT NULL,
        expires_at         TEXT NOT NULL
    )""")
    c.execute(
        "CREATE INDEX IF NOT EXISTS idx_venue_capture_priority_expiry "
        "ON venue_capture_priority(expires_at, requested_at)"
    )
    c.execute("""
    CREATE TABLE IF NOT EXISTS carry_campaigns (
        campaign_id        TEXT PRIMARY KEY,
        state              TEXT NOT NULL,
        payload_json       TEXT NOT NULL,
        updated_at         TEXT NOT NULL
    )""")

    # Schema19 verifies and invokes the original Schema18 predecessor,
    # which in turn verifies and invokes the AB5 migration.
    from core import futrend_allocation_sql_v3
    upgrade19, upgrade19_proof = _origin('core.futrend_allocation_sql_v3', 'migrate_futrend_allocation_schema19')
    if (upgrade19 is not futrend_allocation_sql_v3.migrate_futrend_allocation_schema19
            or not upgrade19_proof.matches(upgrade19)):
        raise ValueError('actual original schema19 administrative owner differs')
    upgrade19(conn)
    if (upgrade19 is not futrend_allocation_sql_v3.migrate_futrend_allocation_schema19
            or not upgrade19_proof.matches(upgrade19)):
        raise ValueError('actual original schema19 administrative owner changed')
    from core.futrend_allocation_dag_sql_v1 import migrate_futrend_allocation_dag_schema20
    migrate_futrend_allocation_dag_schema20(conn)
    _CURRENT_SCHEMA_VERSION = 17
    try:
        existing = conn.execute(
            "SELECT version FROM schema_versions WHERE version=?",
            (_CURRENT_SCHEMA_VERSION,)).fetchone()
        if existing is None:
            conn.execute(
                "INSERT INTO schema_versions (version, applied_at) "
                "VALUES (?, ?)",
                (_CURRENT_SCHEMA_VERSION, _utcnow_str()))
    except sqlite3.IntegrityError:
        # Two processes raced past the schema lock  harmless, one
        # already wrote the row.
        pass
    except Exception:
        # Don't let migration-tracking failure block the migration itself
        pass

    conn.commit()
    # Version21 changes existing CHECK constraints and adds explicit native
    # index versions. Complete the original valid version20 boundary first;
    # the supported create/copy/drop/rename upgrade has its own atomic TX.
    # PRAGMA foreign_keys cannot change inside a transaction.
    native21=tuple(tuple(row) for row in conn.execute('SELECT version FROM schema_versions WHERE version=21 LIMIT 2'))
    if native21 not in ((),((21,),)):
        raise ValueError('ambiguous native schema21 marker')
    if not native21:
        from core.futrend_allocation_schema21 import migrate_futrend_allocation_schema21
        upgrade21,upgrade21_proof=_origin('core.futrend_allocation_schema21','migrate_futrend_allocation_schema21')
        if upgrade21 is not migrate_futrend_allocation_schema21 or not upgrade21_proof.matches(upgrade21):
            raise ValueError('actual original schema21 administrative owner differs')
        prior_fk=conn.execute('PRAGMA foreign_keys').fetchone()[0]
        if prior_fk not in (0,1) or conn.in_transaction:
            raise ValueError('actual clean administrative schema21 boundary required')
        primary21=None;started21=False
        try:
            conn.execute('PRAGMA foreign_keys=OFF')
            if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=0:
                raise ValueError('administrative schema21 FK disable failed')
            conn.execute('BEGIN IMMEDIATE');started21=True
            migrate_futrend_allocation_schema21(conn)
            if not upgrade21_proof.matches(upgrade21):raise ValueError('actual original schema21 administrative owner changed')
            if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
                raise ValueError('administrative schema21 FK check failed')
            conn.commit();started21=False
        except BaseException as error:
            primary21=error
            if started21:_rollback_transaction_preserving(conn,error,'administrative native schema21 upgrade')
            raise
        finally:
            try:
                if conn.in_transaction:raise ValueError('administrative schema21 transaction did not close')
                conn.execute('PRAGMA foreign_keys='+str(prior_fk))
                if conn.execute('PRAGMA foreign_keys').fetchone()[0]!=prior_fk:
                    raise ValueError('administrative schema21 original FK setting not restored')
            except BaseException as restore_error:
                # A failed rollback/PRAGMA restore must not leave a reusable
                # startup connection with foreign-key enforcement disabled.
                try:conn.close()
                except BaseException as close_error:
                    try:restore_error.add_note('schema21 failed connection close: '+type(close_error).__name__)
                    except BaseException:pass
                if primary21 is not None:
                    try:primary21.add_note('schema21 original FK setting restore failed: '+type(restore_error).__name__)
                    except BaseException:pass
                else:raise


    # This independent additive version never modifies the native v21 tables.
    from core.futrend_trade_receipt_sql_v1 import migrate_schema22, _require_schema
    upgrade22, upgrade22_proof = _origin('core.futrend_trade_receipt_sql_v1', 'migrate_schema22')
    if upgrade22 is not migrate_schema22 or not upgrade22_proof.matches(upgrade22):
        raise ValueError('actual trade receipt schema22 owner differs')
    marker22 = conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=22').fetchone()[0]
    if marker22 not in (0, 1):
        raise ValueError('ambiguous trade receipt schema22 marker')
    if marker22 == 0:
        try:
            conn.execute('BEGIN IMMEDIATE')
            actual_marker22 = conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=22').fetchone()[0]
            if actual_marker22 == 0:
                migrate_schema22(conn)
            elif actual_marker22 != 1:
                raise ValueError('ambiguous locked trade receipt schema22 marker')
            if not upgrade22_proof.matches(upgrade22):
                raise ValueError('trade receipt schema22 owner changed')
            _require_schema(conn)
            if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
                raise ValueError('schema22 foreign key check failed')
            conn.commit()
        except BaseException as error:
            _rollback_transaction_preserving(conn, error, 'trade receipt schema22 upgrade')
            raise
    else:
        _require_schema(conn)


    # Publication23 composes exact independent Receipt/DAY owners. It never
    # creates or repairs these objects from a runtime reader/claim writer.
    from core.futrend_cash_publication_sql_v1 import migrate_schema23,verify_schema23
    upgrade23,upgrade23_proof=_origin('core.futrend_cash_publication_sql_v1','migrate_schema23')
    if upgrade23 is not migrate_schema23 or not upgrade23_proof.matches(upgrade23):
        raise ValueError('actual publication schema23 owner differs')
    marker23=conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=23').fetchone()[0]
    if marker23 not in (0,1):raise ValueError('ambiguous publication schema23 marker')
    try:
        conn.execute('BEGIN IMMEDIATE' if marker23==0 else 'BEGIN')
        current23=conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=23').fetchone()[0]
        if current23==0:migrate_schema23(conn)
        elif current23!=1:raise ValueError('ambiguous locked publication schema23 marker')
        if verify_schema23(conn) is not True or not upgrade23_proof.matches(upgrade23):
            raise ValueError('actual publication schema23 changed during migration')
        if conn.execute('PRAGMA foreign_key_check').fetchone() is not None:
            raise ValueError('publication schema23 foreign key check failed')
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn,error,'actual publication schema23 administrative migration')
        raise

    # Schema24 changes only immutable prefix-index structural guards. Historical
    # unsealed rows are checked completely only in this original admin entry.
    from core.futrend_prefix_index_schema24 import migrate_prefix_index_schema24_db,verify_prefix_index_schema24_db
    upgrade24,upgrade24_proof=_origin('core.futrend_prefix_index_schema24','migrate_prefix_index_schema24_db')
    if upgrade24 is not migrate_prefix_index_schema24_db or not upgrade24_proof.matches(upgrade24):
        raise ValueError('actual prefix-index schema24 owner differs')
    marker24=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=24 LIMIT 2'))
    if marker24 not in ((),((24,),)):raise ValueError('ambiguous prefix-index schema24 marker')
    try:
        conn.execute('BEGIN IMMEDIATE' if not marker24 else 'BEGIN')
        if migrate_prefix_index_schema24_db(conn) is not True or verify_prefix_index_schema24_db(conn) is not True:
            raise ValueError('actual prefix-index schema24 postimage differs')
        if not upgrade24_proof.matches(upgrade24):raise ValueError('actual prefix-index schema24 source changed')
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn,error,'actual prefix-index schema24 administrative migration')
        raise


    # Schema25 is the independent claimless closed-allocation owner. Only this
    # original administrative entry may create it; runtime readers only verify.
    from core.futrend_native_closed_schema25 import migrate_native_closed_schema25_db
    upgrade25,upgrade25_proof=_origin('core.futrend_native_closed_schema25','migrate_native_closed_schema25_db')
    if upgrade25 is not migrate_native_closed_schema25_db or not upgrade25_proof.matches(upgrade25):
        raise ValueError('actual closed allocation Schema25 administrative owner differs')
    marker25=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=25 LIMIT 2'))
    if marker25 not in ((),((25,),)):raise ValueError('ambiguous closed allocation Schema25 marker')
    try:
        conn.execute('BEGIN IMMEDIATE' if not marker25 else 'BEGIN')
        if migrate_native_closed_schema25_db(conn) is not True or not upgrade25_proof.matches(upgrade25):
            raise ValueError('actual closed allocation Schema25 administrative postimage differs')
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn,error,'actual closed allocation Schema25 administrative migration')
        raise


    # WholeDAY/Inventory is separately administered only after real Closed25.
    from core.futrend_day_schema26 import migrate_futrend_day_schema26_db
    upgrade26,upgrade26_proof=_origin('core.futrend_day_schema26','migrate_futrend_day_schema26_db')
    if upgrade26 is not migrate_futrend_day_schema26_db or not upgrade26_proof.matches(upgrade26):
        raise ValueError('actual inventory/DAY Schema26 administrative owner differs')
    marker26=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=26 LIMIT 2'))
    if marker26 not in ((),((26,),)):raise ValueError('ambiguous actual DAY Schema26 marker')
    try:
        conn.execute('BEGIN IMMEDIATE' if not marker26 else 'BEGIN')
        if migrate_futrend_day_schema26_db(conn) is not True or not upgrade26_proof.matches(upgrade26):
            raise ValueError('actual inventory/DAY Schema26 administrative postimage differs')
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn,error,'actual inventory/DAY Schema26 administrative migration')
        raise

    # Explicit original administration; never performed by the cash worker.
    from core.futrend_day_schema26 import migrate_futrend_day_schema27_db
    upgrade27,upgrade27_proof=_origin('core.futrend_day_schema26','migrate_futrend_day_schema27_db')
    if upgrade27 is not migrate_futrend_day_schema27_db or not upgrade27_proof.matches(upgrade27):
        raise ValueError('actual DAY/Entry Schema27 administrative owner differs')
    marker27=tuple(tuple(row) for row in conn.execute('SELECT version FROM main.schema_versions WHERE version=27 LIMIT 2'))
    if marker27 not in ((),((27,),)):raise ValueError('ambiguous actual DAY Schema27 marker')
    try:
        conn.execute('BEGIN IMMEDIATE' if not marker27 else 'BEGIN')
        if migrate_futrend_day_schema27_db(conn) is not True or not upgrade27_proof.matches(upgrade27):
            raise ValueError('actual DAY/Entry Schema27 administrative postimage differs')
        conn.commit()
    except BaseException as error:
        _rollback_transaction_preserving(conn,error,'actual DAY/Entry Schema27 administrative migration')
        raise
    _migrate_cross_rebalance_schema28_db(conn)


#
# Maintenance daemon
#

_MAINT_THREAD_STARTED = False
_MAINT_THREAD: threading.Thread | None = None
_MAINT_GENERATION = None
_MAINT_LOCK = threading.Lock()
_MAINT_STOP_EVENT = threading.Event()
_MAINT_INTERVAL_SEC = 300.0
_MAINT_LEASE_TTL_SEC = 600.0
_MAINT_FOLLOWER_RETRY_SEC = 15.0

LEARNING_LOG_RETENTION_DAYS = 180  # auto-tuner audit log retention


def _maintenance_loop() -> None:
    holder_id = f"maintenance-{os.getpid()}-{_time.time():.6f}"
    lease_held = False
    wait_seconds = _MAINT_INTERVAL_SEC
    try:
        while not _MAINT_STOP_EVENT.wait(wait_seconds):
            conn = None
            try:
                conn = open_sqlite_rw(DB_PATH, timeout=10.0)
                acquired = _try_or_renew_advisory_lease(
                    conn,
                    _MAINTENANCE_LOCK_NAME,
                    holder_id,
                    ttl_sec=_MAINT_LEASE_TTL_SEC,
                )
                lease_held = lease_held or acquired
                if acquired:
                    _maintenance_cycle()
                    wait_seconds = _MAINT_INTERVAL_SEC
                else:
                    wait_seconds = _MAINT_FOLLOWER_RETRY_SEC
            except Exception as exc:
                _log_db_background_failure("DB maintenance coordinator", exc)
                wait_seconds = _MAINT_FOLLOWER_RETRY_SEC
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception as exc:
                        _log_db_background_failure(
                            "close DB maintenance lease connection", exc
                        )
    finally:
        if lease_held:
            conn = None
            try:
                conn = open_sqlite_rw(DB_PATH, timeout=2.0)
                if not _release_advisory_lock(
                    conn,
                    _MAINTENANCE_LOCK_NAME,
                    holder_id,
                ):
                    _log_db_background_failure(
                        "release DB maintenance coordinator lease",
                        RuntimeError("maintenance lease remains until TTL expiry"),
                    )
            except Exception as exc:
                _log_db_background_failure(
                    "release DB maintenance coordinator lease", exc
                )
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception as exc:
                        _log_db_background_failure(
                            "close DB maintenance lease release connection", exc
                        )
        close_thread_local_conn()


def _maintenance_cycle() -> None:
    conn = None
    primary_error = None
    try:
        try:
            conn = open_sqlite_rw(DB_PATH, timeout=10.0)
        except Exception as exc:
            _log_db_background_failure_preserving(
                "open DB maintenance connection",
                exc,
                primary=exc,
            )
        if conn is not None:
            connection_usable = True
            for context, operation in (
                ("purge stale claims", _purge_junk_claims),
                (
                    "reconcile portfolio reservations",
                    _reconcile_portfolio_reservations,
                ),
            ):
                if not connection_usable:
                    break
                try:
                    operation(conn)
                except Exception as exc:
                    rollback_required = True
                    try:
                        rollback_required = bool(conn.in_transaction)
                    except BaseException as state_error:
                        try:
                            exc.add_note(
                                f"inspect DB maintenance transaction {context}: "
                                f"{type(state_error).__name__}: {state_error}"
                            )
                        except BaseException:
                            pass
                    if rollback_required:
                        try:
                            conn.rollback()
                        except BaseException as rollback_exc:
                            try:
                                exc.add_note(
                                    f"rollback DB maintenance {context}: "
                                    f"{type(rollback_exc).__name__}: {rollback_exc}"
                                )
                            except BaseException:
                                pass
                            _log_db_background_failure_preserving(
                                f"rollback DB maintenance {context}",
                                rollback_exc,
                                primary=exc,
                            )
                            connection_usable = False
                    _log_db_background_failure_preserving(
                        f"DB maintenance {context}",
                        exc,
                        primary=exc,
                    )
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        if conn is not None:
            try:
                conn.close()
            except BaseException as close_error:
                if primary_error is not None:
                    try:
                        primary_error.add_note(
                            "close DB maintenance connection: "
                            f"{type(close_error).__name__}: {close_error}"
                        )
                    except BaseException:
                        pass
                    _log_db_background_failure_preserving(
                        "close DB maintenance connection",
                        close_error,
                        primary=primary_error,
                    )
                elif isinstance(close_error, Exception):
                    _log_db_background_failure_preserving(
                        "close DB maintenance connection",
                        close_error,
                        primary=close_error,
                    )
                else:
                    raise
    for context, operation in (
        ("GC API rate ledger", _gc_api_rate_global),
        ("GC expired blacklist", _gc_expired_blacklist),
        ("GC learning log", _gc_learning_log),
        ("GC market regime row cap", _gc_market_regime_top_n),
        ("GC market regime retention", cleanup_old_market_regime),
    ):
        try:
            operation()
        except Exception as exc:
            _log_db_background_failure(f"DB maintenance {context}", exc)


def _start_maintenance_thread() -> bool:
    global _MAINT_GENERATION, _MAINT_THREAD, _MAINT_THREAD_STARTED
    with _MAINT_LOCK:
        # Runtime finalization is terminal for process-owned DB workers.  Do
        # not clear a stop edge racing with shutdown and resurrect maintenance
        # after the finalizer has snapshotted the old thread.
        if _MAINT_STOP_EVENT.is_set():
            return False
        if _db_thread_generation_unresolved(_MAINT_GENERATION):
            return True
        if _MAINT_GENERATION is not None:
            _MAINT_GENERATION = None
            _MAINT_THREAD = None
            _MAINT_THREAD_STARTED = False
        def publish(candidate) -> None:
            global _MAINT_THREAD
            _MAINT_THREAD = candidate

        def clear(candidate) -> None:
            global _MAINT_THREAD, _MAINT_THREAD_STARTED
            if _MAINT_THREAD is candidate:
                _MAINT_THREAD = None
                _MAINT_THREAD_STARTED = False

        def publish_generation(generation) -> None:
            global _MAINT_GENERATION
            _MAINT_GENERATION = generation

        def clear_generation(generation) -> None:
            global _MAINT_GENERATION
            if _MAINT_GENERATION is generation:
                _MAINT_GENERATION = None

        thread = _start_optional_db_thread(
            target=_maintenance_loop,
            name="db-maintenance",
            failure_context="start DB maintenance worker",
            publish_candidate=publish,
            clear_candidate=clear,
            publish_generation=publish_generation,
            clear_generation=clear_generation,
        )
        if thread is None:
            _MAINT_THREAD = None
            _MAINT_THREAD_STARTED = False
            return False
        _MAINT_THREAD = thread
        _MAINT_THREAD_STARTED = True
        return True


def _gc_api_rate_global() -> None:
    now = _utcnow()
    cutoff = (now - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S")
    latest_plausible = (now + timedelta(minutes=5)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    conn = open_sqlite_rw(DB_PATH, timeout=10.0)
    primary_error: BaseException | None = None
    try:
        conn.execute(
            "DELETE FROM api_rate_global "
            "WHERE called_at < ? OR called_at > ?",
            (cutoff, latest_plausible),
        )
        conn.commit()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_errors: list[tuple[str, BaseException]] = []
        if primary_error is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                cleanup_errors.append(("rollback API-rate GC", rollback_error))
        try:
            conn.close()
        except BaseException as close_error:
            cleanup_errors.append(("close API-rate GC connection", close_error))
        if primary_error is not None:
            for context, cleanup_error in cleanup_errors:
                try:
                    primary_error.add_note(
                        f"{context}: {type(cleanup_error).__name__}: "
                        f"{cleanup_error}"
                    )
                except BaseException:
                    pass
        elif cleanup_errors:
            _context, cleanup_primary = cleanup_errors[0]
            for context, secondary in cleanup_errors[1:]:
                try:
                    cleanup_primary.add_note(
                        f"{context}: {type(secondary).__name__}: {secondary}"
                    )
                except BaseException:
                    pass
            raise cleanup_primary


def _gc_expired_blacklist() -> None:
    """Maintenance-loop cleanup uses a 24h grace period after expiry to retain
    analytics data slightly past the active blacklist window (for "what was
    blacklisted recently" queries). The public cleanup_expired_blacklist()
    below removes entries immediately on expiry (the launcher's "Cleanup DB
    Now" button)  both are correct, they differ deliberately.
    """
    cutoff = (_utcnow() - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    _run_maintenance_delete(
        """DELETE FROM coin_blacklist
             WHERE blacklisted_until < ?
               AND length(blacklisted_until) = 19
               AND strftime(
                       '%Y-%m-%d %H:%M:%S', blacklisted_until
                   ) = blacklisted_until""",
        (cutoff,),
        context="expired-blacklist GC",
    )


def _gc_learning_log() -> None:
    cutoff = (_utcnow() - timedelta(days=LEARNING_LOG_RETENTION_DAYS)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    _run_maintenance_delete(
        "DELETE FROM learning_log WHERE timestamp < ?",
        (cutoff,),
        context="learning-log GC",
    )


def _run_maintenance_delete(
    statement: str,
    params: tuple[object, ...],
    *,
    context: str,
) -> None:
    conn = open_sqlite_rw(DB_PATH, timeout=10.0)
    primary_error: BaseException | None = None
    try:
        conn.execute(statement, params)
        conn.commit()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_errors: list[tuple[str, BaseException]] = []
        if primary_error is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                cleanup_errors.append((f"rollback {context}", rollback_error))
        try:
            conn.close()
        except BaseException as close_error:
            cleanup_errors.append((f"close {context} connection", close_error))
        if primary_error is not None:
            for cleanup_context, cleanup_error in cleanup_errors:
                try:
                    primary_error.add_note(
                        f"{cleanup_context}: {type(cleanup_error).__name__}: "
                        f"{cleanup_error}"
                    )
                except BaseException:
                    pass
        elif cleanup_errors:
            _cleanup_context, cleanup_primary = cleanup_errors[0]
            for cleanup_context, secondary in cleanup_errors[1:]:
                try:
                    cleanup_primary.add_note(
                        f"{cleanup_context}: {type(secondary).__name__}: "
                        f"{secondary}"
                    )
                except BaseException:
                    pass
            raise cleanup_primary


def _gc_market_regime_top_n() -> None:
    """Effizientes DELETE via id-threshold statt NOT IN."""
    conn = open_sqlite_rw(DB_PATH, timeout=10.0)
    primary_error: BaseException | None = None
    try:
        row = conn.execute(
            "SELECT id FROM market_regime ORDER BY id DESC LIMIT 1 OFFSET ?",
            (MARKET_REGIME_RETENTION_ROWS - 1,),
        ).fetchone()
        if row:
            threshold_id = row[0]
            conn.execute("DELETE FROM market_regime WHERE id < ?", (threshold_id,))
            conn.commit()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_errors: list[tuple[str, BaseException]] = []
        if primary_error is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                cleanup_errors.append(
                    ("rollback market-regime row-cap GC", rollback_error)
                )
        try:
            conn.close()
        except BaseException as close_error:
            cleanup_errors.append(
                ("close market-regime row-cap GC connection", close_error)
            )
        if primary_error is not None:
            for context, cleanup_error in cleanup_errors:
                try:
                    primary_error.add_note(
                        f"{context}: {type(cleanup_error).__name__}: "
                        f"{cleanup_error}"
                    )
                except BaseException:
                    pass
        elif cleanup_errors:
            _context, cleanup_primary = cleanup_errors[0]
            for context, secondary in cleanup_errors[1:]:
                try:
                    cleanup_primary.add_note(
                        f"{context}: {type(secondary).__name__}: {secondary}"
                    )
                except BaseException:
                    pass
            raise cleanup_primary


_VACUUM_LOCK = threading.Lock()
_VACUUM_STOP_EVENT = threading.Event()
_VACUUM_THREAD: threading.Thread | None = None
_VACUUM_GENERATION = None
_VACUUM_PENDING_RELEASE_HOLDER_ID: str | None = None


def _db_thread_generation_unresolved(generation) -> bool:
    if generation is None:
        return False
    if not generation["done"].is_set():
        return True
    thread = generation.get("thread")
    if thread is None:
        return False
    try:
        return bool(thread.is_alive())
    except BaseException:
        return True


def _start_optional_db_thread(
    *,
    target,
    name: str,
    failure_context: str,
    publish_candidate=None,
    clear_candidate=None,
    publish_generation=None,
    clear_generation=None,
):
    """Start non-critical DB maintenance without endangering bot startup."""
    candidate = None
    generation = {"thread": None, "done": threading.Event()}

    def run_generation() -> None:
        try:
            target()
        finally:
            generation["done"].set()

    try:
        candidate = threading.Thread(
            target=run_generation,
            name=name,
            daemon=True,
        )
        generation["thread"] = candidate
        if callable(publish_candidate):
            publish_candidate(candidate)
        if callable(publish_generation):
            publish_generation(generation)
        candidate.start()
        return candidate
    except BaseException as exc:
        definite_prelaunch = (
            candidate is None
            or (
                isinstance(exc, Exception)
                and thread_definitely_never_started(candidate)
            )
        )
        if definite_prelaunch:
            generation["done"].set()
            if callable(clear_candidate):
                clear_candidate(candidate)
            if callable(clear_generation):
                clear_generation(generation)
        _log_db_background_failure(failure_context, exc)
        if not definite_prelaunch:
            return candidate
        if isinstance(exc, Exception):
            return None
        raise


def _drain_pending_vacuum_release(*, timeout: float = 2.0) -> bool:
    """Best-effort exact-holder drain without forgetting unresolved ownership."""
    global _VACUUM_PENDING_RELEASE_HOLDER_ID
    holder_id = _VACUUM_PENDING_RELEASE_HOLDER_ID
    if holder_id is None:
        return True
    conn = None
    released = False
    primary_error: BaseException | None = None
    try:
        budget = max(0.0, float(timeout))
        deadline = _steady_monotonic() + budget
        conn = open_sqlite_rw(DB_PATH, timeout=budget, deadline=deadline)
        released = _release_advisory_lock_before_deadline(
            conn,
            _VACUUM_LOCK_NAME,
            holder_id,
            deadline=deadline,
        )
    except BaseException as exc:
        primary_error = exc
        _log_db_background_failure_preserving(
            "final release vacuum coordinator lock",
            exc,
            primary=exc,
        )
        if not isinstance(exc, Exception):
            raise
    finally:
        if conn is not None:
            try:
                conn.close()
            except BaseException as close_error:
                released = False
                if primary_error is not None:
                    try:
                        primary_error.add_note(
                            "close final vacuum release connection: "
                            f"{type(close_error).__name__}: {close_error}"
                        )
                    except BaseException:
                        pass
                else:
                    _log_db_background_failure_preserving(
                        "close final vacuum release connection",
                        close_error,
                        primary=close_error,
                    )
                    if not isinstance(close_error, Exception):
                        raise
    if released and _VACUUM_PENDING_RELEASE_HOLDER_ID == holder_id:
        _VACUUM_PENDING_RELEASE_HOLDER_ID = None
    if not released:
        unresolved = RuntimeError(
            f"vacuum holder {holder_id!r} remains pending release"
        )
        _log_db_background_failure_preserving(
            "unresolved vacuum coordinator ownership",
            unresolved,
            primary=unresolved,
        )
    return released


def _vacuum_worker() -> None:
    primary_error: BaseException | None = None
    try:
        _vacuum_worker_loop()
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            _drain_pending_vacuum_release()
        except BaseException as drain_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "final vacuum ownership drain failed: "
                    f"{type(drain_error).__name__}: {drain_error}"
                )
            except BaseException:
                pass


def _vacuum_worker_loop() -> None:
    """Cross-process VACUUM coordination via advisory_locks.

    Each bot process calls init_db(), which starts a _vacuum_worker thread.
    To stop every process vacuuming independently, take an advisory lock named
    ``vacuum_coordinator`` with a 7-day TTL before vacuuming; if another process
    holds it, skip. The TTL enforces "no re-vacuum for 7 days" across the whole
    process cluster. Only runs inside the 03:00-05:00 UTC quiet window.
    """
    global _VACUUM_PENDING_RELEASE_HOLDER_ID
    if _VACUUM_STOP_EVENT.wait(3600):
        return
    QUIET_HOUR_START = 3   # UTC
    QUIET_HOUR_END   = 5
    last_run_date = None
    while not _VACUUM_STOP_EVENT.is_set():
        now = _utcnow()
        in_quiet_window = QUIET_HOUR_START <= now.hour < QUIET_HOUR_END
        today_str = now.strftime("%Y-%m-%d")
        should_consider = (
            in_quiet_window and
            (last_run_date is None or
             (now - datetime.strptime(last_run_date, "%Y-%m-%d")).days >= 7)
        )
        if should_consider:
            try:
                conn = open_sqlite_rw(DB_PATH, timeout=30.0)
                have_lock = False
                keep_cooldown_lock = False
                holder_id = ""
                primary_error: BaseException | None = None
                try:
                    if _VACUUM_PENDING_RELEASE_HOLDER_ID is not None:
                        released = _release_advisory_lock(
                            conn,
                            _VACUUM_LOCK_NAME,
                            _VACUUM_PENDING_RELEASE_HOLDER_ID,
                        )
                        if released is False:
                            _log_db_background_failure(
                                "retry release vacuum coordinator lock",
                                RuntimeError(
                                    "vacuum lock remains until retry or TTL expiry"
                                ),
                            )
                        else:
                            _VACUUM_PENDING_RELEASE_HOLDER_ID = None
                    if _VACUUM_PENDING_RELEASE_HOLDER_ID is None:
                        # Cross-process gate; 7-day TTL is enforced across all
                        # processes. Never abandon an unresolved owned holder
                        # in favour of a fresh generation.
                        holder_id = f"vacuum-{os.getpid()}-{_time.time():.3f}"
                        have_lock = _try_advisory_lock(
                            conn, _VACUUM_LOCK_NAME, holder_id,
                            ttl_sec=_VACUUM_LOCK_TTL_SEC)
                    if have_lock:
                        free = conn.execute("PRAGMA freelist_count").fetchone()
                        total = conn.execute("PRAGMA page_count").fetchone()
                        if free and total and total[0] > 0:
                            free_pct = (free[0] / total[0]) * 100
                            if free_pct > 20:
                                try:
                                    from core.logger import log_event
                                    log_event(
                                        f"[db-vacuum] running VACUUM "
                                        f"(free_pct={free_pct:.1f}%, "
                                        f"pages={total[0]})", "INFO"
                                    )
                                except Exception:
                                    pass
                                conn.execute("VACUUM")
                                # A successful VACUUM intentionally keeps the
                                # advisory row as the cross-process 7-day cooldown.
                                keep_cooldown_lock = True
                                conn.commit()
                                last_run_date = today_str
                except BaseException as exc:
                    primary_error = exc
                    raise
                finally:
                    cleanup_errors: list[tuple[str, BaseException]] = []
                    if have_lock and not keep_cooldown_lock:
                        # No work or any failure after acquisition must not
                        # suppress every process for the full cooldown.
                        try:
                            _VACUUM_PENDING_RELEASE_HOLDER_ID = holder_id
                            released = _release_advisory_lock(
                                conn, _VACUUM_LOCK_NAME, holder_id
                            )
                            if released is False:
                                _log_db_background_failure(
                                    "release vacuum coordinator lock",
                                    RuntimeError(
                                        "vacuum lock remains until TTL expiry"
                                    ),
                                )
                            else:
                                _VACUUM_PENDING_RELEASE_HOLDER_ID = None
                        except BaseException as release_error:
                            _VACUUM_PENDING_RELEASE_HOLDER_ID = holder_id
                            cleanup_errors.append(
                                ("release vacuum coordinator lock", release_error)
                            )
                    try:
                        conn.close()
                    except BaseException as close_error:
                        cleanup_errors.append(
                            ("close vacuum coordinator connection", close_error)
                        )
                    if primary_error is not None:
                        for context, cleanup_error in cleanup_errors:
                            try:
                                primary_error.add_note(
                                    f"{context}: "
                                    f"{type(cleanup_error).__name__}: "
                                    f"{cleanup_error}"
                                )
                            except BaseException:
                                pass
                    elif cleanup_errors:
                        _context, cleanup_primary = cleanup_errors[0]
                        for context, secondary in cleanup_errors[1:]:
                            try:
                                cleanup_primary.add_note(
                                    f"{context}: {type(secondary).__name__}: "
                                    f"{secondary}"
                                )
                            except BaseException:
                                pass
                        raise cleanup_primary
            except Exception as exc:
                _log_db_background_failure("DB vacuum scheduler", exc)
        if _VACUUM_STOP_EVENT.wait(3600):
            return


def _start_vacuum_scheduler() -> bool:
    global _VACUUM_GENERATION, _VACUUM_THREAD
    with _VACUUM_LOCK:
        if _VACUUM_STOP_EVENT.is_set():
            return False
        if _db_thread_generation_unresolved(_VACUUM_GENERATION):
            return True
        if _VACUUM_GENERATION is not None:
            _VACUUM_GENERATION = None
            _VACUUM_THREAD = None
        def publish(thread) -> None:
            global _VACUUM_THREAD
            _VACUUM_THREAD = thread

        def clear(thread) -> None:
            global _VACUUM_THREAD
            if _VACUUM_THREAD is thread:
                _VACUUM_THREAD = None

        def publish_generation(generation) -> None:
            global _VACUUM_GENERATION
            _VACUUM_GENERATION = generation

        def clear_generation(generation) -> None:
            global _VACUUM_GENERATION
            if _VACUUM_GENERATION is generation:
                _VACUUM_GENERATION = None

        candidate = _start_optional_db_thread(
            target=_vacuum_worker,
            name="db-vacuum",
            failure_context="start DB vacuum worker",
            publish_candidate=publish,
            clear_candidate=clear,
            publish_generation=publish_generation,
            clear_generation=clear_generation,
        )
        if candidate is None:
            _VACUUM_THREAD = None
            return False
        _VACUUM_THREAD = candidate
        return True


def shutdown_database_background_workers(timeout: float = 2.0) -> bool:
    """Stop and join process-owned DB workers and close the caller connection.

    The function is idempotent and intentionally returns ``False`` while a
    worker remains alive, allowing the runtime finalizer to retry instead of
    publishing an untruthful clean shutdown.
    """
    global _MAINT_GENERATION, _MAINT_THREAD, _MAINT_THREAD_STARTED
    global _VACUUM_GENERATION, _VACUUM_THREAD
    if type(timeout) not in (int, float):
        return False
    try:
        requested_timeout = float(timeout)
    except (TypeError, ValueError, OverflowError):
        return False
    if not math.isfinite(requested_timeout):
        return False
    budget = min(max(0.0, requested_timeout), threading.TIMEOUT_MAX)
    deadline = _time.monotonic() + budget
    _MAINT_STOP_EVENT.set()
    _VACUUM_STOP_EVENT.set()

    def _snapshot(lock, thread):
        remaining = min(
            max(0.0, deadline - _time.monotonic()),
            threading.TIMEOUT_MAX,
        )
        if not lock.acquire(timeout=remaining):
            return False, None
        try:
            return True, thread()
        finally:
            lock.release()

    maint_known, maint_thread = _snapshot(
        _MAINT_LOCK,
        lambda: (_MAINT_THREAD, _MAINT_GENERATION),
    )
    vacuum_known, vacuum_thread = _snapshot(
        _VACUUM_LOCK,
        lambda: (_VACUUM_THREAD, _VACUUM_GENERATION),
    )
    if maint_known:
        maint_thread, maint_generation = maint_thread
    else:
        maint_generation = None
    if vacuum_known:
        vacuum_thread, vacuum_generation = vacuum_thread
    else:
        vacuum_generation = None
    current = threading.current_thread()

    def _join_status(thread, generation):
        if generation is not None:
            thread = generation.get("thread")
        if thread is None:
            return (
                (True, False)
                if generation is None or generation["done"].is_set()
                else (True, True)
            )
        try:
            alive = bool(thread.is_alive())
        except BaseException:
            return False, True
        if alive and thread is not current:
            remaining = min(
                max(0.0, deadline - _time.monotonic()),
                threading.TIMEOUT_MAX,
            )
            try:
                thread.join(timeout=remaining)
            except BaseException:
                return False, True
        try:
            alive = bool(thread.is_alive())
        except BaseException:
            return False, True

        if generation is not None and not generation["done"].is_set():
            return True, True
        return True, alive

    maint_liveness_known, maint_alive = _join_status(
        maint_thread,
        maint_generation,
    )
    vacuum_liveness_known, vacuum_alive = _join_status(
        vacuum_thread,
        vacuum_generation,
    )
    pending_vacuum_release_ok = True
    if vacuum_liveness_known and not vacuum_alive:
        remaining = min(
            max(0.0, deadline - _time.monotonic()),
            threading.TIMEOUT_MAX,
        )
        pending_vacuum_release_ok = _drain_pending_vacuum_release(
            timeout=remaining,
        )
    cleanup_ok = True
    if maint_known and maint_liveness_known and not maint_alive:
        remaining = min(
            max(0.0, deadline - _time.monotonic()),
            threading.TIMEOUT_MAX,
        )
        if _MAINT_LOCK.acquire(timeout=remaining):
            try:
                if _MAINT_THREAD is maint_thread:
                    _MAINT_THREAD = None
                    _MAINT_THREAD_STARTED = False
                if _MAINT_GENERATION is maint_generation:
                    _MAINT_GENERATION = None
            finally:
                _MAINT_LOCK.release()
        else:
            cleanup_ok = False
    if vacuum_known and vacuum_liveness_known and not vacuum_alive:
        remaining = min(
            max(0.0, deadline - _time.monotonic()),
            threading.TIMEOUT_MAX,
        )
        if _VACUUM_LOCK.acquire(timeout=remaining):
            try:
                if _VACUUM_THREAD is vacuum_thread:
                    _VACUUM_THREAD = None
                if _VACUUM_GENERATION is vacuum_generation:
                    _VACUUM_GENERATION = None
            finally:
                _VACUUM_LOCK.release()
        else:
            cleanup_ok = False
    connection_closed = close_thread_local_conn(deadline=deadline)
    return (
        maint_known
        and vacuum_known
        and maint_liveness_known
        and vacuum_liveness_known
        and not maint_alive
        and not vacuum_alive
        and pending_vacuum_release_ok
        and _VACUUM_PENDING_RELEASE_HOLDER_ID is None
        and cleanup_ok
        and connection_closed
    )


#
# Trades
#

def trade_pnl_sanity_reason(
    *,
    profit_pct,
    profit_usdt,
    invested_usdt,
    is_futures=False,
    leverage=None,
    fees_usdt=0.0,
    funding_paid=0.0,
) -> str | None:
    """Return a reason when realized trade accounting is clearly corrupt.

    This is intentionally a broad sanity guard, not a precise fee model. Small
    net/gross sign flips are valid after fees; absurd costs or PnL magnitudes
    are not and would poison daily PnL, winrate, and pause logic.
    """
    invested = _sanitize_float(invested_usdt, 0.0)
    if invested <= 0:
        return "invested_usdt <= 0"

    pct = _sanitize_float(profit_pct, 0.0)
    pnl = _sanitize_float(profit_usdt, 0.0)
    fees = _sanitize_float(fees_usdt, 0.0)
    funding = _sanitize_float(funding_paid, 0.0)
    lev = _sanitize_float(leverage, 1.0) if leverage is not None else 1.0
    if not math.isfinite(lev) or lev <= 0:
        lev = 1.0

    if not is_futures and abs(funding) > 0.000001:
        return f"spot funding_paid {funding:.6g} is non-zero"

    notional = invested * (lev if is_futures else 1.0)
    if not math.isfinite(notional) or notional <= 0:
        return "invalid notional"

    max_fee_abs = max(0.25, notional * 0.02)
    if abs(fees) > max_fee_abs:
        return f"fees_usdt {fees:.6g} exceeds sanity limit {max_fee_abs:.6g}"

    max_funding_abs = max(0.25, notional * 0.20)
    if abs(funding) > max_funding_abs:
        return f"funding_paid {funding:.6g} exceeds sanity limit {max_funding_abs:.6g}"

    expected_gross = notional * pct / 100.0
    expected_net = expected_gross - fees - funding
    tolerance = max(5.0, abs(expected_gross) * 0.50, notional * 0.25)
    if abs(pnl - expected_net) > tolerance:
        return (
            f"profit_usdt {pnl:.6g} inconsistent with pct/costs "
            f"(expected about {expected_net:.6g}, tolerance {tolerance:.6g})"
        )
    return None


_TRADE_DEDUP_PAYLOAD_COLUMNS = """
    buy_price, sell_price, profit_pct, profit_usdt, invested_usdt,
    COALESCE(is_partial, 0), COALESCE(is_futures, 0), position_type,
    leverage, liquidation_price, funding_paid, fees_usdt,
    is_sim, entry_id, funding_evidence_json
"""


def read_position_cash_bookings_db(symbol, entry_id, identity):
    """Read the original private partials in one bounded, read-only snapshot.

    A successful read proves the current journal contents, not an earlier
    commit acknowledgement or exchange/account authority. Legacy costs cannot
    become private PID bookings through retained state flags.
    """
    from hashlib import sha256
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.position_cash_evidence import MAX_BOOKINGS, build_position_bookings_read
    from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence

    conn, own_snapshot = None, False
    try:
        identity = normalize_entry_position_identity(identity, entry_id=entry_id,
            symbol=symbol + '/USDT:USDT')
        if identity['submission_lower_ms'] is None:
            return None
        conn = get_connection()
        if conn.in_transaction:
            return None
        conn.execute('BEGIN')
        own_snapshot = True
        columns = ('id', 'bot_name', 'symbol', 'buy_time', 'sell_time', 'is_sim',
            'is_futures', 'is_partial', 'position_type', 'entry_id', 'exchange_order_id',
            'funding_paid', 'buy_price', 'invested_usdt', 'leverage', 'funding_evidence_json')
        rows = conn.execute('''SELECT id, bot_name, symbol, buy_time, sell_time, is_sim,
            is_futures, is_partial, position_type, entry_id, exchange_order_id,
            funding_paid, buy_price, invested_usdt, leverage,
            CASE WHEN length(CAST(funding_evidence_json AS BLOB)) <= 8192
                 THEN funding_evidence_json ELSE NULL END
            FROM trades WHERE entry_id = ? ORDER BY id LIMIT ?''',
            (entry_id, MAX_BOOKINGS + 1)).fetchall()
        if len(rows) > MAX_BOOKINGS:
            return None
        bookings, entry_basis = [], None
        for original_row in rows:
            row = dict(zip(columns, original_row))
            if (row['bot_name'] != 'FUTREND' or row['symbol'] != symbol
                    or type(row['is_sim']) is not int or row['is_sim'] != 0
                    or type(row['is_futures']) is not int or row['is_futures'] != 1
                    or type(row['is_partial']) is not int or row['is_partial'] != 1
                    or row['position_type'] != 'LONG' or row['entry_id'] != entry_id):
                return None
            evidence = decode_funding_evidence(row['funding_evidence_json'])
            if evidence is None or evidence['schema_version'] != 2:
                return None
            encoded = serialize_funding_evidence(evidence, bot_name='FUTREND',
                mode_is_sim=False, symbol=symbol, entry_id=entry_id,
                buy_time=row['buy_time'], sell_time=row['sell_time'], is_futures=True,
                is_partial=True, exchange_order_id=row['exchange_order_id'],
                funding_paid=row['funding_paid'])
            position = evidence['position']
            if (position['entry_identity_sha256'] != identity['identity_sha256']
                    or position['position_id'] != identity['position_id']
                    or position['entry_order_id'] != identity['order_id']
                    or position['contract_size'] != identity['contract_size']
                    or position['original_contracts'] != identity['filled_contracts']
                    or position['prior_bookings'] != bookings):
                return None
            quantity = evidence['allocation']['fragment_base_quantity'] / identity['contract_size']
            basis = (row['buy_time'], row['buy_price'], row['leverage'])
            if entry_basis is not None and basis != entry_basis:
                return None
            entry_basis = basis
            price = _required_finite_float_db(row['buy_price'], 'buy_price')
            leverage = _required_finite_float_db(row['leverage'], 'leverage')
            margin = _required_finite_float_db(row['invested_usdt'], 'invested_usdt')
            if (min(price, leverage, margin) <= 0 or not math.isclose(margin, quantity * identity['contract_size'] * price / max(leverage, 1.),
                                rel_tol=1e-9, abs_tol=0.)):
                return None
            bookings.append(dict(trade_id=row['id'], order_id=row['exchange_order_id'],
                closed_contracts=quantity, cost_usdt_decimal=position['fragment_cost_decimal'],
                evidence_sha256=sha256(encoded.encode('utf-8')).hexdigest()))
        return build_position_bookings_read(symbol=symbol, entry_id=entry_id,
            identity_sha256=identity['identity_sha256'], bookings=bookings)
    except Exception:
        return None
    finally:
        if own_snapshot:
            primary = sys.exception()
            if primary is not None:
                _rollback_transaction_preserving(conn, primary, 'position cash read snapshot')
            else:
                conn.rollback()


def _trade_dedup_payload_matches(row, expected: tuple) -> bool:
    try:
        return row is not None and tuple(row) == expected
    except Exception:
        return False


def _log_trade_dedup_conflict(bot_name: str, symbol: str, is_partial: bool) -> None:
    try:
        from core.logger import log_event, log_struct
        log_event(
            f"[DB] Refusing conflicting accounting replay for {bot_name}:{symbol}",
            "ERROR",
        )
        log_struct(
            "db_trade_dedup_payload_conflict",
            bot_name=bot_name,
            symbol=symbol,
            is_partial=is_partial,
        )
    except Exception:
        pass


def trade_db_payload_rejection_reason(payload: dict) -> str | None:
    """Pure preflight for a pending ``save_trade_db`` replay payload."""
    required = (
        "bot_name", "symbol", "buy_price", "sell_price", "buy_time",
        "sell_time", "profit_pct", "profit_usdt", "invested_usdt", "reason",
    )
    if not isinstance(payload, dict):
        return "payload must be a dict"
    missing = [key for key in required if key not in payload]
    if missing:
        return f"missing required fields: {','.join(missing)}"

    bot_name = payload.get("bot_name")
    if not isinstance(bot_name, str) or not bot_name.strip():
        return "bot_name must be non-empty text"
    bot_name = bot_name.strip()
    if "/" in bot_name or ":" in bot_name:
        return "bot_name looks like a market symbol"
    symbol = payload.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        return "symbol must be non-empty text"
    is_futures = payload.get("is_futures", False)
    is_partial = payload.get("is_partial", False)
    if not isinstance(is_futures, bool):
        return "is_futures must be boolean"
    if not isinstance(is_partial, bool):
        return "is_partial must be boolean"
    try:
        _required_text_db(payload.get("reason"), "reason", max_length=256)
        _, parsed_buy_time = _trade_timestamp_db(
            payload.get("buy_time"), "buy_time"
        )
        _, parsed_sell_time = _trade_timestamp_db(
            payload.get("sell_time"), "sell_time"
        )
        if parsed_sell_time < parsed_buy_time:
            return "sell_time must not precede buy_time"
        if parsed_sell_time > _utcnow() + timedelta(minutes=5):
            return "sell_time is materially in the future"
        _trade_exchange_order_id_db(payload.get("exchange_order_id"))
        _causal_entry_id_db(payload.get("entry_id"), required=False)
    except ValueError as exc:
        return str(exc)

    explicit_mode = _coerce_mode_is_sim(payload.get("mode_is_sim"))
    if payload.get("mode_is_sim") is not None and explicit_mode is None:
        return "mode_is_sim is invalid"
    if bot_name.endswith(_SIM_TAG) and explicit_mode is False:
        return "SIM bot_name conflicts with explicit LIVE mode"

    position_type = payload.get("position_type")
    if position_type is not None:
        if not isinstance(position_type, str) or not position_type.strip():
            return "position_type must be known text"
        normalized_side = position_type.strip().upper()
        if normalized_side not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
            return "position_type is unknown"
        if is_futures and normalized_side == "SPOT":
            return "futures trade cannot use SPOT position_type"
        if not is_futures and normalized_side != "SPOT":
            return "spot trade cannot use futures position_type"

    accounting_values = {
        "buy_price": payload.get("buy_price"),
        "sell_price": payload.get("sell_price"),
        "profit_pct": payload.get("profit_pct"),
        "profit_usdt": payload.get("profit_usdt"),
        "invested_usdt": payload.get("invested_usdt"),
        "funding_paid": payload.get("funding_paid", 0.0),
        "fees_usdt": payload.get("fees_usdt", 0.0),
    }
    if payload.get("leverage") is not None:
        accounting_values["leverage"] = payload.get("leverage")
    normalized = {}
    for name, value in accounting_values.items():
        if isinstance(value, bool):
            return f"{name} is not finite"
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return f"{name} is not finite"
        if not math.isfinite(number):
            return f"{name} is not finite"
        normalized[name] = number
    if normalized["buy_price"] <= 0 or normalized["sell_price"] <= 0:
        return "invalid prices"
    if normalized["invested_usdt"] <= 0:
        return "invested_usdt <= 0"
    if payload.get("funding_evidence") is not None:
        try:
            from trading.funding_evidence import serialize_funding_evidence

            serialize_funding_evidence(
                payload["funding_evidence"], bot_name=bot_name,
                mode_is_sim=True if bot_name.endswith(_SIM_TAG) else explicit_mode,
                symbol=symbol.strip(), entry_id=_causal_entry_id_db(payload.get("entry_id"), required=False),
                buy_time=_trade_timestamp_db(payload["buy_time"], "buy_time")[0],
                sell_time=_trade_timestamp_db(payload["sell_time"], "sell_time")[0],
                is_futures=is_futures, is_partial=is_partial,
                exchange_order_id=_trade_exchange_order_id_db(payload.get("exchange_order_id")),
                funding_paid=normalized["funding_paid"],
            )
        except (TypeError, ValueError, OverflowError):
            return "funding evidence is invalid or does not match the trade fragment"
    return trade_pnl_sanity_reason(
        profit_pct=normalized["profit_pct"],
        profit_usdt=normalized["profit_usdt"],
        invested_usdt=normalized["invested_usdt"],
        is_futures=is_futures,
        leverage=payload.get("leverage"),
        fees_usdt=normalized["fees_usdt"],
        funding_paid=normalized["funding_paid"],
    )


def save_trade_db(
    bot_name, symbol, buy_price, sell_price, buy_time, sell_time,
    profit_pct, profit_usdt, invested_usdt, reason,
    rsi_15m=None, rsi_1h=None, rsi_4h=None, change_pct=None,
    is_partial=False, btc_trend=None, fear_greed=None,
    is_futures=False, position_type=None, leverage=None,
    liquidation_price=None, funding_paid=0.0, fees_usdt=0.0,
    exchange_order_id=None, mfe_pct=None, mae_pct=None, giveback_pct=None,
    mode_is_sim=None, entry_quality_score=None, entry_quality_label=None,
    entry_quality_reasons=None, entry_id=None, funding_evidence=None,
    *, spot_acquisition_record=None, cross_close_evidence=None,
) -> bool:
    metadata_error = None
    if not isinstance(bot_name, str) or not bot_name.strip():
        metadata_error = "bot_name must be non-empty text"
    else:
        bot_name = bot_name.strip()
        if "/" in bot_name or ":" in bot_name:
            metadata_error = "bot_name looks like a market symbol"
    if metadata_error is None:
        if not isinstance(symbol, str) or not symbol.strip():
            metadata_error = "symbol must be non-empty text"
        else:
            symbol = symbol.strip()
    if metadata_error is None and not isinstance(is_futures, bool):
        metadata_error = "is_futures must be boolean"
    if metadata_error is None and not isinstance(is_partial, bool):
        metadata_error = "is_partial must be boolean"

    normalized_reason = None
    if metadata_error is None:
        try:
            normalized_reason = _required_text_db(
                reason, "reason", max_length=256
            )
        except ValueError as exc:
            metadata_error = str(exc)

    normalized_buy_time = None
    normalized_sell_time = None
    if metadata_error is None:
        try:
            normalized_buy_time, parsed_buy_time = _trade_timestamp_db(
                buy_time, "buy_time"
            )
            normalized_sell_time, parsed_sell_time = _trade_timestamp_db(
                sell_time, "sell_time"
            )
            if parsed_sell_time < parsed_buy_time:
                raise ValueError("sell_time must not precede buy_time")
            if parsed_sell_time > _utcnow() + timedelta(minutes=5):
                raise ValueError("sell_time is materially in the future")
        except ValueError as exc:
            metadata_error = str(exc)

    normalized_exchange_order_id = None
    if metadata_error is None:
        try:
            normalized_exchange_order_id = _trade_exchange_order_id_db(
                exchange_order_id
            )
        except ValueError as exc:
            metadata_error = str(exc)

    normalized_entry_id = None
    if metadata_error is None:
        try:
            normalized_entry_id = _causal_entry_id_db(
                entry_id, required=False
            )
        except ValueError as exc:
            metadata_error = str(exc)

    explicit_mode = _coerce_mode_is_sim(mode_is_sim)
    if metadata_error is None and mode_is_sim is not None and explicit_mode is None:
        metadata_error = "mode_is_sim is invalid"
    if (
        metadata_error is None
        and bot_name.endswith(_SIM_TAG)
        and explicit_mode is False
    ):
        metadata_error = "SIM bot_name conflicts with explicit LIVE mode"

    normalized_position_type = None
    if metadata_error is None and position_type is not None:
        if not isinstance(position_type, str) or not position_type.strip():
            metadata_error = "position_type must be known text"
        else:
            normalized_position_type = position_type.strip().upper()
            if normalized_position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
                metadata_error = "position_type is unknown"
            elif is_futures and normalized_position_type == "SPOT":
                metadata_error = "futures trade cannot use SPOT position_type"
            elif not is_futures and normalized_position_type != "SPOT":
                metadata_error = "spot trade cannot use futures position_type"
    funding_evidence_json = None
    if metadata_error is None and funding_evidence is not None:
        try:
            from trading.funding_evidence import serialize_funding_evidence

            funding_evidence_json = serialize_funding_evidence(
                funding_evidence, bot_name=bot_name,
                mode_is_sim=True if bot_name.endswith(_SIM_TAG) else explicit_mode,
                symbol=symbol, entry_id=normalized_entry_id,
                buy_time=normalized_buy_time, sell_time=normalized_sell_time,
                is_futures=is_futures, is_partial=is_partial,
                exchange_order_id=normalized_exchange_order_id,
                funding_paid=float(funding_paid) if not isinstance(funding_paid, bool) else funding_paid,
            )
        except (TypeError, ValueError, OverflowError):
            metadata_error = "funding evidence is invalid or does not match the trade fragment"
    if metadata_error is not None:
        try:
            from core.logger import log_event
            log_event(
                f"[DB] Refusing to save trade {symbol!r}: {metadata_error}",
                "WARN",
            )
        except Exception:
            pass
        return False
    position_type = normalized_position_type
    exchange_order_id = normalized_exchange_order_id
    buy_time = normalized_buy_time
    sell_time = normalized_sell_time
    entry_id = normalized_entry_id
    reason = normalized_reason

    if not _INIT_DB_DONE:
        init_db()
    raw_bot_name = bot_name
    trade_is_sim = 1 if str(raw_bot_name or "").endswith(_SIM_TAG) else (
        (1 if explicit_mode else 0)
        if explicit_mode is not None else
        1 if _is_sim_for(raw_bot_name) else 0
    )
    mode_source = "runtime"
    bot_name      = _metric_bot_for_mode(bot_name, mode_is_sim)
    accounting_values = {
        "buy_price": buy_price,
        "sell_price": sell_price,
        "profit_pct": profit_pct,
        "profit_usdt": profit_usdt,
        "invested_usdt": invested_usdt,
        "funding_paid": funding_paid,
        "fees_usdt": fees_usdt,
    }
    if leverage is not None:
        accounting_values["leverage"] = leverage
    for _name, _value in accounting_values.items():
        if isinstance(_value, bool):
            _finite_value = float("nan")
        else:
            try:
                _finite_value = float(_value)
            except (TypeError, ValueError):
                _finite_value = float("nan")
        if not math.isfinite(_finite_value):
            try:
                from core.logger import log_event
                log_event(f"[DB] Refusing to save trade {symbol}: {_name} is not finite", "WARN")
            except Exception:
                pass
            return False

    buy_price     = _sanitize_float(buy_price, 0.0)
    sell_price    = _sanitize_float(sell_price, 0.0)
    profit_pct    = _sanitize_float(profit_pct, 0.0)
    profit_usdt   = _sanitize_float(profit_usdt, 0.0)
    invested_usdt = _sanitize_float(invested_usdt, 0.0)
    funding_paid  = _sanitize_float(funding_paid, 0.0)
    fees_usdt     = _sanitize_float(fees_usdt, 0.0)
    entry_quality_score = _optional_bounded_float_db(
        entry_quality_score, minimum=0.0, maximum=100.0
    )
    entry_quality_label = _optional_bounded_text_db(
        entry_quality_label,
        max_length=16,
        uppercase=True,
        allowed={"LOW", "MID", "HIGH", "UNKNOWN"},
    )
    entry_quality_reasons = _optional_bounded_text_db(
        entry_quality_reasons, max_length=512
    )
    mfe_pct = _optional_bounded_float_db(
        mfe_pct, minimum=0.0, maximum=float("inf")
    )
    mae_pct = _optional_bounded_float_db(
        mae_pct, minimum=float("-inf"), maximum=0.0
    )
    giveback_pct = _optional_bounded_float_db(
        giveback_pct, minimum=0.0, maximum=float("inf")
    )
    if buy_price <= 0 or sell_price <= 0:
        try:
            from core.logger import log_event
            log_event(f"[DB] Refusing to save trade {symbol}: invalid prices "
                      f"(buy={buy_price}, sell={sell_price})", "WARN")
        except Exception:
            pass
        return False

    # Reject zero-invested trades: invested_usdt=0 would increment trade_count
    # and skew winrate/profitability analytics (every metric averages in a
    # phantom-0 record). Real trades always have non-zero margin; if it's 0,
    # something upstream is broken  log and skip.
    if invested_usdt <= 0:
        try:
            from core.logger import log_event
            log_event(f"[DB] Refusing to save trade {symbol}: invested_usdt={invested_usdt} "
                      f"(would skew analytics  likely upstream state bug)", "WARN")
        except Exception:
            pass
        return False

    close_move_pct = None
    if position_type in {"SPOT", "LONG"} or (
        position_type is None and not is_futures
    ):
        close_move_pct = (sell_price - buy_price) / buy_price * 100.0
    elif position_type == "SHORT":
        close_move_pct = (buy_price - sell_price) / buy_price * 100.0
    if close_move_pct is not None and math.isfinite(close_move_pct):
        # The sampled excursion values stop before the exchange's final fill.
        # Include a bounded execution delta in the observed range instead of
        # rejecting valid accounting. A larger conflict remains a structural
        # evidence error and must not poison the trade journal.
        excursion_error = None
        if mfe_pct is not None and close_move_pct > mfe_pct:
            if close_move_pct - mfe_pct <= MAX_SLIPPAGE_PCT:
                mfe_pct = close_move_pct
            else:
                excursion_error = "close move exceeds MFE"
        if mae_pct is not None and close_move_pct < mae_pct:
            if mae_pct - close_move_pct <= MAX_SLIPPAGE_PCT:
                mae_pct = close_move_pct
            else:
                excursion_error = "close move is below MAE"
        if excursion_error is not None:
            try:
                from core.logger import log_event

                log_event(
                    f"[DB] Refusing to save trade {symbol}: "
                    f"{excursion_error}",
                    "WARN",
                )
            except Exception:
                pass
            return False

    sanity_reason = trade_pnl_sanity_reason(
        profit_pct=profit_pct, profit_usdt=profit_usdt,
        invested_usdt=invested_usdt, is_futures=is_futures,
        leverage=leverage, fees_usdt=fees_usdt, funding_paid=funding_paid,
    )
    if sanity_reason:
        try:
            from core.logger import log_event, log_struct
            log_event(f"[DB] Refusing to save trade {symbol}: {sanity_reason}", "WARN")
            log_struct(
                "db_trade_sanity_reject",
                bot_name=bot_name, symbol=symbol, reason=reason,
                sanity_reason=sanity_reason, profit_pct=profit_pct,
                profit_usdt=profit_usdt, invested_usdt=invested_usdt,
                is_futures=bool(is_futures), leverage=leverage,
                fees_usdt=fees_usdt, funding_paid=funding_paid,
            )
        except Exception:
            pass
        return False

    try:
        # lokale Stunde/Wochentag (konsistent mit is_bad_hour)
        hour_of_day, day_of_week = _local_hour_dow(buy_time)
    except Exception:
        hour_of_day = day_of_week = None

    is_partial_db = 1 if is_partial else 0
    is_futures_db = 1 if is_futures else 0
    leverage_db = _sanitize_float(leverage, None) if leverage is not None else None
    liquidation_price_db = (
        _sanitize_float(liquidation_price, None)
        if liquidation_price is not None
        else None
    )
    dedup_payload = (
        buy_price,
        sell_price,
        profit_pct,
        profit_usdt,
        invested_usdt,
        is_partial_db,
        is_futures_db,
        position_type,
        leverage_db,
        liquidation_price_db,
        funding_paid,
        fees_usdt,
        trade_is_sim,
        entry_id,
        funding_evidence_json,
    )

    conn = get_connection()
    fragment_eligible = (bot_name == "FUTURES (SIM)" and trade_is_sim == 1
                         and is_futures_db == 1 and entry_id is not None)
    fragment_trade_id = fragment_pending = None
    native_finance_capture_ticket = None
    try:
        from trading.spot_acquisition_basis import validate_journal_record
        if spot_acquisition_record is not None and is_futures_db:
            raise ValueError("spot acquisition record cannot change futures policy")
        spot_record_json = validate_journal_record(spot_acquisition_record,
            bot_name=bot_name,symbol=symbol,entry_id=entry_id,
            exchange_order_id=exchange_order_id,mode_is_sim=bool(trade_is_sim),
            invested_usdt=invested_usdt,sell_price=sell_price)
        cross_record_json = None
        if cross_close_evidence is not None:
            from trading.cross_close_evidence import encode_trade_close_evidence

            cross_record_json = encode_trade_close_evidence(cross_close_evidence,
                bot_name=bot_name, is_futures=is_futures_db, is_partial=is_partial_db, is_sim=trade_is_sim,
                symbol=symbol, entry_id=entry_id, buy_time=buy_time, position_side=position_type,
                exchange_order_id=exchange_order_id)
        # The read-before-insert idempotency checks must be one cross-process
        # critical section. Without an IMMEDIATE transaction, two bot/reconcile
        # workers can both observe "missing" and book the same exchange fill.
        conn.execute("BEGIN IMMEDIATE")
        _assert_no_generic_futrend_cash_write_db(conn, bot_name=bot_name, symbol=symbol,
            trade_is_sim=trade_is_sim, is_futures=is_futures_db,
            entry_id=entry_id, exchange_order_id=exchange_order_id)
        if spot_record_json is not None:
            subject_cursor=conn.execute("""SELECT id FROM trades
                WHERE bot_name=? AND symbol=? AND entry_id=?
                  AND COALESCE(is_sim,0)=? AND COALESCE(is_futures,0)=0
                  AND COALESCE(is_partial,0)=?
                  AND COALESCE(exchange_order_id,'')=COALESCE(?,'')
                  AND spot_acquisition_record_json=?
                  AND (COALESCE(buy_time,'')<>? OR buy_price<>?) LIMIT 1""",
                (bot_name,symbol,entry_id,trade_is_sim,is_partial_db,
                 str(exchange_order_id)if exchange_order_id is not None else None,
                 spot_record_json,buy_time,buy_price))
            try:subject_conflict=subject_cursor.fetchone()is not None
            finally:subject_cursor.close()
            if subject_conflict:
                conn.rollback()
                _log_trade_dedup_conflict(bot_name,symbol,is_partial)
                return False
        if is_partial and exchange_order_id is not None:
            existing_partial = conn.execute(f"""
            SELECT {_TRADE_DEDUP_PAYLOAD_COLUMNS},id FROM trades
             WHERE bot_name = ?
               AND symbol = ?
               AND buy_time = ?
               AND COALESCE(is_partial, 0) = 1
               AND COALESCE(is_futures, 0) = ?
               AND COALESCE(exchange_order_id, '') = COALESCE(?, '')
             LIMIT 1
            """, (
                bot_name, symbol, buy_time,
                is_futures_db,
                str(exchange_order_id),
            )).fetchone()
            if existing_partial:
                matches = _trade_dedup_payload_matches(
                    existing_partial[:-1], dedup_payload
                )
                matches = matches and _spot_acquisition_record_matches_db(
                    conn,existing_partial[-1],spot_record_json)
                accounting_recovery_read_prepared = None
                if matches:
                    try:
                        from trading.original_persistence_receipts import prepare_accounting_recovery_read
                        accounting_recovery_read_prepared = prepare_accounting_recovery_read(
                            conn, existing_partial[-1], existing_partial[:-1], dedup_payload,
                            'partial_exchange_order')
                    except Exception:
                        pass
                conn.commit() if matches else conn.rollback()
                if accounting_recovery_read_prepared is not None:
                    try:
                        from trading.original_persistence_receipts import acknowledge_accounting_recovery_read
                        acknowledge_accounting_recovery_read(accounting_recovery_read_prepared)
                    except Exception:
                        pass
                if matches and fragment_eligible:
                    _finish_sim_trade_fragment_availability(conn, existing_partial[-1], recovery=True)
                if not matches:
                    _log_trade_dedup_conflict(bot_name, symbol, is_partial)
                return matches and _spot_acquisition_committed_readback_db(
                    conn,existing_partial[-1],spot_record_json)
        if not is_partial:
            if exchange_order_id is not None:
                existing_final = conn.execute(f"""
                SELECT {_TRADE_DEDUP_PAYLOAD_COLUMNS},id FROM trades
                 WHERE bot_name = ?
                   AND symbol = ?
                   AND buy_time = ?
                   AND COALESCE(is_partial, 0) = 0
                   AND COALESCE(is_futures, 0) = ?
                   AND COALESCE(exchange_order_id, '') = COALESCE(?, '')
                 LIMIT 1
                """, (
                    bot_name, symbol, buy_time,
                    is_futures_db,
                    str(exchange_order_id),
                )).fetchone()
            elif entry_id is not None:
                existing_final = conn.execute(f"""
                SELECT {_TRADE_DEDUP_PAYLOAD_COLUMNS},id FROM trades
                 WHERE bot_name = ?
                   AND symbol = ?
                   AND COALESCE(is_partial, 0) = 0
                   AND COALESCE(is_futures, 0) = ?
                   AND COALESCE(exchange_order_id, '') = ''
                   AND entry_id = ?
                 LIMIT 1
                """, (
                    bot_name, symbol,
                    is_futures_db,
                    entry_id,
                )).fetchone()
            else:
                existing_final = conn.execute(f"""
                SELECT {_TRADE_DEDUP_PAYLOAD_COLUMNS},id FROM trades
                 WHERE bot_name = ?
                   AND symbol = ?
                   AND buy_time = ?
                   AND COALESCE(is_partial, 0) = 0
                   AND COALESCE(is_futures, 0) = ?
                   AND COALESCE(exchange_order_id, '') = ''
                 LIMIT 1
                """, (
                    bot_name, symbol, buy_time,
                    is_futures_db,
                )).fetchone()
            if existing_final:
                matches = _trade_dedup_payload_matches(
                    existing_final[:-1], dedup_payload
                )
                matches = matches and _spot_acquisition_record_matches_db(
                    conn,existing_final[-1],spot_record_json)
                if matches and bot_name == "CROSS":
                    matches = _cross_terminal_close_matches_db(conn, existing_final[-1], cross_record_json)
                accounting_recovery_read_prepared = None
                if matches:
                    try:
                        from trading.original_persistence_receipts import prepare_accounting_recovery_read
                        accounting_recovery_read_prepared = prepare_accounting_recovery_read(
                            conn, existing_final[-1], existing_final[:-1], dedup_payload,
                            'final_exchange_order' if exchange_order_id is not None else
                            'final_entry_id' if entry_id is not None else 'final_buy_time')
                    except Exception:
                        pass
                conn.commit() if matches else conn.rollback()
                if accounting_recovery_read_prepared is not None:
                    try:
                        from trading.original_persistence_receipts import acknowledge_accounting_recovery_read
                        acknowledge_accounting_recovery_read(accounting_recovery_read_prepared)
                    except Exception:
                        pass
                if matches and fragment_eligible:
                    _finish_sim_trade_fragment_availability(conn, existing_final[-1], recovery=True)
                if not matches:
                    _log_trade_dedup_conflict(bot_name, symbol, is_partial)
                return matches and _spot_acquisition_committed_readback_db(
                    conn,existing_final[-1],spot_record_json)

        # This exact tuple is both the native request and the actual INSERT
        # input. No observer reconstructs or renormalizes the financial values.
        native_finance_sql_params = (
            bot_name, symbol, buy_price, sell_price, buy_time, sell_time,
            profit_pct, profit_usdt, invested_usdt, reason,
            _sanitize_float(rsi_15m, None) if rsi_15m is not None else None,
            _sanitize_float(rsi_1h, None) if rsi_1h is not None else None,
            _sanitize_float(rsi_4h, None) if rsi_4h is not None else None,
            _sanitize_float(change_pct, None) if change_pct is not None else None,
            hour_of_day, day_of_week,
            1 if profit_usdt >= 0 else 0,
            is_partial_db,
            _sanitize_float(btc_trend, None) if btc_trend is not None else None,
            _optional_fear_greed_db(fear_greed),
            is_futures_db,
            position_type, leverage_db,
            liquidation_price_db,
            funding_paid, fees_usdt,
            str(exchange_order_id) if exchange_order_id is not None else None,
            mfe_pct, mae_pct, giveback_pct,
            trade_is_sim, mode_source, entry_quality_score, entry_quality_label,
            entry_quality_reasons, entry_id, funding_evidence_json,
        )
        try:
            from trading.native_finance_capture import prepare_native_finance_capture
            native_finance_capture_ticket = prepare_native_finance_capture(
                conn, native_finance_sql_params)
        except Exception:
            # Capture is optional; unavailable evidence never changes the
            # original trade amount or turns an accounting success into failure.
            pass
        cur = conn.execute("""
        INSERT OR IGNORE INTO trades
            (bot_name, symbol, buy_price, sell_price, buy_time, sell_time,
             profit_pct, profit_usdt, invested_usdt, reason,
             rsi_15m, rsi_1h, rsi_4h, change_pct,
             hour_of_day, day_of_week, is_win, is_partial,
             btc_trend, fear_greed,
             is_futures, position_type, leverage,
             liquidation_price, funding_paid, fees_usdt,
             exchange_order_id, mfe_pct, mae_pct, giveback_pct,
             is_sim, mode_source, entry_quality_score, entry_quality_label,
             entry_quality_reasons, entry_id, funding_evidence_json)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            native_finance_sql_params)
        inserted = cur.rowcount > 0
        spot_record_trade_id = cur.lastrowid if inserted else None
        if inserted and spot_record_json is not None:
            # Only this NEW original INSERT may acquire supplemental data.
            # The original INSERT and normalized37 operands remain intact.
            extra = conn.execute("UPDATE trades SET spot_acquisition_record_json=? "
                "WHERE id=? AND spot_acquisition_record_json IS NULL",
                (spot_record_json,spot_record_trade_id))
            try:
                if extra.rowcount!=1:raise sqlite3.IntegrityError("new acquisition record not attached")
            finally:extra.close()
            if not _spot_acquisition_record_matches_db(conn,spot_record_trade_id,spot_record_json):
                raise sqlite3.IntegrityError("new acquisition record readback differs")
        if inserted and cross_record_json is not None:
            _attach_cross_terminal_close_db(conn, spot_record_trade_id, cross_close_evidence, cross_record_json)
        if inserted and native_finance_capture_ticket is not None:
            try:
                from trading.native_finance_capture import attach_native_finance_capture
                attach_native_finance_capture(native_finance_capture_ticket, cur.lastrowid)
            except Exception:
                pass
        if inserted:
            # Accounting retries can cross local midnight. Bucket the result
            # by the validated economic event time, not by commit/retry time.
            trade_date = utc_to_local_date_str(sell_time) or sell_time[:10]
            conn.execute("""
            INSERT INTO daily_pnl (bot_name, trade_date, total_profit, trade_count)
            VALUES (?, ?, ?, 1)
            ON CONFLICT(bot_name, trade_date) DO UPDATE SET
                total_profit = total_profit + excluded.total_profit,
                trade_count  = trade_count  + 1""",
                (bot_name, trade_date, profit_usdt))
            if fragment_eligible:
                fragment_trade_id = cur.lastrowid
                fragment_pending = _stage_sim_trade_fragment_availability(conn, fragment_trade_id)
        else:
            existing = conn.execute(f"""
            SELECT {_TRADE_DEDUP_PAYLOAD_COLUMNS},id FROM trades
             WHERE bot_name = ?
               AND symbol = ?
               AND buy_time = ?
               AND sell_time = ?
               AND COALESCE(is_partial, 0) = ?
               AND COALESCE(is_futures, 0) = ?
               AND COALESCE(exchange_order_id, '') = COALESCE(?, '')
               AND COALESCE(entry_id, '') = COALESCE(?, '')
             LIMIT 1
            """, (
                bot_name, symbol, buy_time, sell_time,
                is_partial_db,
                is_futures_db,
                str(exchange_order_id) if exchange_order_id is not None else None,
                entry_id,
            )).fetchone()
            matches = _trade_dedup_payload_matches(existing[:-1] if existing else None, dedup_payload)
            matches = matches and _spot_acquisition_record_matches_db(conn,existing[-1],spot_record_json)
            if matches and bot_name == "CROSS":
                matches = _cross_terminal_close_matches_db(conn, existing[-1], cross_record_json)
            spot_record_trade_id = existing[-1] if existing else None
            if not matches:
                conn.rollback()
                _log_trade_dedup_conflict(bot_name, symbol, is_partial)
                return False
            if fragment_eligible:
                fragment_trade_id = existing[-1]
        accounting_recovery_read_prepared = None
        if not inserted:
            try:
                from trading.original_persistence_receipts import prepare_accounting_recovery_read
                accounting_recovery_read_prepared = prepare_accounting_recovery_read(
                    conn, existing[-1], existing[:-1], dedup_payload, 'insert_ignore_recovery')
            except Exception:
                pass
        accounting_commit_prepared = None
        if inserted:
            try:
                from trading.original_persistence_receipts import prepare_accounting_commit
                accounting_commit_prepared = prepare_accounting_commit(conn, cur.lastrowid)
            except Exception:
                # Optional capture must not replace the original accounting
                # result. The transaction guard below still protects against
                # a lost original trade/daily-PnL transaction.
                pass
        if inserted and native_finance_capture_ticket is not None:
            try:
                from trading.native_finance_capture import begin_native_finance_capture_commit
                begin_native_finance_capture_commit(native_finance_capture_ticket)
            except Exception:
                pass
        if not conn.in_transaction:
            raise sqlite3.OperationalError("original trade transaction was lost before commit")
        conn.commit()
        if inserted and native_finance_capture_ticket is not None:
            try:
                from trading.native_finance_capture import acknowledge_native_finance_capture
                acknowledge_native_finance_capture(native_finance_capture_ticket)
            except Exception:
                # The original COMMIT already returned. Missing ACK evidence
                # cannot justify inserting the same financial result again.
                pass
        if accounting_recovery_read_prepared is not None:
            try:
                from trading.original_persistence_receipts import acknowledge_accounting_recovery_read
                acknowledge_accounting_recovery_read(accounting_recovery_read_prepared)
            except Exception:
                pass
        if inserted and accounting_commit_prepared is not None:
            try:
                from trading.original_persistence_receipts import acknowledge_accounting_commit
                acknowledge_accounting_commit(accounting_commit_prepared)
            except Exception:
                # The trade has committed. Missing capture/clock evidence is
                # unknown, never permission to book this accounting twice.
                pass
        if fragment_eligible and fragment_trade_id is not None:
            _finish_sim_trade_fragment_availability(
                conn, fragment_trade_id, fragment_pending, recovery=not inserted)
        if cross_record_json is not None and not _cross_terminal_close_matches_db(
                conn, spot_record_trade_id, cross_record_json):
            return False
        return _spot_acquisition_committed_readback_db(conn,spot_record_trade_id,spot_record_json)
    except sqlite3.IntegrityError:
        try:
            conn.rollback()
        except Exception:
            pass
        return False

    except Exception as e:
        try:
            from core.logger import log_struct, log_event
            log_event(f"[DB] save_trade_db error for {symbol}: {e}", "WARN")
            log_struct("db_save_trade_error", bot_name=bot_name,
                       symbol=symbol, reason=reason, error=str(e))
        except Exception:
            print(f"[DB] save_trade_db error for {symbol}: {e}", flush=True)
        try:
            conn.rollback()
        except Exception:
            pass
        return False
    except BaseException as native_finance_primary_error:
        # Interrupted pre-COMMIT work must not remain pending on the shared
        # thread-local connection. After COMMIT rollback is harmless; the
        # original interruption still propagates and no old ACK is minted.
        if not _rollback_transaction_preserving(
                conn, native_finance_primary_error, 'interrupted trade'):
            if getattr(_conn_local, 'conn', None) is conn:
                _conn_local.conn = None
            _close_failed_connection_init(conn, _retired_conn_local,
                                          native_finance_primary_error)
        raise
    finally:
        if native_finance_capture_ticket is not None:
            # Cleanup must not replace an original error or an acknowledged
            # financial result. A deferred ticket is retried by its session.
            import sys
            native_finance_primary_error = sys.exception()
            try:
                from trading.native_finance_capture import release_native_finance_capture
                release_native_finance_capture(native_finance_capture_ticket)
            except BaseException as cleanup_error:
                if native_finance_primary_error is not None:
                    native_finance_primary_error.add_note(
                        'Native finance capture release: '+type(cleanup_error).__name__)
                elif not isinstance(cleanup_error, Exception):
                    raise


def _candidate_symbol_matches_db(candidate_symbol, evidence_symbol) -> bool:
    if not isinstance(candidate_symbol, str) or not isinstance(evidence_symbol, str):
        return False
    candidate = candidate_symbol.strip().casefold()
    evidence = evidence_symbol.strip().casefold()
    if not candidate or not evidence:
        return False
    if candidate == evidence:
        return True
    candidate_base = candidate.partition("/")[0]
    evidence_base = evidence.partition("/")[0]
    return candidate_base == evidence_base and (
        "/" not in candidate or "/" not in evidence
    )


def _candidate_scope_matches_db(
    candidate_bot,
    candidate_mode,
    candidate_symbol,
    evidence_bot,
    evidence_mode,
    evidence_symbol,
) -> bool:
    return (
        candidate_bot == evidence_bot
        and candidate_mode == evidence_mode
        and _candidate_symbol_matches_db(candidate_symbol, evidence_symbol)
    )


_ENTRY_LIFECYCLE_STAGES = frozenset({
    "candidate", "order_attempt", "order_unknown", "opened", "blocked",
    "aborted", "order_failed", "state_failed",
})


def _candidate_regime_snapshot_db(
    conn: sqlite3.Connection,
    candidate_time: str,
) -> tuple[str, str, str | None, str | None, float | None,
           float | None, int | None, str]:
    """Return one immutable causal regime-capture outcome.

    The selection and Candidate insert run in the same write transaction.  A
    duplicate timestamp is accepted only when every producer recorded the
    exact same complete payload.  Missing, stale, conflicting or malformed
    evidence is persisted explicitly and never coerced to ``NEUTRAL``.
    """
    _, candidate_at = _trade_timestamp_db(candidate_time, "candidate_time")
    rows = conn.execute(
        """SELECT timestamp,regime,btc_24h,btc_7d,fear_greed
             FROM market_regime
            WHERE regime <> 'CACHED_FG'
              AND timestamp = (
                  SELECT MAX(timestamp) FROM market_regime
                   WHERE regime <> 'CACHED_FG' AND timestamp <= ?
              )
            ORDER BY id""",
        (candidate_time,),
    ).fetchall()
    if not rows:
        return (
            "MISSING", "no_prior_regime", None, None, None, None, None,
            "market_regime_snapshot",
        )
    normalized: set[tuple[str, str, float, float, int]] = set()
    for row in rows:
        try:
            observed_at, observed = _trade_timestamp_db(
                row["timestamp"], "market_regime.timestamp"
            )
            regime = _required_text_db(
                row["regime"], "market_regime.regime", max_length=16
            ).upper()
            if regime not in {"BULL", "BEAR", "NEUTRAL"}:
                raise ValueError("market_regime.regime is invalid")
            btc_24h = _required_finite_float_db(
                row["btc_24h"], "market_regime.btc_24h"
            )
            btc_7d = _required_finite_float_db(
                row["btc_7d"], "market_regime.btc_7d"
            )
            fear_greed = _optional_fear_greed_db(row["fear_greed"])
            age = (candidate_at - observed).total_seconds()
            if fear_greed is None or age < 0.0:
                raise ValueError("market regime payload is invalid")
            if age > MARKET_REGIME_EVIDENCE_MAX_AGE_SECONDS:
                return (
                    "STALE", "prior_regime_stale", None, None, None, None,
                    None, "market_regime_snapshot",
                )
            normalized.add((
                regime,
                observed_at,
                btc_24h,
                btc_7d,
                fear_greed,
            ))
        except (TypeError, ValueError, OverflowError):
            return (
                "INVALID", "prior_regime_invalid", None, None, None, None,
                None, "market_regime_snapshot",
            )
    if len(normalized) != 1:
        return (
            "INVALID", "prior_regime_ambiguous", None, None, None, None,
            None, "market_regime_snapshot",
        )
    return ("CAPTURED", "", *next(iter(normalized)), "market_regime_snapshot")


def _close_live_futures_telemetry_connection(connection, primary):
    failures = []
    try:
        if connection.in_transaction:
            rollback_sqlite_without_wait(connection)
    except BaseException as error:
        failures.append(error)
    _retired_tight_conn_local.conn = connection
    try:
        connection.close()
    except BaseException as error:
        failures.append(error)
    else:
        _retired_tight_conn_local.conn = None
    for error in failures:
        if primary is not None:
            primary.add_note("bounded telemetry cleanup: " + type(error).__name__)
        elif not isinstance(error, Exception):
            raise error


def _open_live_futures_telemetry_connection(deadline):
    remaining_sqlite_timeout(deadline)
    if not _INIT_DB_DONE:
        raise TimeoutError("bounded LIVE FUTURES telemetry requires initialized storage")
    _drain_retired_core_connection(_retired_tight_conn_local, deadline=deadline)
    connection = open_sqlite_rw(DB_PATH, deadline=deadline, retry_busy=True)
    try:
        connection.row_factory = sqlite3.Row
        cursor = execute_sqlite_before_deadline(connection, deadline, "PRAGMA foreign_keys=ON")
        cursor.close()
        connection.set_progress_handler(lambda: int(_time.monotonic() >= deadline), 1000)
        return connection
    except BaseException as error:
        _close_live_futures_telemetry_connection(connection, error)
        raise


def _begin_live_futures_telemetry_write(connection, deadline):
    retry_sqlite_busy_before_deadline(
        connection, deadline, lambda: connection.execute("BEGIN IMMEDIATE").close(),
        in_transaction=False,
    )


def _commit_live_futures_telemetry_write(connection, deadline):
    retry_sqlite_busy_before_deadline(
        connection, deadline, connection.commit, in_transaction=True,
        check_completion_deadline=False,
    )


def save_expectancy_candidate(
    *,
    entry_id: str,
    bot_name: str,
    symbol: str,
    mode: str,
    candidate_time: str,
    schema_version: int,
    features: dict,
    feature_snapshot: dict | None = None,
    direction: str | None = None,
    quality_decision: dict | None = None,
    feature_fact_context: dict | None = None,
    feature_receipt_out: dict | None = None,
    deadline_monotonic: float | None = None,
) -> bool:
    """Persist an immutable entry vector and optional feature snapshot atomically."""
    if type(feature_receipt_out) is dict:
        feature_receipt_out.clear()
    try:
        normalized_entry_id = _causal_entry_id_db(entry_id, required=True)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in _CANONICAL_BOTS:
            raise ValueError("bot_name is unknown")
        normalized_symbol = _required_text_db(
            symbol, "symbol", max_length=64
        )
        normalized_mode = _required_text_db(
            mode, "mode", max_length=8
        ).upper()
        if normalized_mode not in {"LIVE", "SIM"}:
            raise ValueError("mode is unknown")
        normalized_time, _ = _trade_timestamp_db(
            candidate_time, "candidate_time"
        )
        normalized_schema = _positive_integer_db(
            schema_version, "schema_version"
        )
        normalized_direction = None
        if direction is not None:
            normalized_direction = _required_text_db(
                direction, "direction", max_length=8
            ).upper()
            if normalized_direction not in {"LONG", "SHORT"}:
                raise ValueError("direction is unknown")
        normalized_decision = None
        if quality_decision is not None:
            if not isinstance(quality_decision, dict):
                raise ValueError("quality_decision must be a dictionary")
            decision_score = _required_finite_float_db(
                quality_decision.get("score"),
                "quality_decision.score",
                minimum=0.0,
                maximum=100.0,
            )
            decision_minimum = _required_finite_float_db(
                quality_decision.get("minimum_score"),
                "quality_decision.minimum_score",
                minimum=0.0,
                maximum=100.0,
            )
            decision_label = _required_text_db(
                quality_decision.get("label"),
                "quality_decision.label",
                max_length=32,
            ).upper()
            raw_reasons = quality_decision.get("reasons")
            if not isinstance(raw_reasons, (list, tuple)) or len(raw_reasons) > 32:
                raise ValueError("quality_decision.reasons is invalid")
            decision_reasons = []
            for raw_reason in raw_reasons:
                reason_value = _required_text_db(
                    raw_reason, "quality_decision.reason", max_length=64
                )
                if reason_value not in decision_reasons:
                    decision_reasons.append(reason_value)
            decision_block = quality_decision.get("would_block")
            if not isinstance(decision_block, bool):
                raise ValueError("quality_decision.would_block must be boolean")
            normalized_decision = (
                decision_score,
                decision_minimum,
                decision_label,
                json.dumps(
                    decision_reasons,
                    separators=(",", ":"),
                    ensure_ascii=True,
                ),
                int(decision_block),
            )
    except (TypeError, ValueError, OverflowError):
        return False
    if not isinstance(features, dict):
        return False
    feature_score = features.get("score")
    if feature_score is not None and (
        isinstance(feature_score, bool)
        or not isinstance(feature_score, (int, float))
        or not math.isfinite(float(feature_score))
        or not 0.0 <= float(feature_score) <= 100.0
    ):
        return False
    try:
        encoded_features = json.dumps(
            features, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
        encoded_snapshot = (
            json.dumps(
                feature_snapshot,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            if isinstance(feature_snapshot, dict)
            else None
        )
    except (TypeError, ValueError, OverflowError):
        return False
    if normalized_decision is not None:
        feature_score = features.get("score")
        if (
            isinstance(feature_score, bool)
            or not isinstance(feature_score, (int, float))
            or not math.isfinite(float(feature_score))
            or float(feature_score) != normalized_decision[0]
        ):
            return False
    if feature_snapshot is not None and encoded_snapshot is None:
        return False
    bounded = deadline_monotonic is not None
    if bounded:
        if (normalized_bot, normalized_mode) != ("FUTURES", "LIVE") or feature_fact_context is not None:
            raise ValueError("bounded candidate write requires original LIVE FUTURES telemetry")
        try:
            conn = _open_live_futures_telemetry_connection(deadline_monotonic)
        except (sqlite3.Error, TimeoutError):
            return False
    else:
        if not _INIT_DB_DONE:
            init_db()
        conn = get_connection()
    values = (
        normalized_entry_id,
        normalized_bot,
        normalized_symbol,
        normalized_mode,
        normalized_time,
        normalized_schema,
        encoded_features,
    )
    feature_fact = feature_pending = None
    if feature_fact_context is not None:
        try:
            from trading.candidate_feature_evidence import build_feature_fact
            feature_fact = build_feature_fact(entry_id=normalized_entry_id, context=feature_fact_context,
                candidate_time=normalized_time, feature_schema_version=normalized_schema, features=features)
            context = feature_fact["context"]
            if (context["bot_name"], context["mode"], context["symbol"], context["direction"]) != (
                    normalized_bot, normalized_mode, normalized_symbol, normalized_direction):
                feature_fact = None
        except Exception:
            feature_fact = None
    # Optional genuine CROSS observer; the original sink owns its transaction.
    import sys
    cross_candidate_module = sys.modules.get('trading.original_cross_runtime_capture')
    cross_candidate_ticket = None
    try:
        if not bounded and callable(getattr(cross_candidate_module, 'prepare_original_cross_candidate_commit', None)):
            cross_candidate_ticket = cross_candidate_module.prepare_original_cross_candidate_commit(conn)
    except Exception:
        pass
    try:
        if bounded:
            _begin_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.execute("BEGIN IMMEDIATE")
        child_scopes = conn.execute(
            """SELECT DISTINCT bot_name, mode, symbol
                 FROM candidate_microstructure WHERE entry_id=?""",
            (normalized_entry_id,),
        ).fetchall()
        if any(
            not _candidate_scope_matches_db(
                normalized_bot,
                normalized_mode,
                normalized_symbol,
                child["bot_name"],
                child["mode"],
                child["symbol"],
            )
            for child in child_scopes
        ):
            conn.rollback()
            return False
        native_cross_candidate_sql_params = (*values, _utcnow_str())
        cursor = conn.execute(
            """INSERT INTO expectancy_candidates
               (entry_id, bot_name, symbol, mode, candidate_time,
                schema_version, features_json, created_at)
               VALUES (?,?,?,?,?,?,?,?)
               ON CONFLICT(entry_id) DO NOTHING""",
            native_cross_candidate_sql_params,
        )
        inserted_candidate = cursor.rowcount != 0
        if cursor.rowcount == 0:
            existing = conn.execute(
                """SELECT entry_id, bot_name, symbol, mode, candidate_time,
                          schema_version, features_json
                     FROM expectancy_candidates WHERE entry_id=?""",
                (normalized_entry_id,),
            ).fetchone()
            if existing is None or tuple(existing) != values:
                conn.rollback()
                return False
        if normalized_direction is not None:
            direction_cursor = conn.execute(
                """INSERT INTO expectancy_candidate_context
                   (entry_id, direction, created_at) VALUES (?,?,?)
                   ON CONFLICT(entry_id) DO NOTHING""",
                (
                    normalized_entry_id,
                    normalized_direction,
                    _utcnow_str(),
                ),
            )
            if direction_cursor.rowcount == 0:
                existing_direction = conn.execute(
                    """SELECT direction FROM expectancy_candidate_context
                         WHERE entry_id=?""",
                    (normalized_entry_id,),
                ).fetchone()
                if (
                    existing_direction is None
                    or existing_direction["direction"] != normalized_direction
                ):
                    conn.rollback()
                    return False
        if inserted_candidate:
            regime_snapshot = _candidate_regime_snapshot_db(
                conn, normalized_time
            )
            conn.execute(
                """INSERT INTO expectancy_candidate_regime_context
                   (entry_id,evidence_state,reason,regime,observed_at,btc_24h,
                    btc_7d,fear_greed,source,created_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    normalized_entry_id,
                    *regime_snapshot,
                    _utcnow_str(),
                ),
            )
        if normalized_decision is not None:
            decision_values = (
                normalized_entry_id,
                *normalized_decision,
            )
            decision_cursor = conn.execute(
                """INSERT INTO expectancy_candidate_decisions
                   (entry_id, score, minimum_score, label, reasons_json,
                    would_block, created_at)
                   VALUES (?,?,?,?,?,?,?)
                   ON CONFLICT(entry_id) DO NOTHING""",
                (*decision_values, _utcnow_str()),
            )
            if decision_cursor.rowcount == 0:
                existing_decision = conn.execute(
                    """SELECT entry_id, score, minimum_score, label,
                              reasons_json, would_block
                         FROM expectancy_candidate_decisions
                        WHERE entry_id=?""",
                    (normalized_entry_id,),
                ).fetchone()
                if (
                    existing_decision is None
                    or tuple(existing_decision) != decision_values
                ):
                    conn.rollback()
                    return False
        lifecycle_values = (
            normalized_entry_id,
            "candidate",
            normalized_bot,
            normalized_mode,
            normalized_symbol,
            "",
            normalized_time,
        )
        lifecycle_cursor = conn.execute(
            """INSERT INTO entry_lifecycle_events
               (entry_id, stage, bot_name, mode, symbol, reason, observed_at)
               VALUES (?,?,?,?,?,?,?)
               ON CONFLICT(entry_id, stage) DO NOTHING""",
            lifecycle_values,
        )
        if lifecycle_cursor.rowcount == 0:
            lifecycle_existing = conn.execute(
                """SELECT entry_id, stage, bot_name, mode, symbol, reason,
                          observed_at
                     FROM entry_lifecycle_events
                    WHERE entry_id=? AND stage='candidate'""",
                (normalized_entry_id,),
            ).fetchone()
            if (
                lifecycle_existing is None
                or tuple(lifecycle_existing) != lifecycle_values
            ):
                conn.rollback()
                return False
        if encoded_snapshot is not None:
            snapshot_values = (
                normalized_entry_id,
                "candidate_features",
                normalized_bot,
                normalized_mode,
                normalized_symbol,
                normalized_time,
                "strategy_candidate",
                "not_applicable_strategy_features",
                encoded_snapshot,
            )
            snapshot_cursor = conn.execute(
                """INSERT INTO candidate_microstructure
                   (entry_id, stage, bot_name, mode, symbol, measured_at,
                    source, sequence_status, payload_json)
                   VALUES (?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(entry_id, stage) DO NOTHING""",
                snapshot_values,
            )
            if snapshot_cursor.rowcount == 0:
                snapshot_existing = conn.execute(
                    """SELECT entry_id, stage, bot_name, mode, symbol,
                              measured_at, source, sequence_status, payload_json
                         FROM candidate_microstructure
                        WHERE entry_id=? AND stage='candidate_features'""",
                    (normalized_entry_id,),
                ).fetchone()
                if (
                    snapshot_existing is None
                    or tuple(snapshot_existing) != snapshot_values
                ):
                    conn.rollback()
                    return False
        if inserted_candidate and feature_fact is not None:
            feature_pending = _stage_candidate_feature_availability(conn, feature_fact)
        if not conn.in_transaction:
            raise sqlite3.OperationalError("original candidate transaction was lost before commit")
        try:
            if cross_candidate_ticket is not None:
                cross_candidate_module.begin_original_cross_candidate_commit(cross_candidate_ticket)
        except Exception:
            pass
        if bounded:
            _commit_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.commit()
        try:
            if cross_candidate_ticket is not None:
                cross_candidate_module.acknowledge_original_cross_candidate_commit(cross_candidate_ticket)
        except Exception:
            pass
        if feature_fact is not None:
            try:
                _finish_candidate_feature_availability(conn, normalized_entry_id, feature_pending)
                if type(feature_receipt_out) is dict:
                    from trading.candidate_feature_evidence import feature_fact_sha256
                    receipt = get_candidate_feature_receipt(entry_id=normalized_entry_id,
                        expected_fact_sha256=feature_fact_sha256(feature_fact), context=feature_fact["context"])
                    if receipt is not None:
                        feature_receipt_out["receipt"] = receipt
            except Exception:
                if type(feature_receipt_out) is dict:
                    feature_receipt_out.clear()
        return True
    except sqlite3.Error as candidate_sql_error:
        if bounded:
            return False
        try:
            conn.rollback()
        except BaseException as rollback_error:
            # Failed optional telemetry must not leave its transaction on the
            # cached handle later used by mandatory state/claim operations.
            if getattr(_conn_local, 'conn', None) is conn:
                _conn_local.conn = None
            _retired_conn_local.conn = conn
            cleanup_control = rollback_error if not isinstance(rollback_error, Exception) else None
            try:
                conn.close()
            except BaseException as close_error:
                if cleanup_control is None and not isinstance(close_error, Exception):
                    cleanup_control = close_error
                elif cleanup_control is not None:
                    try:
                        cleanup_control.add_note('Candidate retired close: '+type(close_error).__name__)
                    except BaseException:
                        pass
            else:
                if getattr(_retired_conn_local, 'conn', None) is conn:
                    _retired_conn_local.conn = None
            if cleanup_control is not None:
                try:
                    cleanup_control.add_note('Original candidate SQL failure: '+type(candidate_sql_error).__name__)
                except BaseException:
                    pass
                raise cleanup_control
        return False
    except BaseException as candidate_primary_error:
        if bounded:
            if isinstance(candidate_primary_error, TimeoutError):
                return False
            raise
        # This sink owns BEGIN IMMEDIATE. An interrupted write must not leak
        # into the next user of its cached connection; a completed COMMIT is
        # still durable and rollback cannot turn it into an uncommitted write.
        if not _rollback_transaction_preserving(
                conn, candidate_primary_error, 'interrupted candidate'):
            if getattr(_conn_local, 'conn', None) is conn:
                _conn_local.conn = None
            _close_failed_connection_init(conn, _retired_conn_local,
                                          candidate_primary_error)
        raise
    finally:
        if bounded:
            _close_live_futures_telemetry_connection(conn, sys.exception())
        if cross_candidate_ticket is not None:
            primary = sys.exception()
            try:
                cross_candidate_module.release_original_cross_candidate_commit(
                    cross_candidate_ticket, primary=primary)
            except Exception:
                pass
            except BaseException as cleanup:
                if primary is None:
                    raise
                primary.add_note('Candidate observer cleanup: '+type(cleanup).__name__)



def save_entry_lifecycle_stage(
    *,
    entry_id: str,
    bot_name: str,
    symbol: str,
    mode: str,
    stage: str,
    reason: str,
    observed_at: str,
) -> bool:
    """Persist one bounded, immutable lifecycle stage for a known candidate."""
    try:
        normalized_entry_id = _causal_entry_id_db(entry_id, required=True)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in _CANONICAL_BOTS:
            raise ValueError("bot_name is unknown")
        normalized_symbol = _required_text_db(symbol, "symbol", max_length=64)
        normalized_mode = _required_text_db(mode, "mode", max_length=8).upper()
        if normalized_mode not in {"LIVE", "SIM"}:
            raise ValueError("mode is unknown")
        normalized_stage = _required_text_db(stage, "stage", max_length=48).lower()
        if normalized_stage not in _ENTRY_LIFECYCLE_STAGES:
            raise ValueError("stage is unknown")
        if not isinstance(reason, str):
            raise ValueError("reason must be text")
        normalized_reason = reason.strip()[:256]
        normalized_time, _ = _trade_timestamp_db(observed_at, "observed_at")
    except (TypeError, ValueError, OverflowError):
        return False
    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    candidate = conn.execute(
        """SELECT bot_name, mode, symbol FROM expectancy_candidates
            WHERE entry_id=?""",
        (normalized_entry_id,),
    ).fetchone()
    if candidate is None or not _candidate_scope_matches_db(
        candidate["bot_name"],
        candidate["mode"],
        candidate["symbol"],
        normalized_bot,
        normalized_mode,
        normalized_symbol,
    ):
        return False
    values = (
        normalized_entry_id,
        normalized_stage,
        normalized_bot,
        normalized_mode,
        normalized_symbol,
        normalized_reason,
        normalized_time,
    )
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidate = conn.execute(
            """SELECT bot_name, mode, symbol FROM expectancy_candidates
                WHERE entry_id=?""",
            (normalized_entry_id,),
        ).fetchone()
        if candidate is None or not _candidate_scope_matches_db(
            candidate["bot_name"],
            candidate["mode"],
            candidate["symbol"],
            normalized_bot,
            normalized_mode,
            normalized_symbol,
        ):
            conn.rollback()
            return False
        cursor = conn.execute(
            """INSERT INTO entry_lifecycle_events
               (entry_id, stage, bot_name, mode, symbol, reason, observed_at)
               VALUES (?,?,?,?,?,?,?)
               ON CONFLICT(entry_id, stage) DO NOTHING""",
            values,
        )
        if cursor.rowcount > 0:
            conn.commit()
            return True
        existing = conn.execute(
            """SELECT entry_id, stage, bot_name, mode, symbol, reason
                 FROM entry_lifecycle_events
                WHERE entry_id=? AND stage=?""",
            (normalized_entry_id, normalized_stage),
        ).fetchone()
        matches = existing is not None and tuple(existing) == values[:6]
        conn.commit()
        return matches
    except sqlite3.Error:
        try:
            conn.rollback()
        except Exception:
            pass
        return False


_INTERRUPTED_FUTURES_CANDIDATE_BATCH_LIMIT = 256


def _candidate_base_set_db(values, field_name: str) -> frozenset[str]:
    """Validate a caller-owned position snapshot without accepting partial data."""
    if not isinstance(values, (set, frozenset)):
        raise ValueError(f"{field_name} must be a set")
    normalized = set()
    for value in values:
        text = _required_text_db(value, field_name, max_length=64)
        base = _base_symbol(text)
        if not base:
            raise ValueError(f"{field_name} contains an invalid symbol")
        normalized.add(base)
    return frozenset(normalized)


def finalize_interrupted_futures_candidates(
    *,
    bot_name: str,
    startup_cutoff: str,
    local_bases,
    exchange_open_bases,
    exchange_ambiguous_bases,
    exchange_snapshot_complete: bool,
) -> tuple[str, ...] | None:
    """Finalize provably pre-order LIVE candidates left by an earlier process.

    The exchange position snapshot is supplied by startup reconciliation so this
    recovery path performs no venue I/O.  ``None`` means the evidence set was
    invalid/unavailable; an empty tuple is a complete quorum with no eligible
    candidate.  Every positive local evidence layer keeps the candidate open.
    """
    try:
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in {"FUTURES", "CROSS", "FUTREND"}:
            raise ValueError("bot_name is not a futures bot")
        normalized_cutoff, _ = _trade_timestamp_db(
            startup_cutoff, "startup_cutoff"
        )
        if type(exchange_snapshot_complete) is not bool:
            raise ValueError("exchange_snapshot_complete must be boolean")
        if not exchange_snapshot_complete:
            return None
        normalized_local = _candidate_base_set_db(local_bases, "local_bases")
        normalized_exchange = _candidate_base_set_db(
            exchange_open_bases, "exchange_open_bases"
        )
        normalized_ambiguous = _candidate_base_set_db(
            exchange_ambiguous_bases, "exchange_ambiguous_bases"
        )
    except (TypeError, ValueError, OverflowError):
        return None

    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidates = conn.execute(
            """SELECT candidate.entry_id, candidate.symbol
                 FROM expectancy_candidates AS candidate
                WHERE candidate.bot_name=?
                  AND candidate.mode='LIVE'
                  AND candidate.candidate_time<?
                  AND NOT EXISTS (
                      SELECT 1
                        FROM entry_lifecycle_events AS lifecycle
                       WHERE lifecycle.entry_id=candidate.entry_id
                         AND lifecycle.stage<>'candidate'
                  )
                ORDER BY candidate.candidate_time, candidate.entry_id
                LIMIT ?""",
            (
                normalized_bot,
                normalized_cutoff,
                _INTERRUPTED_FUTURES_CANDIDATE_BATCH_LIMIT,
            ),
        ).fetchall()
        claim_rows = conn.execute(
            """SELECT bot_name, symbol, position_type, extra_json
                 FROM bot_open_positions
                WHERE UPPER(TRIM(COALESCE(state, '')))
                      NOT IN ('CLOSED', 'FLAT')"""
        ).fetchall()
        finalized = []
        for candidate in candidates:
            entry_id = str(candidate["entry_id"] or "").strip()
            base = _base_symbol(candidate["symbol"])
            if not entry_id or not base:
                continue
            if (
                base in normalized_local
                or base in normalized_exchange
                or base in normalized_ambiguous
            ):
                continue
            if conn.execute(
                "SELECT 1 FROM order_intents WHERE intent_id=? LIMIT 1",
                (entry_id,),
            ).fetchone() is not None:
                continue
            if conn.execute(
                "SELECT 1 FROM trades WHERE entry_id=? LIMIT 1", (entry_id,)
            ).fetchone() is not None:
                continue
            if conn.execute(
                "SELECT 1 FROM portfolio_reservations WHERE intent_id=? LIMIT 1",
                (entry_id,),
            ).fetchone() is not None:
                continue

            claimed = False
            for claim in claim_rows:
                if not _is_futures_ptype(claim["position_type"]):
                    continue
                claim_base = _base_symbol(claim["symbol"])
                if claim_base == base:
                    claimed = True
                    break
                extra = _strict_claim_extra_object(claim["extra_json"])
                if extra is None:
                    # Ambiguous ownership metadata must keep the lifecycle
                    # candidate alive for a later/manual consistency repair.
                    claimed = True
                    break
                if (
                    str(extra.get("entry_id") or "").strip() == entry_id
                ):
                    claimed = True
                    break
            if claimed:
                continue

            cursor = conn.execute(
                """INSERT INTO entry_lifecycle_events
                   (entry_id, stage, bot_name, mode, symbol, reason, observed_at)
                   SELECT entry_id, 'aborted', bot_name, mode, symbol,
                          'restart_before_order_io', ?
                     FROM expectancy_candidates
                    WHERE entry_id=? AND bot_name=? AND mode='LIVE'
                      AND NOT EXISTS (
                          SELECT 1 FROM entry_lifecycle_events
                           WHERE entry_id=? AND stage<>'candidate'
                      )
                   ON CONFLICT(entry_id, stage) DO NOTHING""",
                (
                    normalized_cutoff,
                    entry_id,
                    normalized_bot,
                    entry_id,
                ),
            )
            if cursor.rowcount > 0:
                finalized.append(entry_id)
        conn.commit()
        return tuple(finalized)
    except sqlite3.Error:
        try:
            conn.rollback()
        except Exception:
            pass
        return None


def save_candidate_microstructure(
    *,
    entry_id: str,
    bot_name: str,
    mode: str,
    symbol: str,
    stage: str,
    measured_at: str,
    source: str,
    sequence_status: str,
    payload: dict,
) -> bool:
    """Persist one immutable causal snapshot stage, idempotently."""
    try:
        normalized_entry_id = _causal_entry_id_db(entry_id, required=True)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in _CANONICAL_BOTS:
            raise ValueError("bot_name is unknown")
        normalized_mode = _required_text_db(mode, "mode", max_length=8).upper()
        if normalized_mode not in {"LIVE", "SIM"}:
            raise ValueError("mode is unknown")
        normalized_symbol = _required_text_db(symbol, "symbol", max_length=64)
        normalized_stage = _required_text_db(stage, "stage", max_length=64)
        normalized_time, _ = _trade_timestamp_db(measured_at, "measured_at")
        normalized_source = _required_text_db(source, "source", max_length=64)
        normalized_sequence = _required_text_db(
            sequence_status, "sequence_status", max_length=64
        )
        if not isinstance(payload, dict):
            raise ValueError("payload must be a dictionary")
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError, OverflowError):
        return False
    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    values = (
        normalized_entry_id,
        normalized_stage,
        normalized_bot,
        normalized_mode,
        normalized_symbol,
        normalized_time,
        normalized_source,
        normalized_sequence,
        encoded,
    )
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidate = conn.execute(
            """SELECT bot_name, mode, symbol FROM expectancy_candidates
                WHERE entry_id=?""",
            (normalized_entry_id,),
        ).fetchone()
        if candidate is not None and not _candidate_scope_matches_db(
            candidate["bot_name"],
            candidate["mode"],
            candidate["symbol"],
            normalized_bot,
            normalized_mode,
            normalized_symbol,
        ):
            conn.rollback()
            return False
        cursor = conn.execute(
            """INSERT INTO candidate_microstructure
               (entry_id, stage, bot_name, mode, symbol, measured_at, source,
                sequence_status, payload_json)
               VALUES (?,?,?,?,?,?,?,?,?)
               ON CONFLICT(entry_id, stage) DO NOTHING""",
            values,
        )
        if cursor.rowcount > 0:
            conn.commit()
            return True
        existing = conn.execute(
            """SELECT entry_id, stage, bot_name, mode, symbol, measured_at,
                      source, sequence_status, payload_json
                 FROM candidate_microstructure
                WHERE entry_id=? AND stage=?""",
            (normalized_entry_id, normalized_stage),
        ).fetchone()
        matches = existing is not None and tuple(existing) == values
        conn.commit()
        return matches
    except sqlite3.Error:
        try:
            conn.rollback()
        except Exception:
            pass
        return False


def request_venue_capture_priority(
    *,
    symbol: str,
    bot_name: str,
    mode: str,
    reason: str,
    ttl_seconds: int = 21_600,
    max_rows: int = 256,
    deadline_monotonic: float | None = None,
) -> bool:
    """Request bounded recorder priority without changing the trading universe."""
    try:
        normalized_symbol = _required_text_db(symbol, "symbol", max_length=64)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in _CANONICAL_BOTS:
            raise ValueError("bot_name is unknown")
        normalized_mode = _required_text_db(mode, "mode", max_length=8).upper()
        if normalized_mode not in {"LIVE", "SIM"}:
            raise ValueError("mode is unknown")
        normalized_reason = _required_text_db(reason, "reason", max_length=64)
        ttl = _positive_integer_db(ttl_seconds, "ttl_seconds")
        row_limit = _positive_integer_db(max_rows, "max_rows")
        if ttl > 7 * 86_400 or row_limit > 10_000:
            raise ValueError("capture priority bounds are too large")
    except (TypeError, ValueError, OverflowError):
        return False
    bounded = deadline_monotonic is not None
    if bounded and (normalized_bot, normalized_mode) != ("FUTURES", "LIVE"):
        raise ValueError("bounded recorder priority requires original LIVE FUTURES telemetry")
    if not bounded and not _INIT_DB_DONE:
        init_db()
    now = _utcnow()
    requested_at = now.strftime("%Y-%m-%d %H:%M:%S")
    expires_at = (now + timedelta(seconds=ttl)).strftime("%Y-%m-%d %H:%M:%S")
    if bounded:
        try:
            conn = _open_live_futures_telemetry_connection(deadline_monotonic)
        except (sqlite3.Error, TimeoutError):
            return False
    else:
        conn = get_connection()
    try:
        if bounded:
            _begin_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "DELETE FROM venue_capture_priority WHERE expires_at <= ?",
            (requested_at,),
        )
        conn.execute(
            """INSERT INTO venue_capture_priority
               (symbol, bot_name, mode, reason, requested_at, expires_at)
               VALUES (?,?,?,?,?,?)
               ON CONFLICT(symbol) DO UPDATE SET
                   bot_name=excluded.bot_name,
                   mode=excluded.mode,
                   reason=excluded.reason,
                   requested_at=excluded.requested_at,
                   expires_at=excluded.expires_at""",
            (
                normalized_symbol,
                normalized_bot,
                normalized_mode,
                normalized_reason,
                requested_at,
                expires_at,
            ),
        )
        conn.execute(
            """DELETE FROM venue_capture_priority
                WHERE symbol IN (
                    SELECT symbol FROM venue_capture_priority
                    ORDER BY requested_at DESC, symbol DESC
                    LIMIT -1 OFFSET ?
                )""",
            (row_limit,),
        )
        if bounded:
            _commit_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.commit()
        return True
    except sqlite3.Error:
        if bounded:
            return False
        try:
            conn.rollback()
        except Exception:
            pass
        return False
    except TimeoutError:
        if not bounded:
            raise
        return False
    finally:
        if bounded:
            _close_live_futures_telemetry_connection(conn, sys.exception())


def list_venue_capture_priorities(limit: int = 8) -> list[str]:
    """Read open-position then unexpired candidate recorder priorities."""
    try:
        row_limit = max(1, min(50, int(limit)))
    except (TypeError, ValueError, OverflowError):
        row_limit = 8
    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    now_dt = _utcnow()
    now = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    fresh_cutoff = (
        now_dt - timedelta(minutes=30)
    ).strftime("%Y-%m-%d %H:%M:%S")
    future_limit = (
        now_dt + timedelta(minutes=1)
    ).strftime("%Y-%m-%d %H:%M:%S")
    active_rows = conn.execute(
        """SELECT symbol, 0 AS source_order, opened_at AS priority_time
             FROM bot_open_positions
            WHERE UPPER(TRIM(COALESCE(state, '')))
                  NOT IN ('CLOSED', 'FLAT')
            UNION ALL
           SELECT symbol, 1 AS source_order, last_update AS priority_time
             FROM futures_state
            WHERE strftime('%Y-%m-%d %H:%M:%S', julianday(last_update))
                  = last_update
              AND last_update >= ?
              AND last_update <= ?
            ORDER BY source_order, priority_time DESC""",
        (fresh_cutoff, future_limit),
    ).fetchall()
    requested_rows = conn.execute(
        """SELECT symbol FROM venue_capture_priority
            WHERE expires_at > ?
           ORDER BY requested_at DESC, symbol DESC LIMIT ?""",
        (now, row_limit),
    ).fetchall()
    priorities: list[str] = []
    for row in (*active_rows, *requested_rows):
        symbol = str(row["symbol"] or "").strip()
        if symbol and symbol not in priorities:
            priorities.append(symbol)
        if len(priorities) >= row_limit:
            break
    return priorities


def _execute_research_retention_delete_db(conn, statement, parameters=()):
    """Retire availability with the exact official original-fact GC selection.

    Only the three static research tables below own these fact bundles. This
    helper neither broadens their predicates nor treats arbitrary missing facts
    as retention. Both deletes belong to the caller's existing transaction.
    """
    parts = statement.lstrip().split(None, 3)
    if (len(parts) >= 3 and parts[:2] == ["DELETE", "FROM"]
            and parts[2] in {"candidate_microstructure", "sim_execution_tca", "sim_execution_markouts"}):
        if not conn.in_transaction:
            raise RuntimeError("research availability retirement requires a transaction")
        selection = "SELECT entry_id FROM " + parts[2]
        if len(parts) == 4:
            selection += " " + parts[3]
        conn.execute("UPDATE funding_forward_generations SET state='RETIRED', "
                     "retirement_reason='journal_tca_retention' "
                     "WHERE state IN ('PENDING','ACKED') AND retirement_reason IS NULL "
                     "AND entry_id IN (" + selection + ")", parameters)
        conn.execute("DELETE FROM sim_execution_availability WHERE entry_id IN (" + selection + ")",
                     parameters)
        conn.execute("DELETE FROM sim_feature_entry_bindings WHERE entry_id IN (" + selection + ")", parameters)
    return conn.execute(statement, parameters)


def _delete_invalid_markout_histories_db(
    conn,
    *,
    table: str,
    identity_column: str,
) -> int:
    table = _safe_ident(table)
    identity_column = _safe_ident(identity_column)
    cursor = _execute_research_retention_delete_db(
        conn,
        f"""DELETE FROM {table}
            WHERE {identity_column} IN (
                SELECT DISTINCT bad.{identity_column} FROM {table} bad
                 WHERE (
                     bad.status IS NULL
                     OR bad.status NOT IN ('PENDING','COMPLETE','FAILED')
                     OR (
                         bad.status IN ('COMPLETE','FAILED')
                         AND (
                             strftime(
                                 '%Y-%m-%d %H:%M:%S', julianday(bad.due_at)
                             ) IS NULL
                             OR strftime(
                                 '%Y-%m-%d %H:%M:%S', julianday(bad.due_at)
                             ) != bad.due_at
                             OR (
                                 bad.status='COMPLETE'
                                 AND (
                                     strftime(
                                         '%Y-%m-%d %H:%M:%S',
                                         julianday(bad.measured_at)
                                     ) IS NULL
                                     OR strftime(
                                         '%Y-%m-%d %H:%M:%S',
                                         julianday(bad.measured_at)
                                     ) != bad.measured_at
                                 )
                             )
                             OR (
                                 bad.status='FAILED'
                                 AND (
                                     strftime(
                                         '%Y-%m-%d %H:%M:%S',
                                         julianday(bad.failed_at)
                                     ) IS NULL
                                     OR strftime(
                                         '%Y-%m-%d %H:%M:%S',
                                         julianday(bad.failed_at)
                                     ) != bad.failed_at
                                 )
                             )
                         )
                     )
                 )
                   AND NOT EXISTS (
                       SELECT 1 FROM {table} pending
                        WHERE pending.{identity_column}=bad.{identity_column}
                          AND pending.status='PENDING'
                   )
            )"""
    )
    return max(0, cursor.rowcount)


def enforce_research_telemetry_retention(
    *,
    retention_days: int = 180,
    max_expectancy_rows: int = 250_000,
    max_candidate_rows: int = 250_000,
    max_tca_rows: int = 1_000_000,
    max_terminal_markout_rows: int = 1_000_000,
) -> dict[str, int]:
    """Bound valid research telemetry while preserving pending and SIM parents."""
    days = _positive_integer_db(retention_days, "retention_days")
    expectancy_limit = _positive_integer_db(
        max_expectancy_rows, "max_expectancy_rows"
    )
    candidate_limit = _positive_integer_db(
        max_candidate_rows, "max_candidate_rows"
    )
    tca_limit = _positive_integer_db(max_tca_rows, "max_tca_rows")
    markout_limit = _positive_integer_db(
        max_terminal_markout_rows, "max_terminal_markout_rows"
    )
    if days > 3_650 or max(
        expectancy_limit, candidate_limit, tca_limit, markout_limit
    ) > 5_000_000:
        raise ValueError("research retention bounds are too large")
    if not _INIT_DB_DONE:
        init_db()
    cutoff = (_utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    now = _utcnow_str()
    conn = get_connection()
    deleted: dict[str, int] = {}
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM candidate_microstructure
                WHERE entry_id IN (
                    SELECT e.entry_id FROM expectancy_candidates e
                     WHERE (
                         strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(e.candidate_time)
                         ) IS NULL
                         OR strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(e.candidate_time)
                         ) != e.candidate_time
                     )
                       AND NOT EXISTS (
                           SELECT 1 FROM execution_markouts m
                            WHERE m.intent_id=e.entry_id AND m.status='PENDING'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM sim_execution_tca t
                            WHERE t.entry_id=e.entry_id
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM sim_execution_markouts m
                            WHERE m.entry_id=e.entry_id
                       )
                )"""
        )
        deleted["candidate_invalid_parent"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM expectancy_candidates
                 WHERE (
                     strftime(
                         '%Y-%m-%d %H:%M:%S', julianday(candidate_time)
                     ) IS NULL
                     OR strftime(
                         '%Y-%m-%d %H:%M:%S', julianday(candidate_time)
                     ) != candidate_time
                 )
                   AND NOT EXISTS (
                       SELECT 1 FROM execution_markouts m
                        WHERE m.intent_id=expectancy_candidates.entry_id
                          AND m.status='PENDING'
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM sim_execution_tca t
                        WHERE t.entry_id=expectancy_candidates.entry_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM sim_execution_markouts m
                        WHERE m.entry_id=expectancy_candidates.entry_id
                   )"""
        )
        deleted["expectancy_invalid_time"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM candidate_microstructure
                WHERE entry_id IN (
                    SELECT DISTINCT c.entry_id FROM candidate_microstructure c
                     WHERE (
                         strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(c.measured_at)
                         ) IS NULL
                         OR strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(c.measured_at)
                         ) != c.measured_at
                     )
                       AND NOT EXISTS (
                           SELECT 1 FROM execution_markouts m
                            WHERE m.intent_id=c.entry_id AND m.status='PENDING'
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM sim_execution_markouts m
                            WHERE m.entry_id=c.entry_id AND m.status='PENDING'
                       )
                )"""
        )
        deleted["candidate_invalid_time"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM candidate_microstructure
                WHERE entry_id IN (
                    SELECT c.entry_id FROM candidate_microstructure c
                     WHERE NOT EXISTS (
                         SELECT 1 FROM execution_markouts m
                          WHERE m.intent_id=c.entry_id AND m.status='PENDING'
                     )
                       AND NOT EXISTS (
                         SELECT 1 FROM sim_execution_markouts m
                          WHERE m.entry_id=c.entry_id AND m.status='PENDING'
                     )
                    GROUP BY c.entry_id
                   HAVING MAX(c.measured_at) < ?
                )""",
            (cutoff,),
        )
        deleted["candidate_age"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM candidate_microstructure
                WHERE entry_id IN (
                    SELECT c.entry_id FROM candidate_microstructure c
                     WHERE NOT EXISTS (
                         SELECT 1 FROM execution_markouts m
                          WHERE m.intent_id=c.entry_id AND m.status='PENDING'
                     )
                       AND NOT EXISTS (
                         SELECT 1 FROM sim_execution_markouts m
                          WHERE m.entry_id=c.entry_id AND m.status='PENDING'
                     )
                    ORDER BY c.measured_at DESC, c.entry_id DESC, c.stage DESC
                    LIMIT -1 OFFSET ?
                )""",
            (candidate_limit,),
        )
        deleted["candidate_cap"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM execution_tca
                WHERE intent_id IN (
                    SELECT DISTINCT t.intent_id FROM execution_tca t
                     WHERE (
                         strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                         ) IS NULL
                         OR strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                         ) != t.measured_at
                     )
                       AND NOT EXISTS (
                           SELECT 1 FROM execution_markouts m
                            WHERE m.intent_id=t.intent_id AND m.status='PENDING'
                       )
                )"""
        )
        deleted["tca_invalid_time"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM execution_tca
                WHERE intent_id IN (
                    SELECT t.intent_id FROM execution_tca t
                     WHERE NOT EXISTS (
                         SELECT 1 FROM execution_markouts m
                          WHERE m.intent_id=t.intent_id AND m.status='PENDING'
                     )
                    GROUP BY t.intent_id
                   HAVING MAX(t.measured_at) < ?
                )""",
            (cutoff,),
        )
        deleted["tca_age"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM execution_tca
                WHERE intent_id IN (
                    SELECT t.intent_id FROM execution_tca t
                     WHERE NOT EXISTS (
                         SELECT 1 FROM execution_markouts m
                          WHERE m.intent_id=t.intent_id AND m.status='PENDING'
                     )
                    ORDER BY t.measured_at DESC, t.id DESC LIMIT -1 OFFSET ?
                )""",
            (tca_limit,),
        )
        deleted["tca_cap"] = max(0, cursor.rowcount)
        conn.execute(
            """CREATE TEMP TABLE IF NOT EXISTS retention_sim_tca_pruned (
                   entry_id TEXT PRIMARY KEY
               )"""
        )
        conn.execute("DELETE FROM retention_sim_tca_pruned")
        conn.execute(
            """INSERT OR IGNORE INTO retention_sim_tca_pruned(entry_id)
                SELECT DISTINCT t.entry_id FROM sim_execution_tca t
                 WHERE (
                     strftime(
                         '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                     ) IS NULL
                     OR strftime(
                         '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                     ) != t.measured_at
                 )
                   AND NOT EXISTS (
                       SELECT 1 FROM sim_execution_markouts m
                        WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                   )"""
        )
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_tca
                WHERE entry_id IN (
                    SELECT DISTINCT t.entry_id FROM sim_execution_tca t
                     WHERE (
                         strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                         ) IS NULL
                         OR strftime(
                             '%Y-%m-%d %H:%M:%S', julianday(t.measured_at)
                         ) != t.measured_at
                     )
                       AND NOT EXISTS (
                           SELECT 1 FROM sim_execution_markouts m
                            WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                       )
                )"""
        )
        deleted["sim_tca_invalid_time"] = max(0, cursor.rowcount)
        conn.execute(
            """INSERT OR IGNORE INTO retention_sim_tca_pruned(entry_id)
                SELECT t.entry_id FROM sim_execution_tca t
                 WHERE NOT EXISTS (
                     SELECT 1 FROM sim_execution_markouts m
                      WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                 )
                GROUP BY t.entry_id
               HAVING MAX(t.measured_at) < ?""",
            (cutoff,),
        )
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_tca
                WHERE entry_id IN (
                    SELECT t.entry_id FROM sim_execution_tca t
                     WHERE NOT EXISTS (
                         SELECT 1 FROM sim_execution_markouts m
                          WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                     )
                    GROUP BY t.entry_id
                   HAVING MAX(t.measured_at) < ?
                )""",
            (cutoff,),
        )
        deleted["sim_tca_age"] = max(0, cursor.rowcount)
        conn.execute(
            """INSERT OR IGNORE INTO retention_sim_tca_pruned(entry_id)
                SELECT t.entry_id FROM sim_execution_tca t
                 WHERE NOT EXISTS (
                     SELECT 1 FROM sim_execution_markouts m
                      WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                 )
                 ORDER BY t.measured_at DESC, t.id DESC LIMIT -1 OFFSET ?""",
            (tca_limit,),
        )
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_tca
                WHERE entry_id IN (
                    SELECT t.entry_id FROM sim_execution_tca t
                     WHERE NOT EXISTS (
                         SELECT 1 FROM sim_execution_markouts m
                          WHERE m.entry_id=t.entry_id AND m.status='PENDING'
                     )
                    ORDER BY t.measured_at DESC, t.id DESC LIMIT -1 OFFSET ?
                )""",
            (tca_limit,),
        )
        deleted["sim_tca_cap"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_markouts
                WHERE status IN ('COMPLETE','FAILED')
                  AND entry_id IN (SELECT entry_id FROM retention_sim_tca_pruned)
                  AND NOT EXISTS (
                      SELECT 1 FROM sim_execution_markouts pending
                       WHERE pending.entry_id=sim_execution_markouts.entry_id
                         AND pending.status='PENDING'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sim_execution_tca t
                       WHERE t.entry_id=sim_execution_markouts.entry_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM candidate_microstructure micro
                       WHERE micro.entry_id=sim_execution_markouts.entry_id
                         AND micro.stage='arrival_book_unavailable'
                  )"""
        )
        deleted["sim_markout_without_tca"] = max(0, cursor.rowcount)
        conn.execute("DROP TABLE retention_sim_tca_pruned")
        deleted["markout_invalid"] = _delete_invalid_markout_histories_db(
            conn,
            table="execution_markouts",
            identity_column="intent_id",
        )
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM execution_markouts
                WHERE status IN ('COMPLETE','FAILED')
                  AND intent_id IN (
                      SELECT m.intent_id FROM execution_markouts m
                      GROUP BY m.intent_id
                     HAVING SUM(CASE WHEN m.status='PENDING' THEN 1 ELSE 0 END)=0
                        AND MAX(COALESCE(m.measured_at,m.failed_at,m.due_at)) < ?
                  )""",
            (cutoff,),
        )
        deleted["markout_age"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM execution_markouts
                WHERE status IN ('COMPLETE','FAILED')
                  AND intent_id IN (
                    SELECT m.intent_id FROM execution_markouts m
                    WHERE m.status IN ('COMPLETE','FAILED')
                      AND NOT EXISTS (
                          SELECT 1 FROM execution_markouts pending
                           WHERE pending.intent_id=m.intent_id
                             AND pending.status='PENDING'
                      )
                    ORDER BY COALESCE(m.measured_at,m.failed_at,m.due_at) DESC,
                             m.intent_id DESC, m.horizon_seconds DESC
                    LIMIT -1 OFFSET ?
                )""",
            (markout_limit,),
        )
        deleted["markout_cap"] = max(0, cursor.rowcount)
        deleted["sim_markout_invalid"] = _delete_invalid_markout_histories_db(
            conn,
            table="sim_execution_markouts",
            identity_column="entry_id",
        )
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_markouts
                WHERE status IN ('COMPLETE','FAILED')
                  AND entry_id IN (
                      SELECT m.entry_id FROM sim_execution_markouts m
                      GROUP BY m.entry_id
                     HAVING SUM(CASE WHEN m.status='PENDING' THEN 1 ELSE 0 END)=0
                        AND MAX(COALESCE(m.measured_at,m.failed_at,m.due_at)) < ?
                  )""",
            (cutoff,),
        )
        deleted["sim_markout_age"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM sim_execution_markouts
                WHERE status IN ('COMPLETE','FAILED')
                  AND entry_id IN (
                    SELECT m.entry_id FROM sim_execution_markouts m
                    WHERE m.status IN ('COMPLETE','FAILED')
                      AND NOT EXISTS (
                          SELECT 1 FROM sim_execution_markouts pending
                           WHERE pending.entry_id=m.entry_id
                             AND pending.status='PENDING'
                      )
                    ORDER BY COALESCE(m.measured_at,m.failed_at,m.due_at) DESC,
                             m.entry_id DESC, m.horizon_seconds DESC
                    LIMIT -1 OFFSET ?
                )""",
            (markout_limit,),
        )
        deleted["sim_markout_cap"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            "DELETE FROM venue_capture_priority WHERE expires_at <= ?", (now,)
        )
        deleted["priority_expired"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM expectancy_candidates
                WHERE candidate_time < ?
                  AND NOT EXISTS (
                      SELECT 1 FROM execution_markouts m
                       WHERE m.intent_id=expectancy_candidates.entry_id
                         AND m.status='PENDING'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM candidate_microstructure c
                       WHERE c.entry_id=expectancy_candidates.entry_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sim_execution_tca t
                       WHERE t.entry_id=expectancy_candidates.entry_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sim_execution_markouts m
                       WHERE m.entry_id=expectancy_candidates.entry_id
                  )""",
            (cutoff,),
        )
        deleted["expectancy_age"] = max(0, cursor.rowcount)
        cursor = _execute_research_retention_delete_db(
            conn,
            """DELETE FROM expectancy_candidates
                WHERE entry_id IN (
                    SELECT e.entry_id FROM expectancy_candidates e
                     WHERE NOT EXISTS (
                         SELECT 1 FROM execution_markouts m
                          WHERE m.intent_id=e.entry_id AND m.status='PENDING'
                     )
                       AND NOT EXISTS (
                         SELECT 1 FROM candidate_microstructure c
                          WHERE c.entry_id=e.entry_id
                     )
                       AND NOT EXISTS (
                         SELECT 1 FROM sim_execution_tca t
                          WHERE t.entry_id=e.entry_id
                     )
                       AND NOT EXISTS (
                         SELECT 1 FROM sim_execution_markouts m
                          WHERE m.entry_id=e.entry_id
                     )
                    ORDER BY e.candidate_time DESC, e.entry_id DESC
                    LIMIT -1 OFFSET ?
                )""",
            (expectancy_limit,),
        )
        deleted["expectancy_cap"] = max(0, cursor.rowcount)
        conn.commit()
        return deleted
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "research telemetry retention",
        )
        raise


def _trade_position_key(row) -> tuple:
    entry_id = str(row["entry_id"] or "").strip()
    if entry_id:
        return ("entry_id", entry_id)
    return (
        "legacy",
        str(row["symbol"] or ""),
        str(row["buy_time"] or ""),
    )


def _complete_trade_positions_from_snapshot(
    conn,
    bot_name: str,
    *,
    cutoff: str | None = None,
    strict: bool = False,
    terminal_predicate=None,
    terminal_limit: int | None = None,
    deadline_monotonic: float | None = None,
) -> list[dict]:
    """Return complete positions whose terminal close is inside ``cutoff``.

    Modern rows are joined by their authoritative ``entry_id``.  Legacy rows
    use the pre-ID scope.  Every returned position has exactly one terminal
    fragment, consistent scope and chronological, finite cashflows.  Runtime
    callers may skip corrupt history conservatively; safety metrics request
    ``strict=True`` so malformed evidence degrades the diagnosis instead of
    silently improving it.
    """
    if terminal_limit is not None and (
        isinstance(terminal_limit, bool)
        or not isinstance(terminal_limit, int)
        or terminal_limit < 1
    ):
        raise ValueError("terminal_limit must be a positive integer")
    if terminal_limit is not None and terminal_predicate is not None:
        raise ValueError("terminal_limit cannot be combined with terminal_predicate")

    where = "bot_name=? AND COALESCE(is_partial, 0)=0"
    params: list = [bot_name]
    if cutoff is not None:
        where += " AND sell_time >= ?"
        params.append(cutoff)
    terminal_sql = (
        f"SELECT {_TRADE_HISTORY_PUBLIC_COLUMNS} FROM trades WHERE {where} ORDER BY sell_time DESC, id DESC"
    )
    if terminal_limit is not None:
        terminal_sql += " LIMIT ?"
        params.append(terminal_limit)
    terminal_rows = conn.execute(terminal_sql, params).fetchall()
    if terminal_predicate is not None:
        terminal_rows = [
            row for row in terminal_rows if terminal_predicate(row)
        ]
    if not terminal_rows:
        return []

    candidate_keys = set()
    for row in terminal_rows:
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
        candidate_keys.add(_trade_position_key(row))
    entry_ids = sorted(
        key[1] for key in candidate_keys if key[0] == "entry_id"
    )
    legacy_buy_times = sorted(
        {key[2] for key in candidate_keys if key[0] == "legacy"}
    )
    fragments = []
    chunk_size = 400  # stay well below SQLite's common bind-variable limit
    for offset in range(0, len(entry_ids), chunk_size):
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
        chunk = entry_ids[offset:offset + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        fragments.extend(conn.execute(
            f"""SELECT {_TRADE_HISTORY_PUBLIC_COLUMNS} FROM trades
                 WHERE bot_name=? AND TRIM(COALESCE(entry_id, ''))
                       IN ({placeholders})""",
            (bot_name, *chunk),
        ).fetchall())
    for offset in range(0, len(legacy_buy_times), chunk_size):
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
        chunk = legacy_buy_times[offset:offset + chunk_size]
        placeholders = ",".join("?" for _ in chunk)
        fragments.extend(conn.execute(
            f"""SELECT {_TRADE_HISTORY_PUBLIC_COLUMNS} FROM trades
                 WHERE bot_name=? AND TRIM(COALESCE(entry_id, ''))=''
                   AND buy_time IN ({placeholders})""",
            (bot_name, *chunk),
        ).fetchall())

    grouped: dict[tuple, list] = {}
    for row in fragments:
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
        key = _trade_position_key(row)
        if key in candidate_keys:
            grouped.setdefault(key, []).append(row)

    positions: list[tuple[datetime, int, dict]] = []
    for key in candidate_keys:
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
        rows = grouped.get(key, [])

        def reject(reason: str) -> bool:
            if strict:
                raise ValueError(f"invalid trade position {key!r}: {reason}")
            return True

        if not rows:
            reject("fragments unavailable")
            continue
        parsed_rows = []
        scopes = set()
        invalid = False
        for row in rows:
            if deadline_monotonic is not None:
                remaining_sqlite_timeout(deadline_monotonic)
            partial = row["is_partial"]
            if (
                isinstance(partial, bool)
                or not isinstance(partial, int)
                or partial not in (0, 1)
            ):
                invalid = reject("is_partial must be zero or one")
                break
            is_win = row["is_win"]
            if (
                isinstance(is_win, bool)
                or not isinstance(is_win, int)
                or is_win not in (0, 1)
            ):
                invalid = reject("is_win must be zero or one")
                break
            is_futures = row["is_futures"]
            if (
                isinstance(is_futures, bool)
                or not isinstance(is_futures, int)
                or is_futures not in (0, 1)
            ):
                invalid = reject("is_futures must be zero or one")
                break
            is_sim = row["is_sim"]
            if is_sim is not None and (
                isinstance(is_sim, bool)
                or not isinstance(is_sim, int)
                or is_sim not in (0, 1)
            ):
                invalid = reject("is_sim must be null, zero or one")
                break
            try:
                _, buy_dt = _trade_timestamp_db(row["buy_time"], "buy_time")
                _, sell_dt = _trade_timestamp_db(row["sell_time"], "sell_time")
            except ValueError as exc:
                invalid = reject(str(exc))
                break
            if sell_dt < buy_dt:
                invalid = reject("sell_time must not precede buy_time")
                break
            scopes.add((
                str(row["bot_name"] or ""),
                str(row["symbol"] or ""),
                str(row["buy_time"] or ""),
                str(row["entry_id"] or "").strip(),
                row["is_futures"],
                str(row["position_type"] or ""),
                row["is_sim"],
            ))
            parsed_rows.append((sell_dt, int(row["id"]), row, partial))
        if invalid:
            continue
        if len(scopes) != 1:
            reject("fragment scope conflict")
            continue
        terminal_rows_for_position = [
            item for item in parsed_rows if item[3] == 0
        ]
        if len(terminal_rows_for_position) != 1:
            reject("position must contain exactly one terminal fragment")
            continue
        ordered = sorted(parsed_rows, key=lambda item: (item[0], item[1]))
        terminal_item = terminal_rows_for_position[0]
        if ordered[-1][1] != terminal_item[1]:
            reject("terminal fragment is not the last close")
            continue

        try:
            pnls = [
                _required_finite_float_db(item[2]["profit_usdt"], "profit_usdt")
                for item in ordered
            ]
            invested_values = [
                _required_finite_float_db(
                    item[2]["invested_usdt"], "invested_usdt"
                )
                for item in ordered
            ]
            pct_values = [
                _required_finite_float_db(item[2]["profit_pct"], "profit_pct")
                for item in ordered
            ]
            fees = [
                _required_finite_float_db(
                    item[2]["fees_usdt"] if item[2]["fees_usdt"] is not None else 0.0,
                    "fees_usdt",
                )
                for item in ordered
            ]
            funding = [
                _required_finite_float_db(
                    item[2]["funding_paid"]
                    if item[2]["funding_paid"] is not None else 0.0,
                    "funding_paid",
                )
                for item in ordered
            ]
        except ValueError as exc:
            reject(str(exc))
            continue
        if any(value <= 0.0 for value in invested_values):
            reject("invested_usdt must be positive")
            continue
        invested = math.fsum(invested_values)
        pnl = math.fsum(pnls)
        weighted_pct = math.fsum(
            pct * weight for pct, weight in zip(pct_values, invested_values)
        ) / invested
        terminal_dt, terminal_id, terminal_row, _ = terminal_item
        position = dict(terminal_row)
        position.update({
            "profit_usdt": pnl,
            "profit_pct": weighted_pct,
            "invested_usdt": invested,
            "fees_usdt": math.fsum(fees),
            "funding_paid": math.fsum(funding),
            "is_win": (
                int(terminal_row["is_win"])
                if len(ordered) == 1 else int(pnl >= 0.0)
            ),
            "is_partial": 0,
        })
        positions.append((terminal_dt, terminal_id, position))
    if deadline_monotonic is not None:
        remaining_sqlite_timeout(deadline_monotonic)
    positions.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [item[2] for item in positions]


def _complete_trade_positions(
    conn,
    bot_name: str,
    *,
    cutoff: str | None = None,
    strict: bool = False,
    terminal_predicate=None,
) -> list[dict]:
    owns_read_transaction = not conn.in_transaction
    try:
        if owns_read_transaction:
            conn.execute("BEGIN")
        positions = _complete_trade_positions_from_snapshot(
            conn,
            bot_name,
            cutoff=cutoff,
            strict=strict,
            terminal_predicate=terminal_predicate,
        )
        if owns_read_transaction:
            conn.commit()
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "complete trade position snapshot",
            )
        raise
    return positions


def get_recent_trades(bot_name: str, limit: int = 60,
                      days: Optional[int] = None,
                      mode_is_sim=None, *, deadline_monotonic: float | None = None) -> list:
    bot_name = _validated_metrics_bot_for_mode_db(bot_name, mode_is_sim)
    conn = (get_connection() if deadline_monotonic is None else
            _idle_tight_connection(deadline=deadline_monotonic, operation="recent trade history read"))
    cutoff = (
        None
        if days is None
        else (_utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    )
    if deadline_monotonic is None:
        return _complete_trade_positions(conn, bot_name, cutoff=cutoff, strict=False)[:limit]

    def read():
        try:
            conn.execute("BEGIN").close()
            conn.set_progress_handler(lambda: int(_time.monotonic() >= deadline_monotonic), 1000)
            try:
                positions = _complete_trade_positions_from_snapshot(
                    conn, bot_name, cutoff=cutoff, strict=False, deadline_monotonic=deadline_monotonic,
                )
            finally:
                conn.set_progress_handler(None, 0)
            remaining_sqlite_timeout(deadline_monotonic)
            conn.commit()
            return positions[:limit]
        except BaseException as exc:
            try:
                _rollback_api_gate(conn)
            except BaseException as rollback_error:
                try:
                    exc.add_note(f"rollback complete trade position snapshot: {type(rollback_error).__name__}")
                except BaseException:
                    pass
                if isinstance(exc, sqlite3.OperationalError) and getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_BUSY:
                    # A quarantined handle cannot be inspected or retried.
                    raise RuntimeError("complete trade position snapshot rollback failed") from exc
            raise

    return retry_sqlite_busy_before_deadline(conn, deadline_monotonic, read, in_transaction=False)


#  Futures state

def _validated_futures_state_bot_db(bot_name, mode_is_sim) -> str:
    validated_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if validated_bot not in _CANONICAL_BOTS:
        raise ValueError("futures state bot_name is unknown")
    parsed_mode = _coerce_mode_is_sim(mode_is_sim)
    if mode_is_sim is not None and parsed_mode is None:
        raise ValueError("futures state mode must be LIVE or SIM")
    return _metric_bot_for_mode(validated_bot, parsed_mode)


def _live_futures_claim_owns_entry_db(
    conn,
    bot_name: str,
    symbol: str,
    entry_id: str,
) -> bool:
    """Whether exactly one active futures claim owns this entry generation."""
    base = _base_symbol(symbol)
    rows = conn.execute(
        """SELECT extra_json FROM bot_open_positions
             WHERE bot_name=?
               AND UPPER(TRIM(COALESCE(state, '')))
                   NOT IN ('CLOSED', 'FLAT')
               AND UPPER(TRIM(COALESCE(position_type, 'SPOT'))) <> 'SPOT'
               AND (symbol = ?
                    OR symbol LIKE ? ESCAPE '!'
                    OR symbol LIKE ? ESCAPE '!')""",
        (bot_name, *_literal_symbol_match_params(base)),
    ).fetchall()
    if len(rows) != 1:
        return False
    extra = _strict_claim_extra_object(rows[0]["extra_json"])
    if extra is None:
        return False
    try:
        claim_entry_id = _causal_entry_id_db(
            extra.get("entry_id"), required=True
        )
    except (TypeError, ValueError):
        return False
    return claim_entry_id == entry_id


def upsert_futures_state(symbol, bot_name, position_type, entry_price,
                          current_price, leverage, margin_usdt,
                          position_size_usdt, unrealized_pnl, unrealized_pct,
                          liquidation_price, liq_distance_pct, funding_paid,
                          opened_at, mode_is_sim=None, *, entry_id=None) -> bool:
    validated_symbol = _required_text_db(symbol, "symbol", max_length=64)
    namespaced_bot = _validated_futures_state_bot_db(bot_name, mode_is_sim)
    canonical_bot = _canonical_bot_name_db(bot_name)
    parsed_mode = _coerce_mode_is_sim(mode_is_sim)
    normalized_entry_id = _causal_entry_id_db(entry_id, required=False)
    validated_position_type = _required_text_db(
        position_type, "position_type", max_length=5
    ).upper()
    if validated_position_type not in {"LONG", "SHORT"}:
        raise ValueError("futures state position_type must be LONG or SHORT")
    normalized_entry_price = _required_finite_float_db(
        entry_price, "entry_price"
    )
    normalized_current_price = _required_finite_float_db(
        current_price, "current_price"
    )
    normalized_leverage = _required_finite_float_db(leverage, "leverage")
    normalized_margin = _required_finite_float_db(margin_usdt, "margin_usdt")
    normalized_size = _required_finite_float_db(
        position_size_usdt, "position_size_usdt"
    )
    for field_name, number in (
        ("entry_price", normalized_entry_price),
        ("current_price", normalized_current_price),
        ("leverage", normalized_leverage),
        ("margin_usdt", normalized_margin),
        ("position_size_usdt", normalized_size),
    ):
        if number <= 0.0:
            raise ValueError(f"{field_name} must be positive")
    normalized_unrealized_pnl = _required_finite_float_db(
        unrealized_pnl, "unrealized_pnl"
    )
    normalized_unrealized_pct = _required_finite_float_db(
        unrealized_pct, "unrealized_pct"
    )
    normalized_liquidation_price = _required_finite_float_db(
        liquidation_price, "liquidation_price", minimum=0.0
    )
    normalized_liq_distance = _required_finite_float_db(
        liq_distance_pct, "liq_distance_pct"
    )
    # FUTREND LIVE has an explicit unknown funding state; the existing nullable
    # futures_state.funding_paid column must not manufacture numeric zero.
    if canonical_bot == 'FUTREND' and parsed_mode is False and funding_paid is None:
        normalized_funding = None
    else:
        normalized_funding = _required_finite_float_db(funding_paid, "funding_paid")
    normalized_opened_at, _opened_at_dt = _trade_timestamp_db(
        opened_at, "opened_at"
    )
    conn = get_connection()
    now = _utcnow_str()
    try:
        if parsed_mode is not True and normalized_entry_id is not None:
            # Serialize claim validation with claim release/replacement.  A
            # monitor snapshot may outlive its local position; only the claim
            # registry can authoritatively prove that its generation remains
            # LIVE-current at the instant the dashboard row is written.
            conn.execute("BEGIN IMMEDIATE")
            if not _live_futures_claim_owns_entry_db(
                conn,
                canonical_bot,
                validated_symbol,
                normalized_entry_id,
            ):
                conn.commit()
                return False
        conn.execute("""
        INSERT INTO futures_state
            (symbol, bot_name, entry_id, position_type, entry_price, current_price,
             leverage, margin_usdt, position_size_usdt,
             unrealized_pnl, unrealized_pct,
             liquidation_price, liq_distance_pct, funding_paid,
             opened_at, last_update)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(symbol, bot_name) DO UPDATE SET
            entry_id           = excluded.entry_id,
            position_type      = excluded.position_type,
            entry_price        = excluded.entry_price,
            current_price      = excluded.current_price,
            leverage           = excluded.leverage,
            margin_usdt        = excluded.margin_usdt,
            position_size_usdt = excluded.position_size_usdt,
            unrealized_pnl     = excluded.unrealized_pnl,
            unrealized_pct     = excluded.unrealized_pct,
            liquidation_price  = excluded.liquidation_price,
            liq_distance_pct   = excluded.liq_distance_pct,
            funding_paid       = excluded.funding_paid,
            opened_at          = excluded.opened_at,
            last_update        = excluded.last_update""", (
            validated_symbol, namespaced_bot, normalized_entry_id,
            validated_position_type,
            normalized_entry_price, normalized_current_price,
            normalized_leverage, normalized_margin, normalized_size,
            normalized_unrealized_pnl, normalized_unrealized_pct,
            normalized_liquidation_price, normalized_liq_distance,
            normalized_funding, normalized_opened_at, now,
        ))
        conn.commit()
        return True
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    "rollback futures-state upsert: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise


def remove_futures_state(
    symbol: str,
    bot_name: str,
    mode_is_sim=None,
    *,
    expected_opened_at=None,
    expected_entry_id=None,
) -> bool:
    """Delete the live-state row for ONE bot's position.

    ``bot_name`` is REQUIRED. FUTURES and CROSS share the futures_state table,
    so an unscoped ``DELETE  WHERE symbol=?`` would wipe the OTHER bot's
    dashboard row for the same base coin (the bug test_remove_is_bot_scoped
    pins). The parameter previously defaulted to None  unscoped delete; every
    call site now scopes, and we refuse an empty bot_name as a tripwire so the
    dangerous unscoped path can never be reintroduced by accident. Skipping a
    delete (stale row, healed next tick) is far safer than wiping a live row.
    """
    validated_symbol = _required_text_db(symbol, "symbol", max_length=64)
    namespaced_bot = _validated_futures_state_bot_db(bot_name, mode_is_sim)
    normalized_opened_at = None
    if expected_opened_at is not None:
        normalized_opened_at, _opened_at_dt = _trade_timestamp_db(
            expected_opened_at,
            "expected_opened_at",
        )
    normalized_entry_id = None
    if expected_entry_id is not None:
        normalized_entry_id = _causal_entry_id_db(
            expected_entry_id, required=True
        )
    conn = get_connection()
    try:
        if normalized_entry_id is not None and normalized_opened_at is not None:
            cursor = conn.execute(
                "DELETE FROM futures_state "
                "WHERE symbol=? AND bot_name=? "
                "AND (entry_id=? OR (entry_id IS NULL AND opened_at=?))",
                (
                    validated_symbol,
                    namespaced_bot,
                    normalized_entry_id,
                    normalized_opened_at,
                ),
            )
        elif normalized_entry_id is not None:
            cursor = conn.execute(
                "DELETE FROM futures_state "
                "WHERE symbol=? AND bot_name=? AND entry_id=?",
                (validated_symbol, namespaced_bot, normalized_entry_id),
            )
        elif normalized_opened_at is None:
            cursor = conn.execute(
                "DELETE FROM futures_state WHERE symbol=? AND bot_name=?",
                (validated_symbol, namespaced_bot),
            )
        else:
            cursor = conn.execute(
                "DELETE FROM futures_state "
                "WHERE symbol=? AND bot_name=? AND opened_at=?",
                (validated_symbol, namespaced_bot, normalized_opened_at),
            )
        conn.commit()
        return cursor.rowcount > 0
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    "rollback futures-state removal: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise


def get_futures_state(bot_name: str = None, mode_is_sim=None) -> list:
    """Open futures live-state rows.

    Pass ``bot_name`` to scope to ONE bot. FUTURES and CROSS BOTH write this
    table (via ``upsert_futures_state``), so an UNSCOPED read mixes their
    positions  which is exactly why the FUTURES stop dialog used to list the
    CROSS bot's coins. metrics_service / poller already scope; this is the
    matching fix for the stop/close path.
    """
    if bot_name is None:
        if mode_is_sim is not None:
            raise ValueError(
                "futures state mode requires an explicit bot_name"
            )
        namespaced_bot = None
    else:
        namespaced_bot = _validated_futures_state_bot_db(
            bot_name, mode_is_sim
        )
    conn = get_connection()
    if namespaced_bot is not None:
        rows = conn.execute(
            "SELECT * FROM futures_state WHERE bot_name=? ORDER BY opened_at DESC",
            (namespaced_bot,)).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM futures_state ORDER BY opened_at DESC").fetchall()
    return [dict(r) for r in rows]


def get_claim_bound_live_futures_state() -> list:
    """Return LIVE dashboard rows matching the sole active claim generation.

    ``futures_state`` is a best-effort monitor mirror and can briefly retain a
    closed generation.  Money views must never select such a row by symbol
    alone.  Read dashboard rows and claims from one SQLite snapshot, reject
    malformed/ambiguous ownership, and require the immutable ``entry_id``.
    """
    conn = get_connection()
    owns_snapshot = not conn.in_transaction
    try:
        if owns_snapshot:
            conn.execute("BEGIN")
        dashboard_rows = conn.execute(
            "SELECT * FROM futures_state"
        ).fetchall()
        claim_rows = conn.execute(
            """SELECT bot_name, symbol, extra_json
                 FROM bot_open_positions
                WHERE UPPER(TRIM(COALESCE(state, '')))
                      NOT IN ('CLOSED', 'FLAT')
                  AND UPPER(TRIM(COALESCE(position_type, 'SPOT'))) <> 'SPOT'"""
        ).fetchall()

        claims: dict[tuple[str, str], str] = {}
        owners_by_base: dict[str, set[tuple[str, str]]] = {}
        ambiguous_bases: set[str] = set()
        for row in claim_rows:
            base = _base_symbol(row["symbol"])
            if not base:
                continue
            try:
                bot = _canonical_bot_name_db(row["bot_name"])
                extra = _strict_claim_extra_object(row["extra_json"])
                if extra is None:
                    raise ValueError("claim extra_json is invalid")
                entry_id = _causal_entry_id_db(
                    extra.get("entry_id"), required=True
                )
            except (TypeError, ValueError):
                ambiguous_bases.add(base)
                continue
            key = (bot, base)
            prior = claims.get(key)
            if prior is not None and prior != entry_id:
                ambiguous_bases.add(base)
                continue
            claims[key] = entry_id
            owners_by_base.setdefault(base, set()).add(key)

        ambiguous_bases.update(
            base for base, owners in owners_by_base.items() if len(owners) != 1
        )
        result = []
        for raw_row in dashboard_rows:
            row = dict(raw_row)
            base = _base_symbol(row.get("symbol"))
            if not base or base in ambiguous_bases:
                continue
            try:
                bot = _canonical_bot_name_db(row.get("bot_name"))
                entry_id = _causal_entry_id_db(
                    row.get("entry_id"), required=True
                )
            except (TypeError, ValueError):
                continue
            if claims.get((bot, base)) == entry_id:
                result.append(row)
        if owns_snapshot:
            conn.commit()
        return result
    except BaseException as exc:
        if owns_snapshot:
            _rollback_transaction_preserving(
                conn,
                exc,
                "claim-bound futures-state snapshot",
            )
        raise


#  Drawdown

def _validated_metrics_bot_for_mode_db(bot_name, mode_is_sim) -> str:
    validated_bot = _canonical_bot_name_db(bot_name)
    if mode_is_sim is None:
        return _metric_bot(validated_bot)
    parsed_mode = _coerce_mode_is_sim(mode_is_sim)
    if parsed_mode is None:
        raise ValueError("mode_is_sim must identify LIVE or SIM explicitly")
    return _metric_bot_for_mode(validated_bot, parsed_mode)


def _paused_daily_pnl_db() -> dict:
    return {"total_profit": 0.0, "trade_count": 0, "is_paused": 1, "profit_available": False}


def get_today_pnl(bot_name: str, mode_is_sim=None, *, deadline_monotonic: float | None = None) -> dict:
    """Returns today's realized PnL for `bot_name`.

    ``profit_available`` distinguishes a measured zero from the fail-closed
    entry-pause response. The pause state can be conservative independently of
    a successfully measured profit.

    "Today" is anchored to the user's BOT_TIMEZONE via ``_local_today_str()``,
    NOT UTC  deliberately, so the daily-loss reset boundary and the bad-hours
    learning logic (both local-tz) agree on the same calendar day. The
    buy_time/sell_time strings stay UTC; only the daily_pnl bucket key and the
    hour_of_day/day_of_week learning fields follow local time. TZ resolution
    failure falls back to UTC.
    """
    validated_bot = _validated_metrics_bot_for_mode_db(
        bot_name, mode_is_sim
    )
    today = _local_today_str()   # lokal-konsistent mit Bad-Hours
    try:
        conn = (get_connection() if deadline_monotonic is None else
                _idle_tight_connection(deadline=deadline_monotonic, operation="daily P&L read"))
        row = _read_risk_telemetry(conn, """
        SELECT total_profit, trade_count, is_paused FROM daily_pnl
        WHERE bot_name=? AND trade_date=?""", (
            validated_bot, today), deadline=deadline_monotonic)
    except Exception:
        return _paused_daily_pnl_db()
    if not row:
        result = {"total_profit": 0.0, "trade_count": 0, "is_paused": 0}
    else:
        try:
            total_profit = _required_finite_float_db(
                row["total_profit"], "total_profit"
            )
        except ValueError:
            return _paused_daily_pnl_db()
        trade_count = row["trade_count"]
        is_paused = row["is_paused"]
        if (
            isinstance(trade_count, bool)
            or not isinstance(trade_count, int)
            or trade_count < 0
            or isinstance(is_paused, bool)
            or not isinstance(is_paused, int)
            or is_paused not in (0, 1)
        ):
            return _paused_daily_pnl_db()
        result = {
            "total_profit": total_profit,
            "trade_count": trade_count,
            "is_paused": is_paused,
        }

    result["profit_available"] = True
    if result["is_paused"]:
        return result

    try:
        future_pause = _read_risk_telemetry(conn, """
        SELECT 1 FROM daily_pnl
        WHERE bot_name=? AND trade_date>? AND is_paused=1
        LIMIT 1""", (validated_bot, today), deadline=deadline_monotonic)
    except Exception:
        # The amount was read successfully, but the future-pause gate is unknown.
        result["is_paused"] = 1
        return result
    if future_pause:
        result["is_paused"] = 1
    return result


def pause_bot_today(bot_name: str, reason: str = "", mode_is_sim=None, *,
                   deadline_monotonic: float | None = None) -> None:
    namespaced_bot = _validated_metrics_bot_for_mode_db(
        bot_name, mode_is_sim
    )
    validated_reason = _bounded_text_db(
        reason, "reason", max_length=500, allow_empty=True
    )
    today = _local_today_str()   # lokal-konsistent mit Bad-Hours
    _write_risk_telemetry("""
        INSERT INTO daily_pnl
            (bot_name, trade_date, total_profit, trade_count, is_paused)
        VALUES (?, ?, 0.0, 0, 1)
        ON CONFLICT(bot_name, trade_date) DO UPDATE SET is_paused=1
        """, (namespaced_bot, today), deadline=deadline_monotonic, operation="daily safety pause")
    # The safety pause is committed before its audit row deliberately: a
    # transient logging failure must never roll back the kill switch.
    deadline_options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    log_learning(
        namespaced_bot, "BOT_PAUSED", "drawdown", None, "1",
        validated_reason, 0, **deadline_options,
    )


#  Params

_PARAM_CACHE: dict = {}
_PARAM_CACHE_EPOCHS: dict[tuple[str, str], int] = {}
_PARAM_CACHE_TTL  = 60.0
_PARAM_CACHE_LOCK = threading.Lock()


def _validated_param_key_db(bot_name, param_name) -> tuple[str, str]:
    """Return the canonical, bounded identity of a persisted bot parameter."""
    validated_bot = _canonical_bot_name_db(bot_name)
    validated_param = _required_text_db(
        param_name, "param_name", max_length=64
    )
    return validated_bot, validated_param


def _param_value_text_db(value) -> str:
    """Serialize supported parameter values without persisting invalid floats."""
    if isinstance(value, bool) or value is None:
        raise ValueError("param value must be finite numeric or text")
    if isinstance(value, (int, float)):
        _required_finite_float_db(value, "param value")
        return str(value)
    text = _bounded_text_db(
        value, "param value", max_length=1024, allow_empty=True
    )
    if text:
        try:
            numeric = float(text)
        except (TypeError, ValueError, OverflowError):
            pass
        else:
            if not math.isfinite(numeric):
                raise ValueError("param value must be finite numeric or text")
    return text


def _get_param_raw(bot_name: str, param_name: str):
    validated_bot, validated_param = _validated_param_key_db(
        bot_name, param_name
    )
    key = (validated_bot, validated_param)
    while True:
        now = _time.monotonic()
        with _PARAM_CACHE_LOCK:
            cached = _PARAM_CACHE.get(key)
            if cached and (now - cached[1]) < _PARAM_CACHE_TTL:
                return cached[0]
            read_epoch = _PARAM_CACHE_EPOCHS.get(key, 0)
        conn = get_connection()
        row = conn.execute(
            "SELECT param_value FROM bot_params WHERE bot_name=? AND param_name=?",
            key).fetchone()
        val = row["param_value"] if row else None
        with _PARAM_CACHE_LOCK:
            if _PARAM_CACHE_EPOCHS.get(key, 0) != read_epoch:
                continue
            _PARAM_CACHE[key] = (val, _time.monotonic())
            return val


def get_param(bot_name: str, param_name: str, default: float) -> float:
    raw = _get_param_raw(bot_name, param_name)
    if raw is None:
        return default
    try:
        parsed = float(raw)
    except (TypeError, ValueError, OverflowError):
        return default
    return parsed if math.isfinite(parsed) else default


def get_param_text(bot_name: str, param_name: str, default: str = "") -> str:
    raw = _get_param_raw(bot_name, param_name)
    if raw is None:
        return default
    try:
        return _param_value_text_db(raw)
    except ValueError:
        return default


def set_param(bot_name: str, param_name: str, value, reason: str = "") -> None:
    validated_bot, validated_param = _validated_param_key_db(
        bot_name, param_name
    )
    validated_value = _param_value_text_db(value)
    validated_reason = _bounded_text_db(
        reason, "reason", max_length=500, allow_empty=True
    )
    conn = get_connection()
    # No import/activation on the normal path. Only an explicitly installed DEV
    # session can observe this call; source, actor and capability checks are there.
    import sys
    _native_param_capture_module = sys.modules.get('trading.native_cross_risk_param_capture')
    _native_param_capture = None
    _native_param_committed = False
    try:
        _native_param_execute = conn.execute
        _native_param_values = (
            validated_bot, validated_param, validated_value,
            _utcnow_str(), validated_reason)
        if _native_param_capture_module is not None:
            _native_param_capture = _native_param_capture_module.prepare_native_cross_risk_param_commit(
                conn, _native_param_values)
        _native_param_cursor = _native_param_execute("""
        INSERT INTO bot_params (bot_name, param_name, param_value, updated_at, reason)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(bot_name, param_name) DO UPDATE SET
            param_value = excluded.param_value,
            updated_at  = excluded.updated_at,
            reason      = excluded.reason""", _native_param_values)
        if _native_param_capture_module is not None:
            _native_param_capture_module.attach_native_cross_risk_param_effect(
                _native_param_capture, _native_param_cursor)
        with _PARAM_CACHE_LOCK:
            key = (validated_bot, validated_param)
            _PARAM_CACHE_EPOCHS[key] = _PARAM_CACHE_EPOCHS.get(key, 0) + 1
            _PARAM_CACHE.pop(key, None)
            _native_param_commit = conn.commit
            if _native_param_capture_module is not None:
                _native_param_capture_module.begin_native_cross_risk_param_commit(_native_param_capture)
            _native_param_commit()
            _native_param_committed = True
            if _native_param_capture_module is not None:
                _native_param_capture_module.acknowledge_native_cross_risk_param_commit(_native_param_capture)
    except BaseException as exc:
        if _native_param_capture_module is not None:
            try:
                _native_param_capture_module.abort_native_cross_risk_param_commit(_native_param_capture, exc)
            except BaseException as capture_error:
                try:
                    exc.add_note('CROSS parameter capture abort: '+type(capture_error).__name__)
                except BaseException:
                    pass
        try:
            conn.rollback()
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    "rollback bot parameter update: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise
    finally:
        if _native_param_capture_module is not None:
            _native_param_primary = sys.exception()
            try:
                _native_param_capture_module.release_native_cross_risk_param_commit(
                    _native_param_capture, primary=_native_param_primary)
            except BaseException as capture_error:
                if _native_param_primary is not None:
                    try:
                        _native_param_primary.add_note('CROSS parameter capture release: '+type(capture_error).__name__)
                    except BaseException:
                        pass
                elif not isinstance(capture_error, Exception):
                    raise


#  Blacklist

_MAX_BLACKLIST_HOURS = 87_600


def _validated_blacklist_key_db(symbol, bot_name) -> tuple[str, str]:
    validated_symbol = _required_text_db(
        symbol, "symbol", max_length=64
    ).upper()
    validated_bot = _canonical_bot_name_db(bot_name)
    return validated_symbol, validated_bot


def is_blacklisted(symbol: str, bot_name: str) -> bool:
    validated_symbol, validated_bot = _validated_blacklist_key_db(
        symbol, bot_name
    )
    conn = get_connection()
    rows = conn.execute("""
    SELECT blacklisted_until FROM coin_blacklist
    WHERE UPPER(TRIM(symbol))=? AND UPPER(TRIM(bot_name))=?""", (
        validated_symbol, validated_bot)).fetchall()
    if not rows:
        return False
    now = _utcnow()
    for row in rows:
        try:
            until = datetime.strptime(
                row["blacklisted_until"], "%Y-%m-%d %H:%M:%S"
            )
        except (TypeError, ValueError):
            # A corrupt active-risk record must never silently re-enable entries.
            return True
        if now < until:
            return True
    return False


def _execute_thread_local_delete(
    statement: str,
    params: tuple[object, ...],
    *,
    context: str,
) -> int:
    conn = get_connection()
    try:
        cursor = conn.execute(statement, params)
        conn.commit()
        return cursor.rowcount
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    f"rollback {context}: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise


def cleanup_expired_blacklist() -> int:
    return _execute_thread_local_delete(
        """DELETE FROM coin_blacklist
             WHERE blacklisted_until < ?
               AND length(blacklisted_until) = 19
               AND strftime(
                       '%Y-%m-%d %H:%M:%S', blacklisted_until
                   ) = blacklisted_until""",
        (_utcnow_str(),),
        context="expired blacklist cleanup",
    )


def add_to_blacklist(symbol: str, bot_name: str, loss_usdt: float,
                     hours: int = 72, reason: str = "",
                     incremental: bool = True, *, event_key: str | None = None) -> None:
    """incremental=True (default): counts as ONE additional loss event.
    incremental=False: replaces total_loss_usdt with the given value (used for
    risk_manager-summed totals). An optional durable event_key makes replay
    idempotent: event receipt and blacklist changes commit together."""
    validated_symbol, validated_bot = _validated_blacklist_key_db(
        symbol, bot_name
    )
    loss_clean = abs(_required_finite_float_db(loss_usdt, "loss_usdt"))
    if isinstance(hours, bool) or not isinstance(hours, int):
        raise ValueError("hours must be an integer")
    if not 1 <= hours <= _MAX_BLACKLIST_HOURS:
        raise ValueError(
            f"hours must be between 1 and {_MAX_BLACKLIST_HOURS}"
        )
    validated_reason = _bounded_text_db(
        reason, "reason", max_length=500, allow_empty=True
    )
    if not isinstance(incremental, bool):
        raise ValueError("incremental must be boolean")
    validated_event = (
        _required_text_db(event_key, "event_key", max_length=128)
        if event_key is not None else None
    )
    now = _utcnow()
    until = (now + timedelta(hours=hours)).strftime("%Y-%m-%d %H:%M:%S")
    now_s = now.strftime("%Y-%m-%d %H:%M:%S")
    conn = get_connection()
    try:
        if validated_event is not None:
            receipt = conn.execute(
                """INSERT INTO coin_blacklist_events
                     (symbol, bot_name, event_key, loss_usdt, hours, reason, incremental, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                   ON CONFLICT(symbol, bot_name, event_key) DO NOTHING""",
                (validated_symbol, validated_bot, validated_event,
                 loss_clean, hours, validated_reason, int(incremental), now_s),
            )
            if receipt.rowcount == 0:
                existing = conn.execute(
                    """SELECT loss_usdt, hours, reason, incremental FROM coin_blacklist_events
                         WHERE symbol=? AND bot_name=? AND event_key=?""",
                    (validated_symbol, validated_bot, validated_event),
                ).fetchone()
                if existing is None or tuple(existing) != (loss_clean, hours, validated_reason, int(incremental)):
                    raise ValueError("blacklist event replay payload differs")
                conn.commit()
                return
        if incremental:
            conn.execute("""
            INSERT INTO coin_blacklist
                (symbol, bot_name, loss_count, total_loss_usdt,
                 blacklisted_at, blacklisted_until, reason)
            VALUES (?, ?, 1, ?, ?, ?, ?)
            ON CONFLICT(symbol, bot_name) DO UPDATE SET
                loss_count        = loss_count + 1,
                total_loss_usdt   = total_loss_usdt + excluded.total_loss_usdt,
                blacklisted_at    = excluded.blacklisted_at,
                blacklisted_until = MAX(blacklisted_until, excluded.blacklisted_until),
                reason            = excluded.reason
            """, (validated_symbol, validated_bot, loss_clean, now_s, until,
                  validated_reason))
        else:
            conn.execute("""
            INSERT INTO coin_blacklist
                (symbol, bot_name, loss_count, total_loss_usdt,
                 blacklisted_at, blacklisted_until, reason)
            VALUES (?, ?, 1, ?, ?, ?, ?)
            ON CONFLICT(symbol, bot_name) DO UPDATE SET
                total_loss_usdt   = excluded.total_loss_usdt,
                blacklisted_at    = excluded.blacklisted_at,
                blacklisted_until = MAX(blacklisted_until, excluded.blacklisted_until),
                reason            = excluded.reason
            """, (validated_symbol, validated_bot, loss_clean, now_s, until,
                  validated_reason))
        conn.commit()
    except BaseException as exc:
        try:
            conn.rollback()
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    "rollback blacklist update: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise


#  Market regime

_MARKET_REGIMES = frozenset({"BULL", "BEAR", "NEUTRAL", "CACHED_FG"})


def log_market_regime(regime: str, btc_24h=None, btc_7d=None,
                      fear_greed=None, *, deadline_monotonic: float | None = None) -> None:
    validated_regime = _required_text_db(
        regime, "regime", max_length=32
    ).upper()
    if validated_regime not in _MARKET_REGIMES:
        raise ValueError(f"unknown market regime: {validated_regime}")
    if deadline_monotonic is None:
        conn = get_connection()
    else:
        conn = _idle_tight_connection(deadline=deadline_monotonic, operation="market-regime write")
    try:
        statement = """
        INSERT INTO market_regime (timestamp, regime, btc_24h, btc_7d, fear_greed)
        VALUES (?, ?, ?, ?, ?)"""
        parameters = (
            _utcnow_str(), validated_regime,
            _sanitize_float(btc_24h, None) if btc_24h is not None else None,
            _sanitize_float(btc_7d, None) if btc_7d is not None else None,
            _optional_fear_greed_db(fear_greed),
        )
        if deadline_monotonic is None:
            conn.execute(statement, parameters)
            conn.commit()
        else:
            retry_sqlite_busy_before_deadline(
                conn, deadline_monotonic, lambda: conn.execute("BEGIN IMMEDIATE"),
                in_transaction=False,
            )
            execute_sqlite_before_deadline(conn, deadline_monotonic, statement, parameters)
            retry_sqlite_busy_before_deadline(
                conn, deadline_monotonic, conn.commit, in_transaction=True,
                check_completion_deadline=False,
            )
    except BaseException as exc:
        try:
            if deadline_monotonic is None:
                conn.rollback()
            else:
                _rollback_api_gate(conn)
        except BaseException as rollback_error:
            try:
                exc.add_note(
                    "rollback market-regime log: "
                    f"{type(rollback_error).__name__}: {rollback_error}"
                )
            except BaseException:
                pass
        raise


def cleanup_old_market_regime(
    days: int = MARKET_REGIME_RETENTION_DAYS,
) -> None:
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError("days must be an integer")
    if not 1 <= days <= 3_650:
        raise ValueError("days must be between 1 and 3650")
    cutoff = (_utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    _execute_thread_local_delete(
        "DELETE FROM market_regime WHERE timestamp < ?",
        (cutoff,),
        context="old market-regime cleanup",
    )


#  Learning log

def _optional_learning_value_db(value) -> str | None:
    if value is None:
        return None
    return _param_value_text_db(value)


def log_learning(bot_name, action, param_name=None, old_value=None,
                 new_value=None, reason="", trades_analyzed=0, *,
                 deadline_monotonic: float | None = None) -> None:
    validated_bot = _canonical_or_sim_bot_name_db(bot_name)
    validated_action = _required_text_db(
        action, "action", max_length=64
    ).upper()
    validated_param = (
        None
        if param_name is None
        else _required_text_db(param_name, "param_name", max_length=64)
    )
    validated_old = _optional_learning_value_db(old_value)
    validated_new = _optional_learning_value_db(new_value)
    validated_reason = _bounded_text_db(
        reason, "reason", max_length=500, allow_empty=True
    )
    if isinstance(trades_analyzed, bool) or not isinstance(
        trades_analyzed, int
    ):
        raise ValueError("trades_analyzed must be an integer")
    if not 0 <= trades_analyzed <= 2_147_483_647:
        raise ValueError("trades_analyzed is outside the supported range")
    _write_risk_telemetry("""
        INSERT INTO learning_log
            (timestamp, bot_name, action, param_name,
             old_value, new_value, reason, trades_analyzed)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)""", (
            _utcnow_str(), validated_bot, validated_action, validated_param,
            validated_old, validated_new, validated_reason, trades_analyzed,
        ), deadline=deadline_monotonic, operation="learning-log insert")


#  Win-rates

def _validated_metric_bot_db(bot_name) -> str:
    normalized = _canonical_or_sim_bot_name_db(bot_name)
    if normalized.endswith(_SIM_TAG):
        return normalized
    return _metric_bot(normalized)


def _validated_history_direction_db(direction) -> str | None:
    if direction is None:
        return None
    normalized = _required_text_db(
        direction, "direction", max_length=5
    ).upper()
    if normalized not in {"LONG", "SHORT"}:
        raise ValueError(f"unknown direction: {normalized}")
    return normalized


def _position_matches_history_direction(row: dict, direction: str | None) -> bool:
    if direction is None:
        return True
    position_type = str(row.get("position_type") or "").upper()
    is_futures = row.get("is_futures") == 1
    if direction == "LONG":
        return position_type in {"LONG", "SPOT"} or (
            not is_futures and not position_type
        )
    return position_type == "SHORT"


def get_symbol_winrates(bot_name: str, symbols: list, days: int = 30,
                          direction: str = None) -> dict:
    """Return per-symbol historical win-rate for ``bot_name``.

    Parameters
    ----------
    direction : None | "LONG" | "SHORT"
        Filter trades by side. Default None = all trades regardless of
        direction (backwards-compatible). For the futures screener,
        pass "LONG" when scoring LONG candidates and "SHORT" for SHORT
        candidates so the score reflects same-direction history only.

        "LONG"  matches position_type IN ('SPOT', 'LONG')
        "SHORT" matches position_type='SHORT'

        Spot bots always store position_type='SPOT'; they only have
        long trades by construction, so passing direction="LONG" is a
        no-op for them (the SPOT trades are included). They can also
        leave direction=None  same result.
    """
    validated_bot = _validated_metric_bot_db(bot_name)
    if not isinstance(symbols, (list, tuple)):
        raise ValueError("symbols must be a list or tuple")
    if len(symbols) > 1_000:
        raise ValueError("symbols exceeds 1000 items")
    validated_symbols = [
        _required_text_db(symbol, "symbol", max_length=64)
        for symbol in symbols
    ]
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError("days must be an integer")
    if not 1 <= days <= 3_650:
        raise ValueError("days must be between 1 and 3650")
    validated_direction = _validated_history_direction_db(direction)
    if not validated_symbols:
        return {}

    base_map = {
        symbol: symbol.split("/")[0].split(":")[0].strip().upper()
        for symbol in validated_symbols
    }
    if any(not base for base in base_map.values()):
        raise ValueError("symbol must contain a base asset")
    result = {symbol: 0.5 for symbol in validated_symbols}
    cutoff = (_utcnow() - timedelta(days=days)).strftime("%Y-%m-%d 00:00:00")
    bases = sorted(set(base_map.values()))

    try:
        rows = _complete_trade_positions(
            get_connection(),
            validated_bot,
            cutoff=cutoff,
            strict=True,
            terminal_predicate=(
                lambda row: str(row["symbol"] or "").upper() in bases
            ),
        )
        counts = {}
        for r in rows:
            b = str(r["symbol"] or "").upper()
            if b not in bases or not _position_matches_history_direction(
                r, validated_direction
            ):
                continue
            if b not in counts:
                counts[b] = [0, 0]
            counts[b][0] += 1
            counts[b][1] += int(r["is_win"])
        for sym, base in base_map.items():
            total, wins = counts.get(base, [0, 0])
            result[sym] = (wins / total) if total >= 3 else 0.5
    except Exception:
        return result
    return result


def get_historical_winrate_for_setup(bot_name: str, rsi_1h_bucket: int,
                                     change_pct_bucket: int,
                                     min_sample: int = 5,
                                     direction: str = None) -> dict:
    """Setup-bucket win-rate over past trades.

    Parameters
    ----------
    direction : None | "LONG" | "SHORT"
        Same semantics as ``get_symbol_winrates``: filter trades by side
        so a SHORT setup is evaluated against past SHORT history only.
        Default None = backwards-compatible (all directions counted).
    """
    validated_bot = _validated_metric_bot_db(bot_name)
    for value, field_name in (
        (rsi_1h_bucket, "rsi_1h_bucket"),
        (change_pct_bucket, "change_pct_bucket"),
    ):
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{field_name} must be an integer")
        if not 0 <= value <= 4:
            raise ValueError(f"{field_name} must be between 0 and 4")
    if isinstance(min_sample, bool) or not isinstance(min_sample, int):
        raise ValueError("min_sample must be an integer")
    if not 1 <= min_sample <= 10_000:
        raise ValueError("min_sample must be between 1 and 10000")
    validated_direction = _validated_history_direction_db(direction)

    rsi_ranges = [(0, 40), (40, 55), (55, 70), (70, 85), (85, 200)]
    chg_ranges = [(0, 3), (3, 8), (8, 15), (15, 25), (25, 1000)]
    rsi_lo, rsi_hi = rsi_ranges[rsi_1h_bucket]
    chg_lo, chg_hi = chg_ranges[change_pct_bucket]
    base_bot = (
        validated_bot[:-len(_SIM_TAG)]
        if validated_bot.endswith(_SIM_TAG)
        else validated_bot
    )
    is_fut_filter = int(base_bot in {"FUTURES", "FUTREND", "CROSS"})

    neutral = {"winrate": None, "avg_pnl": 0.0, "trade_count": 0}

    def setup_candidate(row) -> bool:
        row_is_futures = 0 if row["is_futures"] is None else row["is_futures"]
        if row_is_futures != is_fut_filter:
            return False
        if not _position_matches_history_direction(
            dict(row), validated_direction
        ):
            return False
        if row["rsi_1h"] is None or row["change_pct"] is None:
            return False
        rsi = _required_finite_float_db(row["rsi_1h"], "rsi_1h")
        change = _required_finite_float_db(row["change_pct"], "change_pct")
        if is_fut_filter:
            change = abs(change)
        return rsi_lo <= rsi < rsi_hi and chg_lo <= change < chg_hi

    from trading.spot_upstream_capture import begin_original_spot_history_read,publish_original_spot_history_read
    original_history_read=begin_original_spot_history_read()
    try:
        original_history_connection=get_connection()
        positions = _complete_trade_positions(
            original_history_connection,
            validated_bot,
            strict=True,
            terminal_predicate=setup_candidate,
        )
    except Exception:
        return neutral
    n = len(positions)
    if n < min_sample:
        result={"winrate": None, "avg_pnl": 0.0, "trade_count": n}
        publish_original_spot_history_read(original_history_read,result)
        return result
    winrate = sum(position["profit_pct"] >= 0.0 for position in positions) / n
    avg_pnl = math.fsum(position["profit_pct"] for position in positions) / n
    if not (
        math.isfinite(winrate)
        and 0.0 <= winrate <= 1.0
        and math.isfinite(avg_pnl)
    ):
        return neutral
    result={
        "winrate": winrate,
        "avg_pnl": avg_pnl,
        "trade_count": n,
    }
    publish_original_spot_history_read(original_history_read,result)
    return result


#  F&G cache

def get_cached_fear_greed(max_age_sec: int = 290, *, deadline_monotonic: float | None = None) -> Optional[int]:
    if isinstance(max_age_sec, bool) or not isinstance(max_age_sec, int):
        raise ValueError("max_age_sec must be an integer")
    if not 1 <= max_age_sec <= 7 * 24 * 3600:
        raise ValueError("max_age_sec must be between 1 and 604800")
    from trading.spot_upstream_capture import begin_original_spot_fg_read,publish_original_spot_fg_read
    original_spot_fg_read=begin_original_spot_fg_read()
    try:
        now = _utcnow()
        statement = """
        SELECT fear_greed, timestamp FROM market_regime
        WHERE fear_greed IS NOT NULL AND timestamp <= ?
        ORDER BY timestamp DESC LIMIT 1"""
        parameters = (now.strftime("%Y-%m-%d %H:%M:%S"),)
        if deadline_monotonic is None:
            original_spot_fg_connection = get_connection()
            row = original_spot_fg_connection.execute(statement, parameters).fetchone()
        else:
            connection = _idle_tight_connection(deadline=deadline_monotonic, operation="Fear & Greed read")
            connection.set_progress_handler(lambda: int(_time.monotonic() >= deadline_monotonic), 1000)
            try:
                apply_remaining_busy_timeout(connection, deadline_monotonic)
                cursor = connection.execute(statement, parameters)
                try:
                    remaining_sqlite_timeout(deadline_monotonic)
                    row = cursor.fetchone()
                    remaining_sqlite_timeout(deadline_monotonic)
                finally:
                    cursor.close()
            finally:
                connection.set_progress_handler(None, 0)
    except TimeoutError:
        if deadline_monotonic is not None:
            raise
        return None
    except Exception:
        return None
    if not row:
        return None
    try:
        ts = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
        age = (now - ts).total_seconds()
        value = row["fear_greed"]
        if age < 0 or age > max_age_sec:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            return None
        if 0 <= value <= 100:
            publish_original_spot_fg_read(original_spot_fg_read,value)
            return value
        return None
    except (TypeError, ValueError, OverflowError):
        return None


def set_fear_greed_cache(value: int, *, deadline_monotonic: float | None = None) -> None:
    options = {} if deadline_monotonic is None else {"deadline_monotonic": deadline_monotonic}
    log_market_regime("CACHED_FG", fear_greed=value, **options)


#  Heatmap

def get_winloss_heatmap(bot_name: str = None, days: int = 30) -> dict:
    validated_bot = (
        None if bot_name is None else _validated_metric_bot_db(bot_name)
    )
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError("days must be an integer")
    if not 1 <= days <= 3_650:
        raise ValueError("days must be between 1 and 3650")
    conn = get_connection()
    cutoff = (_utcnow() - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    owns_read_transaction = not conn.in_transaction
    try:
        if owns_read_transaction:
            conn.execute("BEGIN")
        if validated_bot is None:
            bot_names = [
                str(row["bot_name"])
                for row in conn.execute(
                    """SELECT DISTINCT bot_name FROM trades
                         WHERE COALESCE(is_partial, 0)=0 AND sell_time >= ?
                         ORDER BY bot_name""",
                    (cutoff,),
                ).fetchall()
            ]
        else:
            bot_names = [validated_bot]
        positions = []
        for scoped_bot in bot_names:
            positions.extend(_complete_trade_positions(
                conn, scoped_bot, cutoff=cutoff, strict=True
            ))
        if owns_read_transaction:
            conn.commit()
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "win/loss heatmap snapshot",
            )
        raise

    grouped: dict[tuple[int, int], dict[str, float | int]] = {}
    for position in positions:
        h = position["hour_of_day"]
        d = position["day_of_week"]
        if (
            isinstance(h, bool) or not isinstance(h, int) or not 0 <= h <= 23
            or isinstance(d, bool) or not isinstance(d, int) or not 0 <= d <= 6
        ):
            raise ValueError("heatmap contains an invalid time bucket")
        bucket = grouped.setdefault(
            (d, h), {"wins": 0, "n": 0, "pnl_sum": 0.0}
        )
        bucket["wins"] += int(position["profit_pct"] >= 0.0)
        bucket["n"] += 1
        bucket["pnl_sum"] += position["profit_pct"]

    by_hour, by_dow, by_hour_dow = {}, {}, {}
    for (d, h), bucket in sorted(grouped.items()):
        n = int(bucket["n"])
        wr = int(bucket["wins"]) / n
        avg = float(bucket["pnl_sum"]) / n
        for store, key in ((by_hour, h), (by_dow, d)):
            if key not in store:
                store[key] = {"wr_sum": 0.0, "n": 0, "pnl_sum": 0.0}
            store[key]["wr_sum"]  += wr * n
            store[key]["n"]       += n
            store[key]["pnl_sum"] += avg * n
        by_hour_dow[(d, h)] = {"wr": wr, "n": n, "avg_pnl": avg}
    def public_summary(source: dict) -> dict:
        return {
            key: {
                "wr": value["wr_sum"] / value["n"],
                "n": value["n"],
                "avg_pnl": value["pnl_sum"] / value["n"],
            }
            for key, value in source.items()
        }

    return {
        "by_hour": public_summary(by_hour),
        "by_dow": public_summary(by_dow),
        "by_hour_dow": by_hour_dow,
    }


#  Advisory locks

def acquire_advisory_lock(lock_name: str, holder_id: str,
                          ttl_sec: int = 30) -> bool:
    lock_name, holder_id, validated_ttl = _validated_advisory_lock_db(
        lock_name, holder_id, ttl_sec, validate_ttl=True
    )
    assert validated_ttl is not None
    return _try_advisory_lock(
        get_connection(), lock_name, holder_id, validated_ttl,
        raise_operational=True,
    )


def release_advisory_lock(lock_name: str, holder_id: str) -> bool:
    lock_name, holder_id, _ = _validated_advisory_lock_db(
        lock_name, holder_id
    )
    conn = None
    try:
        conn = get_connection()
        cur = conn.execute(
            "DELETE FROM advisory_locks WHERE lock_name=? AND holder_id=?",
            (lock_name, holder_id))
        conn.commit()
        return int(cur.rowcount or 0) > 0
    except BaseException as exc:
        if conn is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                try:
                    exc.add_note(
                        "rollback advisory-lock release: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(exc, Exception):
            raise
        return False


def release_advisory_locks_for_dead_process(
    pid: int,
    run_id: str,
    lock_prefix: str = "close:",
) -> int:
    """Release locks for one proven-dead process incarnation.

    PID-only cleanup is unsafe on Windows because a PID may already belong to
    a newly started process. Legacy ``PID-thread`` holders deliberately expire
    through their bounded TTL instead of being deleted by a wildcard.
    """
    if isinstance(pid, bool) or not isinstance(pid, int):
        raise ValueError("pid must be an integer")
    if not 1 <= pid <= 2_147_483_647:
        raise ValueError("pid is outside the supported range")
    validated_run_id = _required_text_db(
        run_id, "run_id", max_length=32
    ).lower()
    if (
        len(validated_run_id) != 32
        or not validated_run_id.isascii()
        or any(
            char not in "0123456789abcdef"
            for char in validated_run_id
        )
    ):
        raise ValueError("run_id must be a 32-character hexadecimal identity")
    validated_prefix = _required_text_db(
        lock_prefix, "lock_prefix", max_length=64
    )
    if any(char in validated_prefix for char in ("%", "_", "\\")):
        raise ValueError("lock_prefix contains SQL pattern characters")
    conn = None
    try:
        conn = get_connection()
        cur = conn.execute(
            "DELETE FROM advisory_locks WHERE lock_name LIKE ? AND holder_id=?",
            (f"{validated_prefix}%", f"v2:{pid}:{validated_run_id}"),
        )
        conn.commit()
        return int(cur.rowcount or 0)
    except BaseException as exc:
        if conn is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                try:
                    exc.add_note(
                        "rollback dead-process advisory-lock release: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(exc, Exception):
            raise
        return 0


#  Global API rate limiter

def renew_advisory_lock(lock_name: str, holder_id: str,
                        ttl_sec: int = 30) -> bool:
    lock_name, holder_id, validated_ttl = _validated_advisory_lock_db(
        lock_name, holder_id, ttl_sec, validate_ttl=True
    )
    assert validated_ttl is not None
    conn = None
    try:
        conn = get_connection()
        now = _utcnow()
        now_str = now.strftime("%Y-%m-%d %H:%M:%S")
        expires_at = (now + timedelta(seconds=validated_ttl)).strftime(
            "%Y-%m-%d %H:%M:%S")
        cur = conn.execute(
            "UPDATE advisory_locks SET expires_at="
            "CASE WHEN expires_at>? THEN expires_at ELSE ? END "
            "WHERE lock_name=? AND holder_id=? AND expires_at>=? "
            "AND strftime('%Y-%m-%d %H:%M:%S', julianday(expires_at))="
            "expires_at",
            (expires_at, expires_at, lock_name, holder_id, now_str),
        )
        conn.commit()
        return cur.rowcount > 0
    except BaseException as exc:
        if conn is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                try:
                    exc.add_note(
                        "rollback advisory-lock renewal: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(exc, Exception):
            raise
        return False


_API_PRUNE_COUNTER     = 0
_API_PRUNE_COUNTER_LCK = threading.Lock()
_API_PRUNE_EVERY_N     = 100
_API_GATE_ERR_LOG_AT   = 0.0
_SQLITE_MAX_INTEGER    = (1 << 63) - 1


def _log_api_gate_error(exc) -> None:
    """Surface a non-lock failure of the global rate-limit gate (throttled).

    The database gate fails closed because an uncounted request can breach the
    cross-process cap. Exit-critical callers own their explicit bypass policy;
    this lower-level ledger must never silently permit an uncounted call."""
    global _API_GATE_ERR_LOG_AT
    now = _time.monotonic()
    if _API_GATE_ERR_LOG_AT != 0.0 and now - _API_GATE_ERR_LOG_AT < 60.0:
        return
    _API_GATE_ERR_LOG_AT = now
    try:
        from core.logger import log_event
        log_event(
            f"[api-gate] global rate-limit gate error; request blocked: {exc}",
            "WARN",
        )
    except Exception:
        pass


def check_and_consume_global_api(bot_name: str, endpoint: str = "",
                                 max_per_minute: int = 900,
                                 ok: int = 1,
                                 return_reservation: bool = False,
                                 critical: bool = False,
                                 burst_max_per_window: int | None = None,
                                 burst_window_seconds: int | None = None, *,
                                 deadline_monotonic: float | None = None):
    """Atomically reserve one global API slot.

    Returns ``False`` only for a non-critical cap denial, ``None`` when the
    durable gate is unavailable, and otherwise ``True`` or the reservation id.
    Critical calls bypass the normal cap but are still durably accounted.
    A shorter caller deadline raises TimeoutError on contention or expiry.
    """
    from core.constants import (
        API_LEDGER_CLOCK_ROLLBACK_TOLERANCE_SECONDS,
        API_RATE_HARD_MAX_PER_MINUTE,
        API_RATE_DB_TIMEOUT_SEC,
    )

    validated_bot = _required_text_db(
        bot_name, "bot_name", max_length=64
    ).upper()
    if len(validated_bot) > 64:
        raise ValueError("bot_name exceeds 64 characters after normalization")
    validated_endpoint = _bounded_text_db(
        endpoint, "endpoint", max_length=256, allow_empty=True
    )
    if isinstance(max_per_minute, bool) or not isinstance(max_per_minute, int):
        raise ValueError("max_per_minute must be an integer")
    if not 1 <= max_per_minute <= API_RATE_HARD_MAX_PER_MINUTE:
        raise ValueError(
            f"max_per_minute must be between 1 and "
            f"{API_RATE_HARD_MAX_PER_MINUTE}"
        )
    if isinstance(ok, bool) or not isinstance(ok, int) or ok not in (0, 1):
        raise ValueError("ok must be 0 or 1")
    if not isinstance(return_reservation, bool):
        raise ValueError("return_reservation must be boolean")
    if not isinstance(critical, bool):
        raise ValueError("critical must be boolean")
    if (burst_max_per_window is None) != (burst_window_seconds is None):
        raise ValueError(
            "burst_max_per_window and burst_window_seconds must be paired"
        )
    if burst_max_per_window is not None:
        if (
            isinstance(burst_max_per_window, bool)
            or not isinstance(burst_max_per_window, int)
            or not 1 <= burst_max_per_window <= API_RATE_HARD_MAX_PER_MINUTE
        ):
            raise ValueError(
                "burst_max_per_window must be a positive bounded integer"
            )
        if (
            isinstance(burst_window_seconds, bool)
            or not isinstance(burst_window_seconds, int)
            or not 1 <= burst_window_seconds <= 60
        ):
            raise ValueError(
                "burst_window_seconds must be between 1 and 60"
            )

    global _API_PRUNE_COUNTER
    deadline = _time.monotonic() + API_RATE_DB_TIMEOUT_SEC
    caller_limited = False
    if deadline_monotonic is not None:
        remaining_sqlite_timeout(deadline_monotonic)
        caller_limited = deadline_monotonic <= deadline
        deadline = min(deadline, deadline_monotonic)
    try:
        if caller_limited:
            conn = _tight_connection(deadline=deadline, retry_busy=True)
        else:
            conn = _tight_connection(deadline=deadline)
        conn.set_progress_handler(lambda: int(_time.monotonic() >= deadline), 1000)
        def execute(statement, parameters=()):
            return execute_sqlite_before_deadline(conn, deadline, statement, parameters)
        control_error = None
        try:
            # Poll for short gaps between other writers under the same deadline.
            retry_sqlite_busy_before_deadline(
                conn, deadline, lambda: conn.execute("BEGIN IMMEDIATE"), in_transaction=False,
            )
            now = _utcnow()
            now_str = now.strftime("%Y-%m-%d %H:%M:%S")
            cutoff = (now - timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S")
            latest_recent = (
                now
                + timedelta(
                    seconds=API_LEDGER_CLOCK_ROLLBACK_TOLERANCE_SECONDS
                )
            ).strftime("%Y-%m-%d %H:%M:%S")
            row = execute(
                "SELECT COUNT(*) FROM api_rate_global "
                "WHERE called_at >= ? AND called_at <= ?",
                (cutoff, latest_recent),
            ).fetchone()
            count = row[0] if row else 0
            if count >= max_per_minute and not critical:
                _rollback_api_gate(conn)
                return False
            if burst_max_per_window is not None and not critical:
                burst_cutoff = (
                    now - timedelta(seconds=burst_window_seconds)
                ).strftime("%Y-%m-%d %H:%M:%S")
                burst_row = execute(
                    "SELECT COUNT(*) FROM api_rate_global "
                    "WHERE endpoint=? AND called_at >= ? AND called_at <= ?",
                    (validated_endpoint, burst_cutoff, latest_recent),
                ).fetchone()
                burst_count = burst_row[0] if burst_row else 0
                if burst_count >= burst_max_per_window:
                    _rollback_api_gate(conn)
                    return False
            inserted = execute(
                "INSERT INTO api_rate_global "
                "(called_at, bot_name, endpoint, ok) VALUES (?,?,?,?)",
                (now_str, validated_bot, validated_endpoint, ok))
            with _API_PRUNE_COUNTER_LCK:
                _API_PRUNE_COUNTER += 1
                should_prune = (_API_PRUNE_COUNTER % _API_PRUNE_EVERY_N == 0)
            if should_prune:
                # 65 min cutoff: a safety margin over the 1h kill-switch lookback
                # in risk_manager.check_kill_switches, so the window doesn't slide
                # closed while a query is computing. (A separate background
                # _gc_api_rate_global() also prunes with a 1h cutoff.)
                prune_cut = (now - timedelta(minutes=65)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                latest_plausible = (now + timedelta(minutes=5)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                )
                execute(
                    "DELETE FROM api_rate_global "
                    "WHERE called_at < ? OR called_at > ?",
                    (prune_cut, latest_plausible),
                )
            if caller_limited:
                retry_sqlite_busy_before_deadline(conn, deadline, conn.commit, in_transaction=True)
            else:
                # The DB wait budget limits native lock acquisition. A
                # confirmed commit still consumed the durable slot.
                apply_remaining_busy_timeout(conn, deadline)
                conn.commit()
            result = int(inserted.lastrowid) if return_reservation else True
        except sqlite3.OperationalError:
            # Preserve the distinction between a real cap denial and an
            # unavailable durable gate. The wrapper activates its conservative
            # per-process fallback and DB retry backoff for this state.
            try:
                _rollback_api_gate(conn)
            except Exception:
                pass
            if caller_limited:
                raise
            return None
        except Exception as _e:
            # Non-lock errors still mean the cross-process budget is not
            # trustworthy. This gate protects scanners/entry plumbing, not
            # emergency closes, so fail closed instead of firing uncounted calls.
            try:
                _rollback_api_gate(conn)
            except Exception:
                pass
            if caller_limited and (isinstance(_e, TimeoutError) or _time.monotonic() >= deadline):
                raise
            _log_api_gate_error(_e)
            return None
        except BaseException as exc:
            control_error = exc
            try:
                _rollback_api_gate(conn)
            except BaseException as cleanup:
                exc.add_note('API reservation rollback: ' + type(cleanup).__name__)
            raise
        finally:
            try:
                if getattr(_tight_conn_local, "conn", None) is conn:
                    conn.set_progress_handler(None, 0)
            except BaseException as cleanup:
                if control_error is None:
                    raise
                control_error.add_note('API reservation progress cleanup: ' + type(cleanup).__name__)
    except Exception as _e:
        if caller_limited and (
            isinstance(_e, TimeoutError)
            or _time.monotonic() >= deadline
            or (
                isinstance(_e, sqlite3.OperationalError)
                and (getattr(_e, "sqlite_errorcode", 0) & 0xFF)
                in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            )
        ):
            raise TimeoutError("API reservation exhausted the caller deadline") from _e
        _log_api_gate_error(_e)
        return None

    if deadline_monotonic is not None:
        remaining_sqlite_timeout(deadline_monotonic)
    return result


def mark_global_api_call_error(
    reservation_id: int,
    bot_name: str,
    endpoint: str = "",
    *,
    deadline_monotonic: float | None = None,
) -> Optional[bool]:
    """Reclassify one already-budgeted request as failed without inserting
    a second ledger row.

    Returns ``False`` when the matching reservation no longer exists and
    ``None`` when the durable ledger is unavailable.
    """
    if isinstance(reservation_id, bool) or not isinstance(reservation_id, int):
        raise ValueError("reservation_id must be an integer")
    if not 1 <= reservation_id <= _SQLITE_MAX_INTEGER:
        raise ValueError("reservation_id must be a positive SQLite integer")
    validated_bot = _required_text_db(
        bot_name, "bot_name", max_length=64
    ).upper()
    if len(validated_bot) > 64:
        raise ValueError("bot_name exceeds 64 characters after normalization")
    validated_endpoint = _bounded_text_db(
        endpoint, "endpoint", max_length=256, allow_empty=True
    )
    from core.constants import API_RATE_DB_TIMEOUT_SEC
    deadline = _time.monotonic() + API_RATE_DB_TIMEOUT_SEC
    try:
        if deadline_monotonic is not None:
            remaining_sqlite_timeout(deadline_monotonic)
            deadline = min(deadline, deadline_monotonic)
        conn = _tight_connection(deadline=deadline)
        conn.set_progress_handler(lambda: int(_time.monotonic() >= deadline), 1000)
        def execute(statement, parameters=()):
            return execute_sqlite_before_deadline(conn, deadline, statement, parameters)
        control_error = None
        try:
            execute("BEGIN IMMEDIATE")
            cur = execute(
                "UPDATE api_rate_global SET ok=0 "
                "WHERE id=? AND bot_name=? AND endpoint=? AND ok=1",
                (reservation_id, validated_bot, validated_endpoint),
            )
            if cur.rowcount != 1:
                _rollback_api_gate(conn)
                return False
            # The deadline bounds the write attempt. A successful commit
            # confirms the outcome of the request already made.
            apply_remaining_busy_timeout(conn, deadline)
            conn.commit()
            return True
        except sqlite3.OperationalError:
            try:
                _rollback_api_gate(conn)
            except Exception:
                pass
            return None
        except Exception as exc:
            try:
                _rollback_api_gate(conn)
            except Exception:
                pass
            _log_api_gate_error(exc)
            return None
        except BaseException as exc:
            control_error = exc
            try:
                _rollback_api_gate(conn)
            except BaseException as cleanup:
                exc.add_note('API error marking rollback: ' + type(cleanup).__name__)
            raise
        finally:
            try:
                conn.set_progress_handler(None, 0)
            except BaseException as cleanup:
                if control_error is None:
                    raise
                control_error.add_note('API error marking progress cleanup: ' + type(cleanup).__name__)
    except Exception as exc:
        _log_api_gate_error(exc)
        return None


#  Open positions


def _claim_generation_conflicts_db(
    rows,
    *,
    normalized_symbol: str,
    incoming_entry_id: str | None,
) -> bool:
    """Compare one incoming mirror with active rows already owned by its bot."""
    if not rows:
        return False
    if len(rows) != 1:
        return True
    row = dict(rows[0])
    if str(row.get("symbol") or "").strip() != normalized_symbol:
        return True
    extra = _strict_claim_extra_object(row.get("extra_json"))
    if extra is None:
        return True
    try:
        existing_entry_id = _causal_entry_id_db(
            extra.get("entry_id"), required=False
        )
    except (TypeError, ValueError):
        return True
    return (
        existing_entry_id is not None
        and existing_entry_id != incoming_entry_id
    )


def open_position_claim_generation_conflicts(
    bot_name: str,
    symbol: str,
    position_type: str,
    entry_id,
) -> bool | None:
    """Read whether an active self-claim contradicts an incoming generation.

    ``None`` means the registry could not be read, so callers can remain
    fail-closed without confusing unavailability with a proven conflict.
    """
    if not isinstance(bot_name, str) or not bot_name.strip():
        return True
    if not isinstance(symbol, str) or not symbol.strip():
        return True
    if not isinstance(position_type, str):
        return True
    normalized_position_type = position_type.strip().upper()
    if normalized_position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
        return True
    normalized_symbol = symbol.strip()
    base = _base_symbol(normalized_symbol)
    if not base:
        return True
    try:
        incoming_entry_id = _causal_entry_id_db(entry_id, required=False)
    except (TypeError, ValueError):
        return True
    try:
        rows = get_connection().execute(
            """SELECT symbol, extra_json FROM bot_open_positions
                 WHERE bot_name=?
                   AND symbol=?
                   AND UPPER(TRIM(COALESCE(state, '')))
                       NOT IN ('CLOSED', 'FLAT')""",
            (bot_name.strip(), normalized_symbol),
        ).fetchall()
    except Exception:
        return None
    return _claim_generation_conflicts_db(
        rows,
        normalized_symbol=normalized_symbol,
        incoming_entry_id=incoming_entry_id,
    )

def upsert_open_position(bot_name, symbol, buy_price, buy_time, amount,
                         invested_usdt, position_type="SPOT", leverage=1.0,
                         state="OPEN", rsi_15m=None, rsi_1h=None, rsi_4h=None,
                         change_pct=None, btc_trend=None, fear_greed=None,
                         extra: dict = None, *,
                         preserve_existing_generation: bool = False,
                         physical_carrier_runtime_scope=None) -> bool:
    """Upsert one open-position mirror row.

    Returns True when the row was written or updated. Returns False when a
    same-base/same-market owner already exists, the caller owns an active
    transaction, or SQLite failed. New rows are guarded under BEGIN IMMEDIATE
    so resync/direct mirror writes cannot race another bot's claim check.
    """
    if not isinstance(bot_name, str) or not bot_name.strip():
        return False
    normalized_bot = bot_name.strip()
    if "/" in normalized_bot or ":" in normalized_bot:
        return False
    if not isinstance(symbol, str) or not symbol.strip():
        return False
    normalized_symbol = symbol.strip()
    if not _base_symbol(normalized_symbol):
        return False
    if not isinstance(position_type, str):
        return False
    normalized_position_type = position_type.strip().upper()
    if normalized_position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
        return False
    if not isinstance(state, str):
        return False
    state_norm = state.strip().upper()
    if state_norm not in {"OPEN", "CLOSED", "FLAT"}:
        return False
    if not isinstance(buy_time, str):
        return False
    if extra is not None and not isinstance(extra, dict):
        return False
    if not isinstance(preserve_existing_generation, bool):
        return False

    safe_buy = _optional_finite_db(buy_price)
    safe_amount = _optional_finite_db(amount)
    safe_invested = _optional_finite_db(invested_usdt)
    safe_leverage = _optional_finite_db(leverage)
    if None in (safe_buy, safe_amount, safe_invested, safe_leverage):
        return False
    if safe_leverage <= 0.0:
        return False
    if state_norm == "OPEN" and (safe_buy <= 0.0 or safe_amount <= 0.0):
        return False

    safe_extra = dict(extra or {})
    try:
        incoming_entry_id = _causal_entry_id_db(
            safe_extra.get("entry_id"), required=False
        )
    except (TypeError, ValueError):
        return False
    if incoming_entry_id is None:
        safe_extra.pop("entry_id", None)
    else:
        safe_extra["entry_id"] = incoming_entry_id

    if 'futrend_original_order_coverage_v1' in safe_extra:
        try:
            if normalized_position_type not in ('LONG', 'SHORT'):
                return False
            from trading.futrend_original_order_coverage import validate_order_coverage
            coverage=validate_order_coverage(safe_extra['futrend_original_order_coverage_v1'],
                row=dict(safe_extra,position_type=normalized_position_type,buy_time=buy_time),symbol=normalized_symbol)
            if coverage['scope']['bot']!=normalized_bot or coverage['scope']['mode']!='LIVE':
                return False
        except (TypeError,ValueError,OverflowError):
            return False

    if 'futures_reduce_fill_ledger_v1' in safe_extra:
        try:
            if normalized_position_type not in ('LONG', 'SHORT'):
                return False
            from trading.futures_reduce_fill_ledger import validate_ledger
            ledger = validate_ledger(safe_extra['futures_reduce_fill_ledger_v1'],
                row=dict(safe_extra, position_type=normalized_position_type, buy_time=buy_time), symbol=normalized_symbol)
            if ledger['scope']['bot'] != normalized_bot or ledger['scope']['mode'] != 'LIVE':
                return False
        except (TypeError, ValueError, OverflowError):
            return False

    safe_metrics = tuple(
        _optional_signed_finite_db(value)
        for value in (rsi_15m, rsi_1h, rsi_4h, change_pct, btc_trend)
    ) + (_optional_fear_greed_db(fear_greed),)
    try:
        extra_json = json.dumps(safe_extra, allow_nan=False)
    except (TypeError, ValueError, OverflowError):
        return False

    conn = None
    transaction_maybe_active = False
    try:
        conn = get_connection()
        if conn.in_transaction:
            return False
        opened_at = _utcnow_str()

        conn.execute("BEGIN IMMEDIATE")
        transaction_maybe_active = True
        no_send_ticket = _observe_no_send_db('begin', conn, 'upsert_open_position')
        _assert_physical_claim_upsert_db(conn, bot_name=normalized_bot, symbol=normalized_symbol,
            incoming_row=dict(safe_extra, buy=safe_buy, buy_price=safe_buy, buy_time=buy_time,
                amount=safe_amount, invested_usdt=safe_invested, leverage=safe_leverage,
                position_type=normalized_position_type), state=state_norm,
            physical_carrier_runtime_scope=physical_carrier_runtime_scope)
        if state_norm not in {"CLOSED", "FLAT"}:
            base = _base_symbol(normalized_symbol)
            class_clause = (
                "position_type != 'SPOT'"
                if _is_futures_ptype(normalized_position_type)
                else "position_type = 'SPOT'"
            )
            conflict = conn.execute(
                f"""SELECT bot_name FROM bot_open_positions
                    WHERE bot_name != ?
                      AND (symbol = ?
                           OR symbol LIKE ? ESCAPE '!'
                           OR symbol LIKE ? ESCAPE '!')
                      AND {class_clause}
                      AND UPPER(TRIM(COALESCE(state, '')))
                          NOT IN ('CLOSED', 'FLAT')
                    LIMIT 1""",
                (normalized_bot, *_literal_symbol_match_params(base)),
            ).fetchone()
            if conflict is not None:
                conn.execute("ROLLBACK")
                transaction_maybe_active = False
                from core.logger import log_event, log_struct
                log_event(
                    f"[DB] upsert_open_position blocked: {normalized_symbol} "
                    f"already owned by another bot", "WARN")
                log_struct(
                    "db_upsert_position_blocked",
                    bot_name=normalized_bot,
                    symbol=normalized_symbol,
                    position_type=normalized_position_type,
                )
                return False
            own_rows = conn.execute(
                    """SELECT symbol, extra_json FROM bot_open_positions
                         WHERE bot_name=? AND symbol=?
                           AND UPPER(TRIM(COALESCE(state, '')))
                               NOT IN ('CLOSED', 'FLAT')""",
                    (normalized_bot, normalized_symbol),
                ).fetchall()
            for own_row in own_rows:
                previous_extra = _strict_claim_extra_object(dict(own_row).get('extra_json'))
                if previous_extra is None:
                    conn.execute('ROLLBACK'); transaction_maybe_active = False
                    return False
                if 'futrend_original_order_coverage_v1' in previous_extra:
                    try:
                        if normalized_position_type not in ('LONG', 'SHORT'):
                            conn.execute('ROLLBACK'); transaction_maybe_active = False
                            return False
                        from trading.futrend_original_order_coverage import assert_order_coverage_transition
                        assert_order_coverage_transition(previous_extra,safe_extra)
                    except (TypeError,ValueError,OverflowError):
                        conn.execute('ROLLBACK'); transaction_maybe_active = False
                        return False
                if 'futures_reduce_fill_ledger_v1' in previous_extra:
                    try:
                        if normalized_position_type not in ('LONG', 'SHORT'):
                            conn.execute('ROLLBACK'); transaction_maybe_active = False
                            return False
                        from trading.futures_reduce_fill_ledger import assert_ledger_transition
                        assert_ledger_transition(previous_extra, safe_extra)
                    except (TypeError, ValueError, OverflowError):
                        conn.execute('ROLLBACK'); transaction_maybe_active = False
                        return False
            if preserve_existing_generation:
                if _claim_generation_conflicts_db(
                    own_rows,
                    normalized_symbol=normalized_symbol,
                    incoming_entry_id=incoming_entry_id,
                ):
                    conn.execute("ROLLBACK")
                    transaction_maybe_active = False
                    return False
        conn.execute("""
        INSERT INTO bot_open_positions
            (bot_name, symbol, buy_price, buy_time, amount, invested_usdt,
             position_type, leverage, state,
             rsi_15m, rsi_1h, rsi_4h, change_pct,
             btc_trend, fear_greed, extra_json, opened_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(bot_name, symbol) DO UPDATE SET
            -- buy_price/leverage/position_type/buy_time MUST be refreshed here:
            -- the atomic entry claim (_try_claim) writes a placeholder row with
            -- buy_price=0, leverage=1, buy_time='' BEFORE the order fills. Omitting
            -- them left the registry mirror permanently at buy_price=0/leverage=1,
            -- so crash-recovery rehydrate (reads buy_price from this table) got
            -- buy=0 and rejected the row; the live position ran unmanaged.
            -- CASE-guards keep
            -- a later partial/reconcile upsert from clobbering a real value with 0.
            buy_price     = CASE WHEN excluded.buy_price > 0
                                 THEN excluded.buy_price ELSE buy_price END,
            buy_time      = CASE WHEN buy_time IS NULL OR buy_time = ''
                                 THEN excluded.buy_time ELSE buy_time END,
            position_type = excluded.position_type,
            leverage      = excluded.leverage,
            amount        = excluded.amount,
            invested_usdt = excluded.invested_usdt,
            state         = excluded.state,
            extra_json    = excluded.extra_json
            -- Keep opened_at stable.
            """, (
            normalized_bot, normalized_symbol, safe_buy, buy_time,
            safe_amount, safe_invested,
            normalized_position_type, safe_leverage, state_norm,
            *safe_metrics, extra_json, opened_at,
        ))
        _observe_no_send_db('prepare_commit', conn, no_send_ticket)
        conn.commit()
        transaction_maybe_active = False
        _observe_no_send_db('committed', conn, no_send_ticket)
        return True
    except BaseException as e:
        # This SQLite table is a MIRROR  the live position truth is the JSON
        # store (atomic_save_json), so a failure here does not strand the
        # position. But the launcher dashboard and the risk manager's DB reads
        # (open-position counts, reconcile) consume this table; a swallowed
        # write makes them diverge from reality. Release the write lock before
        # diagnostics so logging cannot prolong a BEGIN IMMEDIATE transaction.
        if conn is not None and transaction_maybe_active:
            try:
                conn.rollback()
                transaction_maybe_active = False
            except BaseException as rollback_error:
                try:
                    e.add_note(
                        "rollback open-position upsert: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        try:
            from core.logger import log_event, log_struct
            log_event(f"[DB] upsert_open_position FAILED for {normalized_symbol}: {e} "
                      f"(SQLite mirror now divergent from JSON truth)", "WARN")
            log_struct("db_upsert_position_error", bot_name=normalized_bot,
                       symbol=normalized_symbol, error=str(e))
        except BaseException as log_error:
            try:
                e.add_note(
                    "log open-position upsert failure: "
                    f"{type(log_error).__name__}: {log_error}"
                )
            except BaseException:
                pass
            try:
                print(
                    f"[DB] upsert_open_position {normalized_symbol}: {e}",
                    flush=True,
                )
            except BaseException as print_error:
                try:
                    e.add_note(
                        "print open-position upsert failure: "
                        f"{type(print_error).__name__}: {print_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(e, Exception):
            raise
        return False


def _release_active_reservation_for_claim_db(
    conn,
    *,
    bot_name: str,
    symbol: str,
    entry_id: str | None,
) -> bool:
    """Release an entry reservation inside its owning claim transaction."""
    if entry_id is None:
        return True
    try:
        reservation = conn.execute(
            "SELECT * FROM portfolio_reservations WHERE intent_id=?",
            (entry_id,),
        ).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table: portfolio_reservations" in str(exc).lower():
            return True
        raise
    if reservation is None:
        return True
    if not _portfolio_reservation_matches_intent_db(
        reservation,
        intent_id=entry_id,
        bot_name=bot_name,
        mode="LIVE",
        symbol=symbol,
        allowed_statuses=frozenset(("ACTIVE", "CONSUMED", "RELEASED")),
    ):
        return False
    if reservation["status"] != "ACTIVE":
        return True
    released = conn.execute(
        """UPDATE portfolio_reservations SET status='RELEASED'
             WHERE reservation_id=? AND intent_id=? AND status='ACTIVE'""",
        (reservation["reservation_id"], entry_id),
    )
    return released.rowcount == 1


def remove_open_position(
    bot_name: str,
    symbol: str,
    *,
    expected_entry_id: str | None = None,
    expected_legacy_row: dict | None = None,
) -> bool:
    conn = None
    try:
        conn = get_connection()
        # This guarded API owns its transaction. Do not BEGIN inside or roll
        # back an unrelated caller's transaction on the legacy no-entry path.
        if conn.in_transaction:
            return False
        base = _base_symbol(symbol)
        if not bot_name or not base:
            return False
        validated_entry_id = None
        legacy_generation = None
        if expected_legacy_row is not None:
            from bot_utils.trade_state import _position_generation_key

            if expected_entry_id is not None:
                return False
            legacy_generation = _position_generation_key(expected_legacy_row)
            if legacy_generation is None or legacy_generation[0] != "legacy":
                return False
        if expected_entry_id is not None:
            try:
                validated_entry_id = _causal_entry_id_db(
                    expected_entry_id, required=True
                )
            except (TypeError, ValueError):
                return False
        if validated_entry_id is not None or legacy_generation is not None:
            conn.execute("BEGIN IMMEDIATE")
            _assert_no_physical_claim_delete_db(conn, bot_name, base, aliases=True)
            if validated_entry_id is not None and not _release_active_reservation_for_claim_db(
                conn,
                bot_name=bot_name,
                symbol=base,
                entry_id=validated_entry_id,
            ):
                conn.rollback()
                return False
            rows = conn.execute(
                """SELECT rowid, extra_json, buy_time, buy_price, amount, position_type
                   FROM bot_open_positions
                   WHERE bot_name=?
                     AND UPPER(TRIM(COALESCE(state, '')))
                         NOT IN ('CLOSED', 'FLAT')
                     AND (symbol = ?
                          OR symbol LIKE ? ESCAPE '!'
                          OR symbol LIKE ? ESCAPE '!')""",
                (bot_name, *_literal_symbol_match_params(base)),
            ).fetchall()
            if not rows:
                conn.commit()
                return True
            matching_rowids = []
            for row in rows:
                extra = _strict_claim_extra_object(row["extra_json"])
                if extra is None:
                    conn.rollback()
                    return False
                try:
                    stored_entry_id = _causal_entry_id_db(
                        extra.get("entry_id"), required=False
                    )
                except (TypeError, ValueError):
                    conn.rollback()
                    return False
                if legacy_generation is None:
                    matches = stored_entry_id == validated_entry_id
                else:
                    matches = stored_entry_id is None and _position_generation_key({
                        "buy_time": row["buy_time"], "buy_price": row["buy_price"],
                        "amount": row["amount"], "original_amount": extra.get("original_amount"),
                        "position_type": row["position_type"],
                    }) == legacy_generation
                if matches:
                    matching_rowids.append(int(row["rowid"]))
            if not matching_rowids:
                if legacy_generation is not None:
                    conn.rollback()
                    return False
                # The requested generation is already gone and a newer claim
                # owns this base.  The stale cleanup is an idempotent no-op.
                conn.commit()
                return True
            if len(matching_rowids) != len(rows):
                # Mixed generations for one bot/base are inconsistent.  Never
                # partially delete through that ambiguity.
                conn.rollback()
                return False
            placeholders = ",".join("?" for _ in matching_rowids)
            conn.execute(
                f"DELETE FROM bot_open_positions WHERE rowid IN ({placeholders})",
                tuple(matching_rowids),
            )
        else:
            conn.execute("BEGIN IMMEDIATE")
            _assert_no_physical_claim_delete_db(conn, bot_name, base, aliases=True)
            conn.execute(
            """DELETE FROM bot_open_positions
               WHERE bot_name=?
                 AND (symbol = ?
                      OR symbol LIKE ? ESCAPE '!'
                      OR symbol LIKE ? ESCAPE '!')""",
            (bot_name, *_literal_symbol_match_params(base)))
        remaining = conn.execute(
            """SELECT 1 FROM bot_open_positions
               WHERE bot_name=?
                 AND UPPER(TRIM(COALESCE(state, '')))
                     NOT IN ('CLOSED', 'FLAT')
                 AND (symbol = ?
                      OR symbol LIKE ? ESCAPE '!'
                      OR symbol LIKE ? ESCAPE '!')
               LIMIT 1""",
            (bot_name, *_literal_symbol_match_params(base))).fetchone()
        conn.commit()
        return remaining is None
    except BaseException as e:
        # A swallowed DELETE leaves a STALE row in the mirror  the
        # dashboard/risk reads would show a position that is actually closed,
        # potentially blocking re-entry or skewing counts. Release any write
        # lock before diagnostics and preserve fatal failures as authoritative.
        if conn is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                try:
                    e.add_note(
                        "rollback open-position removal: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        try:
            from core.logger import log_event, log_struct
            log_event(f"[DB] remove_open_position FAILED for {symbol}: {e} "
                      f"(stale mirror row may persist)", "WARN")
            log_struct("db_remove_position_error", bot_name=bot_name,
                       symbol=symbol, error=str(e))
        except BaseException as log_error:
            try:
                e.add_note(
                    "log open-position removal failure: "
                    f"{type(log_error).__name__}: {log_error}"
                )
            except BaseException:
                pass
            try:
                print(f"[DB] remove_open_position {symbol}: {e}", flush=True)
            except BaseException as print_error:
                try:
                    e.add_note(
                        "print open-position removal failure: "
                        f"{type(print_error).__name__}: {print_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(e, Exception):
            raise
        return False


def remove_pending_open_position_claim(bot_name: str, symbol: str) -> bool:
    """Delete one exact claim only while its durable release marker remains.

    Startup recovery must not use the normal base-wide removal: another claim
    generation or a same-base alias may have appeared after the scan.  The
    marker recheck and exact delete share one SQLite write transaction, making
    this a compare-and-delete barrier across processes.
    """
    if not isinstance(bot_name, str) or not isinstance(symbol, str):
        return False
    normalized_bot = bot_name.strip()
    normalized_symbol = symbol.strip()
    if (
        not normalized_bot
        or "/" in normalized_bot
        or ":" in normalized_bot
        or not normalized_symbol
    ):
        return False
    conn = None
    try:
        conn = get_connection()
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT extra_json FROM bot_open_positions "
            "WHERE bot_name=? AND symbol=?",
            (normalized_bot, normalized_symbol),
        ).fetchone()
        if row is None:
            conn.commit()
            return True
        extra = _strict_claim_extra_object(row["extra_json"])
        if extra is None:
            conn.execute("ROLLBACK")
            return False
        if not _physical_claim_generic_delete_allowed_db(row["extra_json"]):
            conn.execute("ROLLBACK")
            return False
        if (
            extra.get("claim_release_pending") is not True
            or "futures_pre_submit_release_v1" in extra
        ):
            conn.execute("ROLLBACK")
            return False
        pending_entry_id = None
        if "entry_id" in extra:
            try:
                pending_entry_id = _causal_entry_id_db(
                    extra.get("entry_id"), required=True
                )
            except (TypeError, ValueError):
                conn.execute("ROLLBACK")
                return False
        if not _release_active_reservation_for_claim_db(
            conn,
            bot_name=normalized_bot,
            symbol=normalized_symbol,
            entry_id=pending_entry_id,
        ):
            conn.execute("ROLLBACK")
            return False
        conn.execute(
            "DELETE FROM bot_open_positions WHERE bot_name=? AND symbol=?",
            (normalized_bot, normalized_symbol),
        )
        remaining = conn.execute(
            "SELECT 1 FROM bot_open_positions WHERE bot_name=? AND symbol=?",
            (normalized_bot, normalized_symbol),
        ).fetchone()
        if remaining is not None:
            conn.execute("ROLLBACK")
            return False
        conn.commit()
        return True
    except BaseException as exc:
        if conn is not None:
            try:
                conn.rollback()
            except BaseException as rollback_error:
                try:
                    exc.add_note(
                        "rollback pending-claim removal: "
                        f"{type(rollback_error).__name__}: {rollback_error}"
                    )
                except BaseException:
                    pass
        try:
            from core.logger import log_event, log_struct
            log_event(
                f"[DB] pending claim remove FAILED for {normalized_symbol}: "
                f"{exc}",
                "WARN",
            )
            log_struct(
                "db_pending_claim_remove_error",
                bot_name=normalized_bot,
                symbol=normalized_symbol,
                error=str(exc),
            )
        except BaseException as log_error:
            try:
                exc.add_note(
                    "log pending-claim removal failure: "
                    f"{type(log_error).__name__}: {log_error}"
                )
            except BaseException:
                pass
            try:
                print(
                    f"[DB] pending claim remove {normalized_symbol}: {exc}",
                    flush=True,
                )
            except BaseException as print_error:
                try:
                    exc.add_note(
                        "print pending-claim removal failure: "
                        f"{type(print_error).__name__}: {print_error}"
                    )
                except BaseException:
                    pass
        if not isinstance(exc, Exception):
            raise
        return False


def get_open_positions_db(bot_name: str) -> list:
    conn = get_connection()
    try:
        rows = conn.execute(
            """SELECT * FROM bot_open_positions WHERE bot_name=?
               AND UPPER(TRIM(COALESCE(state, '')))
                   NOT IN ('CLOSED', 'FLAT')""",
            (bot_name,)).fetchall()
        return [dict(r) for r in rows]
    except Exception as e:
        try:
            from core.logger import log_event, log_struct
            log_event(
                f"[DB] get_open_positions_db FAILED for {bot_name}: {e}",
                "WARN")
            log_struct("db_open_positions_read_error",
                       bot_name=bot_name, error=str(e))
        except Exception:
            print(f"[DB] get_open_positions_db {bot_name}: {e}", flush=True)
        raise


#  Cross-bot ownership registry
# Multiple bots can run on the SAME exchange/account (e.g. Momentum-Futures +
# Cross-Momentum). bot_open_positions is the shared registry keyed by
# (bot_name, symbol). These helpers let each bot (a) avoid trading a coin another
# bot already holds, and (b) NOT flag another bot's position as an "orphan".
# A futures position nets per (symbol, account), so two bots must never hold the
# same coin  hence exclusive claims.

def _base_symbol(symbol: str) -> str:
    """Normalize any symbol form to its base coin: 'SOL/USDT:USDT' -> 'SOL'."""
    return str(symbol or "").split("/")[0].split(":")[0].strip().upper()


def _literal_symbol_match_params(base: str) -> tuple[str, str, str]:
    """Build LIKE patterns without treating exchange symbol text as wildcards."""
    escaped = base.replace("!", "!!").replace("%", "!%").replace("_", "!_")
    return base, f"{escaped}/%", f"{escaped}:%"


def _is_futures_ptype(position_type) -> bool:
    """Market class of a claim row. Spot and futures use SEPARATE exchange
    wallets, so a SPOT holding must NOT block a futures position (and vice
    versa); only same-class claims are mutually exclusive."""
    return str(position_type or "SPOT").upper() != "SPOT"


def get_all_claimed_bases(exclude_bot: str = None, is_futures=None,
                          fail_closed: bool = False):
    """Set of base coins currently held by ANY bot (optionally excluding one).
    For reconcile: an exchange position in NO bot's claims is a TRUE orphan.
    Pass is_futures to count only same-class (spot/futures) claims."""
    try:
        conn = get_connection()
        if exclude_bot:
            rows = conn.execute(
                """SELECT symbol, position_type FROM bot_open_positions
                   WHERE bot_name != ?
                     AND UPPER(TRIM(COALESCE(state, '')))
                         NOT IN ('CLOSED', 'FLAT')""",
                (exclude_bot,)).fetchall()
        else:
            rows = conn.execute(
                """SELECT symbol, position_type FROM bot_open_positions
                   WHERE UPPER(TRIM(COALESCE(state, '')))
                         NOT IN ('CLOSED', 'FLAT')""").fetchall()
    except Exception as e:
        if fail_closed:
            try:
                from core.logger import log_event
                log_event(f"[claims] registry unavailable: {e}", "WARN")
            except Exception:
                pass
            return None
        return set()
    out = set()
    for r in rows:
        d = dict(r)
        if is_futures is not None and _is_futures_ptype(d.get("position_type")) != is_futures:
            continue
        out.add(_base_symbol(d.get("symbol")))
    return out


def is_claimed_by_other(symbol: str, bot_name: str, is_futures=None) -> bool:
    """True if a DIFFERENT bot already holds this base coin  the entry gate for
    multi-bot coexistence on one account (exclusive symbol claims). Pass
    is_futures to only conflict with same-class claims (spot vs futures wallets
    are separate, so a spot holding must not block a futures position)."""
    base = _base_symbol(symbol)
    if not base:
        return False
    try:
        conn = get_connection()
        rows = conn.execute(
            """SELECT symbol, position_type FROM bot_open_positions
               WHERE bot_name != ?
                 AND UPPER(TRIM(COALESCE(state, '')))
                     NOT IN ('CLOSED', 'FLAT')""",
            (bot_name,)).fetchall()
    except Exception as e:
        try:
            from core.logger import log_event
            log_event(f"[claims] entry gate fail-closed for {symbol}: {e}",
                      "WARN")
        except Exception:
            pass
        return True
    for r in rows:
        d = dict(r)
        if _base_symbol(d.get("symbol")) != base:
            continue
        if is_futures is None or _is_futures_ptype(d.get("position_type")) == is_futures:
            return True
    return False


def try_claim_orphan(bot_name: str, symbol: str, position_type: str = "FUTURES") -> bool:
    """ATOMICALLY claim an orphan coin for ``bot_name``.

    Returns True iff THIS bot owns or won the claim  i.e. no different bot
    currently holds the same futures/spot class. A stale self-claim is accepted:
    it can happen after local state loss while the exchange position is still
    live, and blocking adoption would leave the position unmanaged. The
    ``INSERT  WHERE NOT EXISTS`` path is still serialised by SQLite for true
    cross-bot races. The winner then writes the full position row (state.add
    upserts over this placeholder); the loser skips.
    This is what makes orphan adoption deterministic and prevents two bots from
    both adopting + managing the SAME exchange position (the shared-account
    double-close race). On a non-adoptable orphan the caller must release the
    claim again via ``remove_open_position``.
    """
    return _try_claim(bot_name, symbol, position_type, "ADOPTING",
                      allow_existing_owner=True)


def _try_claim(bot_name, symbol, position_type, claim_state,
               allow_existing_owner: bool = False, *, intent_id: str | None = None,
               notional_usdt: float = 0.0, reservation_mode: str = "LIVE",
               contract_size: float | None = None,
               oversize_notional_ceiling: float | None = None,
               reservation_ceiling_usdt: float | None = None) -> bool:
    if not isinstance(bot_name, str) or not bot_name.strip():
        return False
    if not isinstance(symbol, str) or not symbol.strip():
        return False
    if not isinstance(position_type, str):
        return False
    normalized_position_type = position_type.strip().upper()
    if normalized_position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
        return False
    bot_name = bot_name.strip()
    symbol = symbol.strip()
    canonical_account = _portfolio_account_type_for_bot(bot_name)
    position_account = (
        "futures" if _is_futures_ptype(normalized_position_type) else "spot"
    )
    validated_intent_id = None
    reserved = 0.0
    normalized_reservation_mode = "LIVE"
    validated_contract_size = None
    validated_oversize_ceiling = None
    validated_reservation_ceiling = None
    if intent_id is not None:
        if canonical_account is not None and canonical_account != position_account:
            return False
        try:
            validated_intent_id = _causal_entry_id_db(
                intent_id, required=True
            )
        except (TypeError, ValueError):
            return False
        reserved_value = _optional_finite_db(notional_usdt)
        if reserved_value is None or reserved_value <= 0.0:
            return False
        if not isinstance(reservation_mode, str):
            return False
        normalized_reservation_mode = reservation_mode.strip().upper()
        if normalized_reservation_mode != "LIVE":
            return False
        reserved = reserved_value
        if contract_size is not None:
            validated_contract_size = _optional_finite_db(contract_size)
            if validated_contract_size is None or validated_contract_size <= 0.0:
                return False
        if oversize_notional_ceiling is not None:
            validated_oversize_ceiling = _optional_finite_db(
                oversize_notional_ceiling
            )
            if (
                validated_oversize_ceiling is None
                or validated_oversize_ceiling <= 0.0
            ):
                return False
        if reservation_ceiling_usdt is not None:
            validated_reservation_ceiling = _optional_finite_db(
                reservation_ceiling_usdt
            )
            if (
                validated_reservation_ceiling is None
                or validated_reservation_ceiling < 0.0
                or normalized_position_type == "FUTURES"
            ):
                return False
    # Swap-guard: a real bot_name is never a market symbol. A market-shaped
    # bot_name means the caller swapped (bot_name, symbol)  refuse so we never
    # write a junk row that blocks coins (the swapped row's symbol would be the
    # bot name, colliding with every later leg of the same bot).
    if not bot_name or "/" in str(bot_name) or ":" in str(bot_name):
        try:
            from core.logger import log_event
            log_event(f"[claims] refused swapped-looking claim: bot_name="
                      f"{bot_name!r} symbol={symbol!r}", "WARN")
        except Exception:
            pass
        return False
    base = _base_symbol(symbol)
    if not base:
        return False
    claim_opened_at = (
        _utcnow_str() if validated_intent_id is not None else None
    )
    if validated_intent_id is not None:
        claim_extra = {
            "entry_id": validated_intent_id,
            "entry_claim_opened_at": claim_opened_at,
            "entry_intended_notional": reserved,
        }
        if validated_contract_size is not None:
            claim_extra["entry_contract_size"] = validated_contract_size
        if validated_oversize_ceiling is not None:
            claim_extra["entry_oversize_notional_ceiling"] = (
                validated_oversize_ceiling
            )
        if validated_reservation_ceiling is not None:
            claim_extra["portfolio_reservation_ceiling_usdt"] = (
                validated_reservation_ceiling
            )
        claim_extra_json = json.dumps(
            claim_extra,
            sort_keys=True,
            separators=(",", ":"),
        )
    else:
        claim_extra_json = None
    # Only conflict with same-class claims  spot and futures use separate
    # wallets, so a spot claim must not block a futures claim of the same base.
    class_clause = ("position_type != 'SPOT'" if _is_futures_ptype(normalized_position_type)
                    else "position_type = 'SPOT'")
    conn = None
    native_owner_capture_ticket = None
    try:
        conn = get_connection()
        if conn.in_transaction:
            # Neither schema setup nor the claim may commit a caller's
            # unrelated transaction. The caller keeps its handle and txn.
            conn = None
            return False
        if validated_intent_id is not None:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS portfolio_reservations (
                    reservation_id TEXT PRIMARY KEY,
                    intent_id TEXT NOT NULL UNIQUE,
                    bot_name TEXT NOT NULL, symbol TEXT NOT NULL,
                    notional_usdt REAL NOT NULL, mode TEXT NOT NULL,
                    status TEXT NOT NULL, created_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                )""")
            conn.commit()
        conn.execute("BEGIN IMMEDIATE")
        no_send_ticket = _observe_no_send_db('begin', conn, '_try_claim')
        now_str = claim_opened_at or _utcnow_str()
        # Entry callers pre-check their bot-scoped blacklist for observability,
        # but only this write transaction can close the final check-to-claim
        # race. Exit paths persist blacklist rows before releasing their
        # position claim, so this transaction sees either the old claim or the
        # new blacklist. Malformed risk evidence stays fail-closed.
        if claim_state == "CLAIMING":
            blacklist_rows = conn.execute(
                """SELECT blacklisted_until FROM coin_blacklist
                     WHERE UPPER(TRIM(symbol))=?
                       AND UPPER(TRIM(bot_name))=?""",
                (base.upper(), str(bot_name).strip().upper()),
            ).fetchall()
            blacklist_now = _utcnow()
            for blacklist_row in blacklist_rows:
                try:
                    blacklisted_until = datetime.strptime(
                        blacklist_row["blacklisted_until"],
                        "%Y-%m-%d %H:%M:%S",
                    )
                except (TypeError, ValueError, OverflowError):
                    conn.rollback()
                    return False
                if blacklist_now < blacklisted_until:
                    conn.rollback()
                    return False
        if validated_reservation_ceiling is not None:
            account_type = (
                "futures"
                if _is_futures_ptype(normalized_position_type)
                else "spot"
            )
            try:
                active_rows = _validated_active_portfolio_reservation_rows(
                    account_type
                )
            except Exception:
                conn.rollback()
                return False
            active_notionals = [
                row["notional_usdt"] for row in active_rows
            ]
            try:
                reserved_total = math.fsum(active_notionals)
                reserved_after = reserved_total + reserved
            except (ArithmeticError, ValueError, OverflowError):
                conn.rollback()
                return False
            tolerance = max(
                1e-9,
                abs(validated_reservation_ceiling) * 1e-12,
            )
            if (
                not math.isfinite(reserved_after)
                or reserved_after
                > validated_reservation_ceiling + tolerance
            ):
                conn.rollback()
                return False
        if allow_existing_owner:
            rows = conn.execute(
                f"""SELECT bot_name FROM bot_open_positions
                    WHERE (symbol = ?
                           OR symbol LIKE ? ESCAPE '!'
                           OR symbol LIKE ? ESCAPE '!')
                      AND {class_clause}
                      AND UPPER(TRIM(COALESCE(state, '')))
                          NOT IN ('CLOSED', 'FLAT')""",
                _literal_symbol_match_params(base)).fetchall()
            owners = {dict(r).get("bot_name") for r in rows}
            if owners:
                if owners == {bot_name}:
                    _assert_no_physical_claim_delete_db(conn, bot_name, base, aliases=True)
                    conn.execute(
                        """UPDATE bot_open_positions
                              SET state=?, opened_at=?
                            WHERE bot_name=?
                              AND (state IN ('CLAIMING','ADOPTING') OR amount <= 0)
                              AND (symbol = ?
                                   OR symbol LIKE ? ESCAPE '!'
                                   OR symbol LIKE ? ESCAPE '!')""",
                        (claim_state, now_str, bot_name,
                         *_literal_symbol_match_params(base)))
                    conn.commit()
                    return True
                conn.rollback()
                return False
        native_owner_claim_sql_params = (
            bot_name, base, normalized_position_type, claim_state,
            claim_extra_json, now_str, *_literal_symbol_match_params(base))
        try:
            from trading.native_owner_write_capture import prepare_native_owner_capture
            native_owner_capture_ticket = prepare_native_owner_capture(
                conn, native_owner_claim_sql_params)
        except Exception:
            pass
        cur = conn.execute(
            f"""INSERT INTO bot_open_positions
                   (bot_name, symbol, buy_price, buy_time, amount,
                    invested_usdt, position_type, leverage, state, extra_json,
                    opened_at)
               SELECT ?, ?, 0, '', 0, 0, ?, 1, ?, ?, ?
               WHERE NOT EXISTS (
                   SELECT 1 FROM bot_open_positions
                    WHERE (symbol = ?
                           OR symbol LIKE ? ESCAPE '!'
                           OR symbol LIKE ? ESCAPE '!')
                      AND {class_clause}
                      AND UPPER(TRIM(COALESCE(state, '')))
                          NOT IN ('CLOSED', 'FLAT'))
               ON CONFLICT(bot_name, symbol) DO UPDATE SET
                   buy_price=excluded.buy_price,
                   buy_time=excluded.buy_time,
                   amount=excluded.amount,
                   invested_usdt=excluded.invested_usdt,
                   position_type=excluded.position_type,
                   leverage=excluded.leverage,
                   state=excluded.state,
                   extra_json=excluded.extra_json,
                   opened_at=excluded.opened_at
               WHERE UPPER(TRIM(COALESCE(bot_open_positions.state, '')))
                     IN ('CLOSED', 'FLAT')""",
            native_owner_claim_sql_params)
        native_owner_reservation_cursor = None
        if cur.rowcount > 0 and validated_intent_id is not None:
            expires = (_utcnow() + timedelta(seconds=120)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            native_owner_reservation_sql_params = (
                f"res:{validated_intent_id}", validated_intent_id,
                bot_name, base, reserved, normalized_reservation_mode,
                now_str, expires,
            )
            if native_owner_capture_ticket is not None:
                try:
                    from trading.native_owner_write_capture import prepare_native_owner_reservation_capture
                    prepare_native_owner_reservation_capture(
                        native_owner_capture_ticket, native_owner_reservation_sql_params)
                except Exception:
                    pass
            native_owner_reservation_cursor = conn.execute(
                """INSERT INTO portfolio_reservations
                   (reservation_id, intent_id, bot_name, symbol,
                    notional_usdt, mode, status, created_at, expires_at)
                   VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)""",
                native_owner_reservation_sql_params,
            )
            if native_owner_capture_ticket is not None:
                try:
                    from trading.native_owner_write_capture import attach_native_owner_capture
                    attach_native_owner_capture(native_owner_capture_ticket, cur,
                                                native_owner_reservation_cursor)
                except Exception:
                    pass
        if native_owner_capture_ticket is not None:
            try:
                from trading.native_owner_write_capture import begin_native_owner_capture_commit
                begin_native_owner_capture_commit(native_owner_capture_ticket)
            except Exception:
                pass
        if not conn.in_transaction:
            raise sqlite3.OperationalError('original owner claim transaction lost before commit')
        _observe_no_send_db('prepare_commit', conn, no_send_ticket)
        conn.commit()
        _observe_no_send_db('committed', conn, no_send_ticket)
        if native_owner_capture_ticket is not None:
            try:
                from trading.native_owner_write_capture import acknowledge_native_owner_capture
                acknowledge_native_owner_capture(native_owner_capture_ticket)
            except Exception:
                pass
        return cur.rowcount > 0
    except BaseException as exc:
        if conn is not None:
            if not _rollback_transaction_preserving(conn, exc, 'atomic position claim'):
                if getattr(_conn_local, 'conn', None) is conn:
                    _conn_local.conn = None
                _close_failed_connection_init(conn, _retired_conn_local, exc)
        if not isinstance(exc, Exception):
            raise
        return False
    finally:
        if native_owner_capture_ticket is not None:
            import sys
            primary = sys.exception()
            try:
                from trading.native_owner_write_capture import release_native_owner_capture
                release_native_owner_capture(native_owner_capture_ticket)
            except BaseException as cleanup:
                if primary is not None:
                    primary.add_note('Native owner observation cleanup: '+type(cleanup).__name__)
                elif not isinstance(cleanup, Exception):
                    raise


def claim_symbol_for_entry(bot_name: str, symbol: str,
                           position_type: str = "FUTURES", *,
                           intent_id: str | None = None,
                           notional_usdt: float = 0.0,
                           mode: str = "LIVE",
                           contract_size: float | None = None,
                           oversize_notional_ceiling: float | None = None,
                           reservation_ceiling_usdt: float | None = None) -> bool:
    """Atomic pre-order entry claim (INSERTWHERE NOT EXISTS, symbol+class scoped).

    SIM/LIVE design + a KNOWN, ACCEPTED limitation: callers gate this behind
    LIVE-only (``if not self.simulation``). So a SIM bot never WRITES a claim
    by design it cannot block or corrupt a LIVE bot's claims, and LIVE remains
    fully atomic against other LIVE bots. The single residual hole is that two
    SIM bots can both pass the read-only is_claimed_by_other and open the SAME
    coin (a SIM-only double position). That is deliberately NOT fixed: it risks
    NO real funds, and closing it would require SIM/LIVE-namespacing the whole
    claim registry  a broad change to this verified money-path core for zero
    live benefit. Run SIM bots on disjoint coin sets if exact SIM accounting of
    a contested coin matters.
    """
    if not isinstance(mode, str) or mode.strip().upper() != "LIVE":
        return False
    return _try_claim(
        bot_name,
        symbol,
        position_type,
        "CLAIMING",
        intent_id=intent_id,
        notional_usdt=notional_usdt,
        reservation_mode=mode,
        contract_size=contract_size,
        oversize_notional_ceiling=oversize_notional_ceiling,
        reservation_ceiling_usdt=reservation_ceiling_usdt,
    )


def _validated_active_portfolio_reservation_rows(
    account_type: str,
) -> tuple[dict, ...]:
    """Return validated risk rows plus private freshness metadata."""
    if not isinstance(account_type, str):
        raise ValueError("portfolio reservation account type is invalid")
    normalized_account = account_type.strip().lower()
    if normalized_account not in {"spot", "futures"}:
        raise ValueError("portfolio reservation account type is invalid")
    conn = get_connection()
    rows = conn.execute(
        """SELECT reservation.reservation_id,
                  reservation.intent_id, reservation.bot_name,
                  reservation.symbol,
                  reservation.notional_usdt, reservation.mode,
                  reservation.status, reservation.created_at,
                  reservation.expires_at, claim.position_type,
                  claim.extra_json,
                  intent.intent_id AS journal_intent_id,
                  intent.bot_name AS journal_bot_name,
                  intent.mode AS journal_mode,
                  intent.symbol AS journal_symbol,
                  intent.direction AS journal_direction
             FROM portfolio_reservations AS reservation
             LEFT JOIN bot_open_positions AS claim
               ON claim.bot_name=reservation.bot_name
              AND claim.symbol=reservation.symbol
             LEFT JOIN order_intents AS intent
               ON intent.intent_id=reservation.intent_id
            WHERE (reservation.status='ACTIVE'
                OR (reservation.status='CONSUMED'
                    AND claim.bot_name IS NOT NULL
                    AND UPPER(TRIM(COALESCE(claim.state, '')))
                        NOT IN ('CLOSED', 'FLAT'))
                OR reservation.status NOT IN (
                    'ACTIVE', 'CONSUMED', 'RELEASED', 'EXPIRED'
                ))
            ORDER BY reservation.created_at, reservation.reservation_id"""
    ).fetchall()
    result = []
    for raw_row in rows:
        row = dict(raw_row)
        canonical_account = _portfolio_account_type_for_bot(
            row.get("bot_name")
        )
        if (
            canonical_account is not None
            and canonical_account != normalized_account
        ):
            continue
        position_type = str(row.get("position_type") or "").strip().upper()
        if position_type not in {"SPOT", "FUTURES", "LONG", "SHORT"}:
            raise ValueError("active portfolio reservation is malformed")
        is_futures = _is_futures_ptype(position_type)
        if canonical_account is not None and (
            is_futures != (canonical_account == "futures")
            or (
                canonical_account == "futures"
                and position_type not in {"LONG", "SHORT"}
            )
        ):
            raise ValueError(
                "active portfolio reservation wallet is malformed"
            )
        if (
            canonical_account is None
            and is_futures != (normalized_account == "futures")
        ):
            continue
        raw_status = row.get("status")
        if (
            not isinstance(raw_status, str)
            or raw_status not in _PORTFOLIO_RESERVATION_STATUSES
        ):
            raise ValueError("active portfolio reservation status is malformed")
        mode = str(row.get("mode") or "").strip().upper()
        if mode != "LIVE":
            raise ValueError("active portfolio reservation is malformed")
        try:
            created_at, created_dt = _trade_timestamp_db(
                row.get("created_at"), "reservation created_at"
            )
            expires_at, expires_dt = _trade_timestamp_db(
                row.get("expires_at"), "reservation expires_at"
            )
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                "active portfolio reservation timestamp is malformed"
            ) from exc
        if (
            row.get("created_at") != created_at
            or row.get("expires_at") != expires_at
            or expires_dt <= created_dt
        ):
            raise ValueError(
                "active portfolio reservation timestamp is malformed"
            )
        claim_extra = _strict_claim_extra_object(row.get("extra_json"))
        claim_entry_id = (
            claim_extra.get("entry_id") if claim_extra is not None else None
        )
        if not isinstance(claim_entry_id, str):
            raise ValueError(
                "active portfolio reservation claim generation is malformed"
            )
        if claim_entry_id.strip() != str(row.get("intent_id") or "").strip():
            if raw_status == "CONSUMED":
                continue
            raise ValueError(
                "active portfolio reservation claim generation is malformed"
            )
        notional = _optional_finite_db(row.get("notional_usdt"))
        symbol = str(row.get("symbol") or "").strip()
        intent = str(row.get("intent_id") or "").strip()
        if (
            position_type == "FUTURES"
            or notional is None
            or notional <= 0.0
            or not symbol
            or not intent
        ):
            raise ValueError("active portfolio reservation is malformed")
        journal_intent = row.get("journal_intent_id")
        if journal_intent is not None:
            if not _portfolio_reservation_matches_intent_db(
                row,
                intent_id=journal_intent,
                bot_name=row.get("journal_bot_name"),
                mode=row.get("journal_mode"),
                symbol=row.get("journal_symbol"),
                allowed_statuses=frozenset((raw_status,)),
            ):
                raise ValueError(
                    "active portfolio reservation order intent is malformed"
                )
            try:
                journal_direction = _required_text_db(
                    row.get("journal_direction"),
                    "order intent direction",
                    max_length=5,
                ).upper()
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "active portfolio reservation order intent is malformed"
                ) from exc
            expected_direction = (
                "LONG" if position_type == "SPOT" else position_type
            )
            if (
                row.get("journal_direction") != journal_direction
                or journal_direction not in {"LONG", "SHORT"}
                or journal_direction != expected_direction
            ):
                raise ValueError(
                    "active portfolio reservation order intent is malformed"
                )
        result.append({
            "intent_id": intent,
            "symbol": symbol,
            "side": position_type if position_type in {"LONG", "SHORT"} else "LONG",
            "notional_usdt": notional,
            "_status": raw_status,
            "_expires_dt": expires_dt,
        })
    return tuple(result)


def active_portfolio_reservations(account_type: str) -> tuple[dict, ...]:
    """Return validated ACTIVE LIVE reservations for one account wallet."""
    rows = _validated_active_portfolio_reservation_rows(account_type)
    return tuple({
        "intent_id": row["intent_id"],
        "symbol": row["symbol"],
        "side": row["side"],
        "notional_usdt": row["notional_usdt"],
    } for row in rows)


def portfolio_reservation_health_snapshot(account_type: str) -> dict:
    """Return bounded LIVE reservation freshness for one shared wallet."""
    try:
        rows = _validated_active_portfolio_reservation_rows(account_type)
        now = _utcnow()
        if not isinstance(now, datetime):
            raise ValueError("reservation health clock is invalid")
        overdue = [
            row for row in rows
            if row["_status"] == "ACTIVE" and row["_expires_dt"] <= now
        ]
        overdue_seconds = [
            max(0.0, (now - row["_expires_dt"]).total_seconds())
            for row in overdue
        ]
    except Exception as exc:
        return {
            "available": False,
            "ok": False,
            "component": "portfolio_reservations",
            "state": "invalid",
            "reason": "reservation_evidence_invalid",
            "error_type": type(exc).__name__,
        }
    active_count = sum(row["_status"] == "ACTIVE" for row in rows)
    consumed_count = sum(row["_status"] == "CONSUMED" for row in rows)
    return {
        "available": True,
        "ok": not overdue,
        "component": "portfolio_reservations",
        "state": "degraded" if overdue else "healthy",
        "reason": "active_reservation_overdue" if overdue else "",
        "tracked_count": len(rows),
        "active_count": active_count,
        "consumed_count": consumed_count,
        "overdue_active_count": len(overdue),
        "oldest_overdue_seconds": max(overdue_seconds, default=0.0),
        "overdue_intent_ids": [
            row["intent_id"] for row in overdue[:16]
        ],
    }


def release_portfolio_reservation(intent_id: str, status: str = "RELEASED") -> None:
    try:
        validated_intent_id = _causal_entry_id_db(intent_id, required=True)
    except (TypeError, ValueError) as exc:
        raise ValueError("portfolio reservation intent id is invalid") from exc
    if not isinstance(status, str):
        raise ValueError("portfolio reservation status is invalid")
    normalized_status = status.strip().upper()
    if normalized_status not in {"RELEASED", "CONSUMED"}:
        raise ValueError("portfolio reservation status must be RELEASED or CONSUMED")
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        reservation = conn.execute(
            "SELECT * FROM portfolio_reservations WHERE intent_id=?",
            (validated_intent_id,),
        ).fetchone()
        if reservation is None:
            conn.commit()
            return
        if not _portfolio_reservation_matches_intent_db(
            reservation,
            intent_id=validated_intent_id,
            bot_name=reservation["bot_name"],
            mode=reservation["mode"],
            symbol=reservation["symbol"],
            allowed_statuses=frozenset(("ACTIVE", normalized_status)),
        ):
            raise ValueError("portfolio reservation transition is malformed")
        if reservation["status"] == normalized_status:
            conn.commit()
            return
        updated = conn.execute(
            """UPDATE portfolio_reservations SET status=?
                 WHERE reservation_id=? AND intent_id=? AND status='ACTIVE'""",
            (
                normalized_status,
                reservation["reservation_id"],
                validated_intent_id,
            ),
        )
        if updated.rowcount != 1:
            raise ValueError("portfolio reservation transition lost generation")
        conn.commit()
    except sqlite3.OperationalError as exc:
        rollback_ok = _rollback_transaction_preserving(
            conn,
            exc,
            "portfolio reservation release",
        )
        missing_table = (
            "no such table: portfolio_reservations" in str(exc).lower()
        )
        if not missing_table or not rollback_ok:
            raise
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "portfolio reservation release",
        )
        raise


def persist_portfolio_evaluation(
    snapshot_id: str,
    snapshot,
    *,
    intent_id: str,
    bot_name: str,
    decision,
    mode: str,
) -> None:
    """Persist snapshot and admission evidence in one transaction."""
    validated_snapshot_id = _required_text_db(
        snapshot_id, "snapshot_id", max_length=64
    )
    validated_intent_id = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    validated_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if validated_bot not in _CANONICAL_BOTS:
        raise ValueError("bot_name is unknown")
    validated_mode = _required_text_db(mode, "mode", max_length=8).lower()
    if validated_mode not in {"disabled", "shadow", "enforce"}:
        raise ValueError("portfolio mode is unknown")

    if not isinstance(snapshot.known, bool):
        raise ValueError("snapshot known flag must be boolean")
    equity = _required_finite_float_db(
        snapshot.equity_usdt, "snapshot equity", minimum=0.0
    )
    free = _required_finite_float_db(
        snapshot.free_usdt, "snapshot free equity", minimum=0.0
    )
    if snapshot.known and equity <= 0.0:
        raise ValueError("known snapshot equity must be positive")
    if free > equity * (1.0 + 1e-9):
        raise ValueError("snapshot free equity exceeds total equity")
    if not isinstance(snapshot.asof, datetime):
        raise ValueError("snapshot timestamp must be a datetime")
    measured_at = snapshot.asof
    if measured_at.tzinfo is None:
        measured_at = measured_at.replace(tzinfo=timezone.utc)
    else:
        measured_at = measured_at.astimezone(timezone.utc)
    measured_at_text = measured_at.strftime("%Y-%m-%d %H:%M:%S")
    snapshot_reason = _bounded_text_db(
        snapshot.reason, "snapshot reason", max_length=500, allow_empty=True
    )

    try:
        raw_positions = tuple(snapshot.positions)
    except TypeError as exc:
        raise ValueError("snapshot positions must be iterable") from exc
    position_rows = []
    for position in raw_positions:
        symbol = _required_text_db(
            position.symbol, "position symbol", max_length=64
        )
        side = _required_text_db(
            position.side, "position side", max_length=8
        ).upper()
        if side not in {"LONG", "SHORT"}:
            raise ValueError("position side is unknown")
        notional = _required_finite_float_db(
            position.notional_usdt, "position notional", minimum=0.0
        )
        if notional <= 0.0:
            raise ValueError("position notional must be positive")
        cluster = _required_text_db(
            position.cluster, "position cluster", max_length=64
        )
        beta = _required_finite_float_db(position.beta, "position beta")
        position_rows.append(
            (validated_snapshot_id, symbol, side, notional, cluster, beta)
        )

    if not isinstance(decision.allowed, bool):
        raise ValueError("decision allowed flag must be boolean")
    if not isinstance(decision.shadow_allowed, bool):
        raise ValueError("decision shadow flag must be boolean")
    try:
        raw_reasons = tuple(decision.reasons)
    except TypeError as exc:
        raise ValueError("decision reasons must be iterable") from exc
    if isinstance(decision.reasons, (str, bytes)):
        raise ValueError("decision reasons must be a sequence of text values")
    reasons = tuple(
        _required_text_db(reason, "decision reason", max_length=256)
        for reason in raw_reasons
    )
    requested = _required_finite_float_db(
        decision.requested_notional, "requested notional", minimum=0.0
    )
    approved = _required_finite_float_db(
        decision.approved_notional, "approved notional", minimum=0.0
    )
    if approved > requested * (1.0 + 1e-9):
        raise ValueError("approved notional exceeds requested notional")
    if not decision.allowed and approved > 0.0:
        raise ValueError("blocked decision cannot approve notional")
    if validated_mode == "enforce" and decision.allowed != decision.shadow_allowed:
        raise ValueError("enforced decision conflicts with shadow decision")
    if validated_mode != "enforce" and not decision.allowed:
        raise ValueError("non-enforced decision must remain allowed")

    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """INSERT INTO portfolio_snapshot_header
               (snapshot_id, measured_at, equity_usdt, free_usdt, known, reason)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                validated_snapshot_id,
                measured_at_text,
                equity,
                free,
                int(snapshot.known),
                snapshot_reason,
            ),
        )
        for position_row in position_rows:
            conn.execute(
                """INSERT INTO portfolio_snapshot_positions
                   (snapshot_id, symbol, side, notional_usdt, cluster_name, beta)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                position_row,
            )
        conn.execute(
            """INSERT INTO portfolio_decisions
               (intent_id, snapshot_id, decided_at, mode, allowed,
                shadow_allowed, reasons_json, requested_usdt, approved_usdt)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                validated_intent_id,
                validated_snapshot_id,
                _utcnow_str(),
                validated_mode,
                int(decision.allowed),
                int(decision.shadow_allowed),
                json.dumps(list(reasons), allow_nan=False),
                requested,
                approved,
            ),
        )
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "portfolio evaluation persistence",
        )
        raise


_ORDER_INTENT_TRANSITIONS = {
    "PREPARED": {"SUBMITTING", "RECOVERY_REQUIRED"},
    "SUBMITTING": {"OPEN", "PARTIAL", "FILLED", "RECOVERY_REQUIRED"},
    "OPEN": {"PARTIAL", "CANCELING", "FILLED", "RECOVERY_REQUIRED"},
    "PARTIAL": {"PARTIAL", "CANCELING", "FILLED", "RECOVERY_REQUIRED"},
    "CANCELING": {"CANCELED", "RECOVERY_REQUIRED"},
    "CANCELED": {"FALLBACK_SUBMITTING", "FINALIZED", "RECOVERY_REQUIRED"},
    "FALLBACK_SUBMITTING": {"FILLED", "RECOVERY_REQUIRED"},
    "FILLED": {"FINALIZED", "RECOVERY_REQUIRED"},
    "RECOVERY_REQUIRED": {"PARTIAL", "CANCELED", "FILLED"},
    "FINALIZED": set(),
}


def _optional_order_reference_db(
    value,
    field_name: str,
    *,
    max_length: int,
) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{field_name} must be text or an integer")
    return _required_text_db(str(value), field_name, max_length=max_length)


def _optional_nonnegative_finite_db(value, field_name: str) -> float | None:
    if value is None:
        return None
    return _required_finite_float_db(value, field_name, minimum=0.0)


def _persisted_optional_order_reference_db(
    value,
    field_name: str,
    *,
    max_length: int,
) -> str | None:
    normalized = _optional_order_reference_db(
        value,
        field_name,
        max_length=max_length,
    )
    if value is not None and str(value) != normalized:
        raise ValueError(f"{field_name} is not normalized")
    return normalized


def _persisted_optional_text_db(
    value,
    field_name: str,
    *,
    max_length: int,
) -> str | None:
    if value is None:
        return None
    normalized = _required_text_db(
        value,
        field_name,
        max_length=max_length,
    )
    if value != normalized:
        raise ValueError(f"{field_name} is not normalized")
    return normalized


def _validated_persisted_fallback_evidence_db(
    row,
) -> tuple[float, float, bool, float]:
    amount = _required_finite_float_db(
        row["fallback_filled_amount"],
        "persisted fallback_filled_amount",
        minimum=0.0,
    )
    notional = _required_finite_float_db(
        row["fallback_filled_notional"],
        "persisted fallback_filled_notional",
        minimum=0.0,
    )
    notional_complete = row["fallback_notional_complete"]
    if notional_complete not in (0, 1):
        raise ValueError(
            "persisted fallback_notional_complete must be boolean"
        )
    fee = _required_finite_float_db(
        row["fallback_fee_usdt"],
        "persisted fallback_fee_usdt",
        minimum=0.0,
    )
    return amount, notional, bool(notional_complete), fee


def _validate_fallback_components_within_aggregate_db(
    fallback_amount: float,
    fallback_notional: float,
    fallback_fee: float,
    *,
    total_amount: float,
    total_notional: float,
    total_fee: float,
) -> None:
    if (
        fallback_amount > total_amount
        or fallback_notional > total_notional
        or fallback_fee > total_fee
    ):
        raise ValueError("persisted fallback evidence exceeds aggregate totals")


def _required_recovery_error_db(value) -> str:
    if not isinstance(value, str):
        raise ValueError("recovery error must be text")
    text = value.strip()
    if not text:
        raise ValueError("recovery error is required")
    return text[:500]


def create_order_intent(
    intent_id: str,
    *,
    bot_name: str,
    mode: str,
    symbol: str,
    direction: str,
    target_amount: float,
    target_price: float | None,
    client_order_id: str,
    episode_prepare=None,
    markout_venue: str | None = None,
    deadline_monotonic: float | None = None,
) -> None:
    """Persist PREPARED before any exchange order is submitted."""
    validated_intent_id = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    validated_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if validated_bot not in _CANONICAL_BOTS:
        raise ValueError("order intent bot_name is unknown")
    normalized_mode = _required_text_db(
        mode, "mode", max_length=8
    ).upper()
    if normalized_mode not in {"LIVE", "SIM"}:
        raise ValueError("order intent mode must be LIVE or SIM")
    if deadline_monotonic is not None and (validated_bot, normalized_mode) != ("FUTURES", "LIVE"):
        raise ValueError("bounded intent preparation requires LIVE FUTURES")
    markout_origin = None
    if markout_venue is not None:
        if normalized_mode != "LIVE" or validated_bot not in {"CROSS", "FUTREND", "FUTURES"}:
            raise ValueError("swap markout origin requires a LIVE futures intent")
        markout_origin = _swap_markout_origin_payload_db(markout_venue)
    validated_symbol = _required_text_db(symbol, "symbol", max_length=64)
    validated_direction = _required_text_db(
        direction, "direction", max_length=5
    ).upper()
    if validated_direction not in {"LONG", "SHORT"}:
        raise ValueError("order intent direction must be LONG or SHORT")
    amount = _required_finite_float_db(target_amount, "target_amount")
    if amount <= 0.0:
        raise ValueError("target_amount must be positive")
    if target_price is None:
        normalized_target_price = None
    else:
        normalized_target_price = _required_finite_float_db(
            target_price, "target_price"
        )
        if normalized_target_price <= 0.0:
            raise ValueError("target_price must be positive when provided")
    validated_client_order_id = _required_text_db(
        client_order_id, "client_order_id", max_length=32
    )
    now = _utcnow_str()
    conn = (get_connection() if deadline_monotonic is None else
            _idle_tight_connection(deadline=deadline_monotonic, operation="order intent preparation"))
    episode_insert = None
    if validated_bot == 'FUTREND' and normalized_mode == 'LIVE':
        if episode_prepare is None:
            raise ValueError('actual FUTREND LIVE episode preparation required')
        from core.futrend_episode_intent_v1 import (preflight_actual_episode_intent,
            insert_actual_episode_intent_db)
        preflight_actual_episode_intent(episode_prepare, conn)
        episode_insert = insert_actual_episode_intent_db
    elif episode_prepare is not None:
        raise ValueError('episode preparation only applies to FUTREND LIVE')

    def _begin() -> None:
        if deadline_monotonic is None:
            conn.execute("BEGIN IMMEDIATE")
        else:
            _begin_live_futures_telemetry_write(conn, deadline_monotonic)

    def _commit() -> None:
        if deadline_monotonic is None:
            conn.commit()
        else:
            # A successful commit is durable even if completion crosses the deadline.
            _commit_live_futures_telemetry_write(conn, deadline_monotonic)

    def _insert() -> None:
        previous_sync = _enable_full_sync_for_venue_boundary(conn)
        primary_error = None
        try:
            _begin()
            no_send_ticket = _observe_no_send_db('begin', conn, 'create_order_intent')
            try:
                reservation = conn.execute(
                    "SELECT * FROM portfolio_reservations WHERE intent_id=?",
                    (validated_intent_id,),
                ).fetchone()
            except sqlite3.OperationalError as exc:
                if (
                    "no such table: portfolio_reservations"
                    not in str(exc).lower()
                ):
                    raise
                reservation = None
            if reservation is not None:
                if not _portfolio_reservation_matches_intent_db(
                    reservation,
                    intent_id=validated_intent_id,
                    bot_name=validated_bot,
                    mode=normalized_mode,
                    symbol=validated_symbol,
                    allowed_statuses=frozenset(("ACTIVE",)),
                ):
                    raise ValueError(
                        "portfolio reservation does not match new order intent"
                    )
                claim = conn.execute(
                    """SELECT bot_name, symbol, position_type, state,
                              extra_json
                         FROM bot_open_positions
                        WHERE bot_name=? AND symbol=?""",
                    (reservation["bot_name"], reservation["symbol"]),
                ).fetchone()
                if claim is None or not _portfolio_claim_matches_intent_db(
                    claim,
                    intent_id=validated_intent_id,
                    bot_name=validated_bot,
                    symbol=validated_symbol,
                    direction=validated_direction,
                ):
                    raise ValueError(
                        "portfolio reservation claim does not match "
                        "new order intent"
                    )
            collision = conn.execute(
                """SELECT 1 FROM main.order_intents
                     WHERE client_order_id=? OR fallback_client_order_id=?
                     LIMIT 1""",
                (validated_client_order_id, validated_client_order_id),
            ).fetchone()
            if collision is not None:
                raise ValueError(
                    "order intent or client order id already exists"
                )
            conn.execute(
                """INSERT INTO main.order_intents
                   (intent_id, bot_name, mode, symbol, direction, target_amount,
                     target_price, client_order_id, fallback_client_order_id,
                     fallback_exchange_order_id, fallback_filled_amount,
                     fallback_filled_notional, fallback_notional_complete,
                     fallback_fee_usdt,
                     status, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, 0, 0, 0, 0,
                           'PREPARED', ?, ?)""",
                (
                    validated_intent_id, validated_bot, normalized_mode,
                    validated_symbol, validated_direction,
                    amount, normalized_target_price, validated_client_order_id,
                    now, now,
                ),
            )
            if deadline_monotonic is not None:
                expires = _time.time() + max(0.0, deadline_monotonic - _time.monotonic())
                conn.execute(
                    "UPDATE main.order_intents SET pre_submit_deadline_epoch=? WHERE intent_id=?",
                    (expires, validated_intent_id),
                )
            if episode_insert is not None:
                episode_insert(conn, episode_prepare, intent_id=validated_intent_id,
                    symbol=validated_symbol, client_order_id=validated_client_order_id, created_at=now)
            if markout_origin is not None:
                _persist_execution_tca_stage(
                    conn, validated_intent_id, now, "markout_origin", markout_origin
                )
            _observe_no_send_db('prepare_commit', conn, no_send_ticket)
            _commit()
            _observe_no_send_db('committed', conn, no_send_ticket)
        except BaseException as exc:
            primary_error = exc
            _rollback_order_intent_transaction(
                conn, exc, "order-intent creation", tight=deadline_monotonic is not None,
            )
            raise
        finally:
            _restore_sync_after_venue_boundary(
                conn,
                previous_sync,
                primary_error,
            )
    try:
        _insert()
    except sqlite3.OperationalError as exc:
        # Test harnesses and in-place upgrades can retain a thread-local
        # connection whose init flag predates this migration. Self-heal this
        # one critical journal table before any exchange submission.
        error_text = str(exc).lower()
        missing_table = error_text in (
            "no such table: order_intents",
            "no such table: main.order_intents",
        )
        missing_mode = "no column named mode" in error_text
        missing_pre_submit = "no such column: pre_submit_deadline_epoch" in error_text
        missing_fallback = (
            "no column named fallback_client_order_id" in error_text
            or "no such column: fallback_client_order_id" in error_text
        )
        missing_fallback_evidence = any(
            f"no column named {column_name}" in error_text
            or f"no such column: {column_name}" in error_text
            for column_name in (
                "fallback_exchange_order_id",
                "fallback_filled_amount",
                "fallback_filled_notional",
                "fallback_notional_complete",
                "fallback_fee_usdt",
            )
        )
        if not (
            missing_table
            or missing_mode
            or missing_fallback
            or missing_fallback_evidence
            or missing_pre_submit
        ):
            raise
        try:
            cleanup_confirmed = not bool(conn.in_transaction)
        except BaseException as state_error:
            try:
                exc.add_note(
                    "confirm order-intent create cleanup before self-heal: "
                    f"{type(state_error).__name__}: {state_error}"
                )
            except BaseException:
                pass
            raise exc.with_traceback(exc.__traceback__)
        if not cleanup_confirmed:
            raise

        try:
            if deadline_monotonic is not None:
                _begin()
            if missing_table:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS order_intents (
                        intent_id TEXT PRIMARY KEY, bot_name TEXT NOT NULL,
                        mode TEXT NOT NULL DEFAULT 'UNKNOWN',
                        symbol TEXT NOT NULL, direction TEXT NOT NULL,
                        target_amount REAL NOT NULL, target_price REAL,
                        client_order_id TEXT NOT NULL UNIQUE,
                        fallback_client_order_id TEXT,
                        fallback_exchange_order_id TEXT,
                        exchange_order_id TEXT, status TEXT NOT NULL,
                        filled_amount REAL NOT NULL DEFAULT 0,
                        filled_notional REAL NOT NULL DEFAULT 0,
                        fee_usdt REAL NOT NULL DEFAULT 0,
                        fallback_filled_amount REAL NOT NULL DEFAULT 0,
                        fallback_filled_notional REAL NOT NULL DEFAULT 0,
                        fallback_notional_complete INTEGER NOT NULL DEFAULT 0,
                        fallback_fee_usdt REAL NOT NULL DEFAULT 0,
                        pre_submit_deadline_epoch REAL,
                        last_error TEXT,
                        created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                    )""")
            else:
                columns = {
                    str(row[1])
                    for row in conn.execute("PRAGMA table_info(order_intents)")
                }
                if "mode" not in columns:
                    conn.execute(
                        "ALTER TABLE order_intents "
                        "ADD COLUMN mode TEXT NOT NULL DEFAULT 'UNKNOWN'"
                    )
                if "fallback_client_order_id" not in columns:
                    conn.execute(
                        "ALTER TABLE order_intents "
                        "ADD COLUMN fallback_client_order_id TEXT"
                    )
                fallback_evidence_columns = {
                    "fallback_exchange_order_id": "TEXT",
                    "fallback_filled_amount": "REAL NOT NULL DEFAULT 0",
                    "fallback_filled_notional": "REAL NOT NULL DEFAULT 0",
                    "fallback_notional_complete": "INTEGER NOT NULL DEFAULT 0",
                    "fallback_fee_usdt": "REAL NOT NULL DEFAULT 0",
                }
                if missing_pre_submit:
                    fallback_evidence_columns["pre_submit_deadline_epoch"] = "REAL"
                for column_name, declaration in fallback_evidence_columns.items():
                    if column_name not in columns:
                        conn.execute(
                            f"ALTER TABLE order_intents ADD COLUMN "
                            f"{column_name} {declaration}"
                        )
            conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS "
                "idx_order_intents_fallback_client_id "
                "ON order_intents(fallback_client_order_id) "
                "WHERE fallback_client_order_id IS NOT NULL"
            )
            _commit()
        except BaseException as repair_error:
            _rollback_order_intent_transaction(
                conn, repair_error, "order-intent schema self-heal", tight=deadline_monotonic is not None,
            )
            raise
        try:
            _insert()
        except sqlite3.IntegrityError as duplicate_exc:
            raise ValueError(
                "order intent or client order id already exists"
            ) from duplicate_exc
    except sqlite3.IntegrityError as exc:
        raise ValueError("order intent or client order id already exists") from exc


def transition_order_intent(
    intent_id: str,
    status: str,
    *,
    exchange_order_id=None,
    filled_amount=None,
    filled_notional=None,
    fee_usdt=None,
    error=None,
    fallback_client_order_id=None,
    release_terminal_zero_claim: bool = False,
    deadline_monotonic: float | None = None,
    recover_before_submission: bool = False,
    reject_before_dispatch: bool = False,
) -> None:
    """Atomically apply one valid order-intent state transition."""
    validated_intent_id = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    target = _required_text_db(status, "status", max_length=32).upper()
    if target not in _ORDER_INTENT_TRANSITIONS:
        raise ValueError(f"unknown order intent status: {status!r}")
    exchange_id = _optional_order_reference_db(
        exchange_order_id,
        "exchange_order_id",
        max_length=128,
    )
    if fallback_client_order_id is None:
        fallback_id = None
    else:
        fallback_id = _required_text_db(
            fallback_client_order_id,
            "fallback_client_order_id",
            max_length=32,
        )
    if target == "FALLBACK_SUBMITTING" and fallback_id is None:
        raise ValueError("fallback client order id is required")
    if fallback_id is not None and target != "FALLBACK_SUBMITTING":
        raise ValueError(
            "fallback client order id may only be set when fallback starts"
        )
    if not isinstance(release_terminal_zero_claim, bool):
        raise ValueError("release_terminal_zero_claim must be boolean")
    if release_terminal_zero_claim and target != "FINALIZED":
        raise ValueError(
            "terminal zero-fill claim release requires FINALIZED target"
        )
    normalized_filled_amount = _optional_nonnegative_finite_db(
        filled_amount, "filled_amount"
    )
    normalized_filled_notional = _optional_nonnegative_finite_db(
        filled_notional, "filled_notional"
    )
    normalized_fee_usdt = _optional_nonnegative_finite_db(
        fee_usdt, "fee_usdt"
    )
    recovery_transition_error = (
        _required_recovery_error_db(error)
        if target == "RECOVERY_REQUIRED"
        else None
    )
    bounded = deadline_monotonic is not None
    dispatch_recovery = reject_before_dispatch and target == "RECOVERY_REQUIRED"
    dispatch_no_wait = reject_before_dispatch and target == "FINALIZED"
    zero_fill_rejection = (
        (bounded or recover_before_submission or dispatch_no_wait)
        and target == "FINALIZED" and release_terminal_zero_claim
    )
    if reject_before_dispatch and (
        bounded or recover_before_submission or not (zero_fill_rejection or dispatch_recovery)
    ):
        raise ValueError("invalid pre-dispatch rejection transition")
    if recover_before_submission and (bounded or target != "RECOVERY_REQUIRED" and not zero_fill_rejection):
        raise ValueError("invalid pre-submit recovery transition")
    if bounded and target != "SUBMITTING" and not zero_fill_rejection:
        raise ValueError("bounded transition requires submission or a prepared zero-fill rejection")
    if dispatch_no_wait:
        # SUBMITTING already used this thread's validated journal handle.
        # One immediate attempt can close the journal after an expired quote.
        conn = getattr(_tight_conn_local, "conn", None)
        if conn is None or conn.in_transaction:
            raise RuntimeError("dispatch rejection requires an idle journal connection")
        conn.execute("PRAGMA busy_timeout=0").close()
        verify_sqlite_rw_policy(conn)
    else:
        conn = (_idle_tight_connection(deadline=deadline_monotonic, operation="order intent transition")
                if bounded else get_connection())
    durable_venue_boundary = target in {
        "SUBMITTING",
        "CANCELING",
        "FALLBACK_SUBMITTING",
        "RECOVERY_REQUIRED",
    }
    previous_sync = (
        _enable_full_sync_for_venue_boundary(conn)
        if durable_venue_boundary or zero_fill_rejection
        else None
    )
    primary_error = None
    try:
        if bounded:
            _begin_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.execute("BEGIN IMMEDIATE")
        no_send_ticket = _observe_no_send_db('begin', conn, 'transition_order_intent')
        row = conn.execute(
            "SELECT * FROM order_intents WHERE intent_id=?", (validated_intent_id,)
        ).fetchone()
        if row is None:
            raise ValueError("order intent does not exist")
        if (bounded or recover_before_submission or reject_before_dispatch) and (
            row["bot_name"], row["mode"]
        ) != ("FUTURES", "LIVE"):
            raise ValueError("bounded order intent transition requires a LIVE FUTURES intent")
        pending_deadline = (row["pre_submit_deadline_epoch"]
                            if "pre_submit_deadline_epoch" in row.keys() else None)
        if recover_before_submission and (
            type(pending_deadline) not in (int, float)
            or not math.isfinite(pending_deadline)
            or pending_deadline <= 0.0
            or pending_deadline > _time.time()
        ):
            raise ValueError("pre-submit recovery requires an expired durable deadline")
        persisted_target_amount = _required_finite_float_db(
            row["target_amount"],
            "persisted target_amount",
            minimum=0.0,
        )
        if persisted_target_amount <= 0.0:
            raise ValueError("persisted target_amount must be positive")
        persisted_filled_amount = _required_finite_float_db(
            row["filled_amount"],
            "persisted filled_amount",
            minimum=0.0,
        )
        persisted_filled_notional = _required_finite_float_db(
            row["filled_notional"],
            "persisted filled_notional",
            minimum=0.0,
        )
        persisted_fee_usdt = _required_finite_float_db(
            row["fee_usdt"],
            "persisted fee_usdt",
            minimum=0.0,
        )
        current = str(row["status"])
        if reject_before_dispatch and conn.execute(
            "SELECT 1 FROM order_intent_recovery_state WHERE intent_id=?", (validated_intent_id,),
        ).fetchone() is not None:
            raise ValueError("venue reconciliation already owns this intent")
        if dispatch_recovery:
            if current != "SUBMITTING" or pending_deadline is not None:
                raise ValueError("dispatch recovery requires the original SUBMITTING checkpoint")
        elif recover_before_submission:
            allowed = {"RECOVERY_REQUIRED"} if zero_fill_rejection else {"PREPARED", "RECOVERY_REQUIRED"}
            if current not in allowed:
                raise ValueError("pre-submit recovery lost dispatch ownership")
        elif zero_fill_rejection:
            expected = "SUBMITTING" if reject_before_dispatch else "PREPARED"
            if current != expected:
                raise ValueError(f"pre-dispatch rejection requires a {expected} intent")
        elif target not in _ORDER_INTENT_TRANSITIONS.get(current, set()):
            raise ValueError(f"invalid order intent transition {current} -> {target}")
        if current == "RECOVERY_REQUIRED" and target == "PARTIAL":
            if (
                normalized_filled_amount is None
                or normalized_filled_notional is None
            ):
                raise ValueError(
                    "recovery partial fill requires explicit fill evidence"
                )
            if normalized_filled_amount <= 0.0:
                raise ValueError(
                    "recovery partial fill amount must be positive"
                )
        recovery_resolution_error = None
        if target == "CANCELED":
            if (
                normalized_filled_amount is None
                or normalized_filled_notional is None
            ):
                raise ValueError(
                    "cancellation requires explicit fill evidence"
                )
        if current == "RECOVERY_REQUIRED" and target == "CANCELED":
            recovery_resolution_error = _required_text_db(
                error,
                "recovery cancellation error",
                max_length=500,
            )
        current_exchange_id = _persisted_optional_order_reference_db(
            row["exchange_order_id"],
            "persisted exchange_order_id",
            max_length=128,
        )
        persisted_fallback_client_id = _persisted_optional_text_db(
            row["fallback_client_order_id"],
            "persisted fallback_client_order_id",
            max_length=32,
        )
        persisted_fallback_exchange_id = (
            _persisted_optional_order_reference_db(
                row["fallback_exchange_order_id"],
                "persisted fallback_exchange_order_id",
                max_length=128,
            )
        )
        (
            persisted_fallback_amount,
            persisted_fallback_notional,
            persisted_fallback_notional_complete,
            persisted_fallback_fee,
        ) = _validated_persisted_fallback_evidence_db(row)
        _validate_fallback_components_within_aggregate_db(
            persisted_fallback_amount,
            persisted_fallback_notional,
            persisted_fallback_fee,
            total_amount=persisted_filled_amount,
            total_notional=persisted_filled_notional,
            total_fee=persisted_fee_usdt,
        )
        is_journaled_fallback_fill = (
            persisted_fallback_client_id is not None
            and target == "FILLED"
        )
        if is_journaled_fallback_fill and exchange_id is None:
            if persisted_fallback_exchange_id is None:
                raise ValueError("fallback exchange order id is required")
            exchange_id = str(persisted_fallback_exchange_id)
        exchange_id_changes = (
            exchange_id is not None
            and current_exchange_id is not None
            and exchange_id != str(current_exchange_id)
        )
        if exchange_id_changes and not is_journaled_fallback_fill:
            raise ValueError("order intent exchange_order_id cannot change")
        fallback_exchange_id_to_set = None
        if is_journaled_fallback_fill and exchange_id is not None:
            if (
                persisted_fallback_exchange_id is not None
                and exchange_id != str(persisted_fallback_exchange_id)
            ):
                raise ValueError("fallback exchange order id cannot change")
            if exchange_id_changes or current_exchange_id is None:
                fallback_exchange_id_to_set = exchange_id
        monotonic_fields = (
            (
                "filled_amount",
                normalized_filled_amount,
                persisted_filled_amount,
            ),
            (
                "filled_notional",
                normalized_filled_notional,
                persisted_filled_notional,
            ),
            ("fee_usdt", normalized_fee_usdt, persisted_fee_usdt),
        )
        for field_name, new_value, persisted_value in monotonic_fields:
            if new_value is not None and new_value < persisted_value:
                raise ValueError(
                    f"order intent evidence {field_name} cannot decrease"
                )
        effective_filled_amount = (
            normalized_filled_amount
            if normalized_filled_amount is not None
            else persisted_filled_amount
        )
        effective_filled_notional = (
            normalized_filled_notional
            if normalized_filled_notional is not None
            else persisted_filled_notional
        )
        if (
            effective_filled_amount <= 0.0
            and effective_filled_notional > 0.0
            and not (target == "FINALIZED" and current == "CANCELED")
        ):
            raise ValueError(
                "fill notional requires positive fill amount"
            )
        if target == "PARTIAL" and effective_filled_amount <= 0.0:
            raise ValueError(
                "partial order intent requires positive fill amount"
            )
        if target == "PARTIAL":
            target_amount = persisted_target_amount
            fill_tolerance = max(1e-12, target_amount * 1e-9)
            if effective_filled_amount >= target_amount - fill_tolerance:
                raise ValueError(
                    "partial order intent must remain below target amount"
                )
        if target == "FILLED" or (target == "FINALIZED" and current == "FILLED"):
            target_amount = persisted_target_amount
            fill_tolerance = max(1e-12, target_amount * 1e-9)
            if (
                effective_filled_amount < target_amount - fill_tolerance
                or effective_filled_amount > target_amount + fill_tolerance
                or effective_filled_notional <= 0.0
            ):
                raise ValueError(
                    "filled order intent requires target amount and notional"
                )
        if (
            target == "FILLED"
            and exchange_id is None
            and current_exchange_id is None
        ):
            raise ValueError("filled order intent requires order id")
        if target == "FINALIZED" and current == "CANCELED":
            has_fill = effective_filled_amount > 0.0
            has_notional = effective_filled_notional > 0.0
            if has_fill != has_notional:
                raise ValueError(
                    "canceled fill notional must match fill amount evidence"
                )
            target_amount = persisted_target_amount
            fill_tolerance = max(1e-12, target_amount * 1e-9)
            if effective_filled_amount > target_amount + fill_tolerance:
                raise ValueError("canceled order intent exceeds target amount")
        if (zero_fill_rejection or recover_before_submission or dispatch_recovery) and (
            exchange_id is not None
            or current_exchange_id is not None
            or persisted_fallback_client_id is not None
            or persisted_fallback_exchange_id is not None
            or persisted_fallback_notional_complete
            or any((persisted_filled_amount, persisted_filled_notional, persisted_fee_usdt,
                    persisted_fallback_amount, persisted_fallback_notional, persisted_fallback_fee,
                    effective_filled_amount, effective_filled_notional, normalized_fee_usdt))
        ):
            raise ValueError("pre-submit recovery requires an intent without venue evidence")
        delete_terminal_zero_claim = False
        if release_terminal_zero_claim:
            if (
                (current != "CANCELED" and not zero_fill_rejection)
                or effective_filled_amount != 0.0
                or effective_filled_notional != 0.0
            ):
                raise ValueError(
                    "claim release requires canceled terminal zero-fill intent"
                )
            claim_base = _base_symbol(row["symbol"])
            if not claim_base:
                raise ValueError("order intent symbol is invalid")
            claim = conn.execute(
                """SELECT symbol, state, amount, invested_usdt, extra_json, position_type,
                          opened_at
                     FROM bot_open_positions
                    WHERE bot_name=? AND symbol=?""",
                (row["bot_name"], claim_base),
            ).fetchone()
            if claim is not None:
                reservation = conn.execute(
                    """SELECT bot_name, symbol, created_at
                         FROM portfolio_reservations
                    WHERE intent_id=?""",
                    (validated_intent_id,),
                ).fetchone()
                claim_extra = _strict_claim_extra_object(claim["extra_json"])
                exact_generation = (
                    isinstance(claim_extra, dict)
                    and claim_extra.get("entry_id") == validated_intent_id
                )
                legacy_generation = (
                    isinstance(claim_extra, dict)
                    and not claim_extra
                    and reservation is not None
                    and reservation["bot_name"] == row["bot_name"]
                    and _base_symbol(reservation["symbol"]) == claim_base
                    and reservation["created_at"] == claim["opened_at"]
                )
                claim_state = str(claim["state"]).strip().upper()
                try:
                    claim_amount = float(claim["amount"])
                    claim_invested = float(claim["invested_usdt"])
                except (TypeError, ValueError, OverflowError):
                    claim_amount = claim_invested = math.nan
                placeholder_claim = (
                    claim_state == "CLAIMING"
                    and claim_amount == 0.0
                    and claim_invested == 0.0
                )
                provisional_open_claim = (
                    claim_state == "OPEN"
                    and claim_amount > 0.0
                    and claim_invested > 0.0
                    and isinstance(claim_extra, dict)
                    and claim_extra.get("provisional") is True
                )
                if not (
                    (
                        exact_generation
                        and (placeholder_claim or provisional_open_claim)
                    )
                    or (legacy_generation and placeholder_claim)
                ):
                    raise ValueError(
                        "terminal zero-fill claim generation does not match intent"
                    )
                delete_terminal_zero_claim = placeholder_claim
                if recover_before_submission and provisional_open_claim:
                    if not (
                        claim_extra.get("claim_release_pending") is True
                        and claim_extra.get("futures_pre_submit_release_v1") == validated_intent_id
                        and claim_extra.get("futures_entry_client_order_id") == row["client_order_id"]
                        and claim["position_type"] == row["direction"]
                        and claim_extra.get("entry_price_unverified") is True
                        and _required_finite_float_db(
                            claim_extra.get("futures_entry_observed_amount"), "observed entry fill",
                        ) == 0.0
                        and _required_finite_float_db(
                            claim_extra.get("pending_close_filled_amount", 0.0), "observed close fill",
                        ) == 0.0
                        and not any(claim_extra.get(key) for key in (
                            "futures_entry_order_id", "pending_close_order_id", "claim_conflict",
                            "entry_basis_pending_closes", "accounting_pending_partials",
                            "unpriced_external_partials", "verified_flat_pending_accounting",
                            "accounting_pending", "accounting_already_booked",
                        ))
                    ):
                        raise ValueError("pre-submit recovery claim lacks the staged release")
                    delete_terminal_zero_claim = True
        if fallback_id is not None:
            collision = conn.execute(
                """SELECT 1 FROM order_intents
                     WHERE client_order_id=? OR fallback_client_order_id=?
                     LIMIT 1""",
                (fallback_id, fallback_id),
            ).fetchone()
            if collision is not None:
                raise ValueError("fallback client order id already exists")
        reservation_status = None
        if target == "FINALIZED":
            reservation_status = (
                "RELEASED" if effective_filled_amount == 0.0 else "CONSUMED"
            )
            try:
                reservation = conn.execute(
                    "SELECT * FROM portfolio_reservations WHERE intent_id=?",
                    (validated_intent_id,),
                ).fetchone()
            except sqlite3.OperationalError as exc:
                if "no such table: portfolio_reservations" not in str(exc).lower():
                    raise
                reservation = None
            if reservation is not None and not (
                _portfolio_reservation_matches_intent_db(
                    reservation,
                    intent_id=row["intent_id"],
                    bot_name=row["bot_name"],
                    mode=row["mode"],
                    symbol=row["symbol"],
                    allowed_statuses=frozenset(("ACTIVE", reservation_status)),
                )
            ):
                raise ValueError(
                    "portfolio reservation does not match finalized intent"
                )
            if reservation is not None and effective_filled_amount > 0.0:
                claim = conn.execute(
                    """SELECT bot_name, symbol, position_type, state,
                              extra_json
                         FROM bot_open_positions
                        WHERE bot_name=? AND symbol=?""",
                    (reservation["bot_name"], reservation["symbol"]),
                ).fetchone()
                if claim is None or not _portfolio_claim_matches_intent_db(
                    claim,
                    intent_id=row["intent_id"],
                    bot_name=row["bot_name"],
                    symbol=row["symbol"],
                    direction=row["direction"],
                ):
                    raise ValueError(
                        "portfolio reservation claim does not match "
                        "finalized intent"
                    )
        intent_updated = conn.execute(
            """UPDATE order_intents
                  SET status=?, exchange_order_id=COALESCE(?, exchange_order_id),
                      fallback_client_order_id=COALESCE(
                          ?, fallback_client_order_id
                      ),
                      fallback_exchange_order_id=COALESCE(
                          ?, fallback_exchange_order_id
                      ),
                      filled_amount=COALESCE(?, filled_amount),
                      filled_notional=COALESCE(?, filled_notional),
                      fee_usdt=COALESCE(?, fee_usdt), last_error=?, updated_at=?
                WHERE intent_id=? AND status=?""",
            (
                target,
                exchange_id,
                fallback_id,
                fallback_exchange_id_to_set,
                normalized_filled_amount,
                normalized_filled_notional,
                normalized_fee_usdt,
                (
                    recovery_resolution_error
                    if recovery_resolution_error is not None
                    else (
                        recovery_transition_error
                        if recovery_transition_error is not None
                        else (str(error)[:500] if error is not None else None)
                    )
                ),
                _utcnow_str(),
                validated_intent_id,
                current,
            ),
        )
        if intent_updated.rowcount != 1:
            raise ValueError("order intent transition lost generation")
        if dispatch_recovery:
            conn.execute(
                "UPDATE order_intents SET pre_submit_deadline_epoch=? WHERE intent_id=?",
                (_time.time(), validated_intent_id),
            ).close()
        elif pending_deadline is not None and not (
            recover_before_submission and target == "RECOVERY_REQUIRED"
        ):
            conn.execute(
                "UPDATE order_intents SET pre_submit_deadline_epoch=NULL WHERE intent_id=?",
                (validated_intent_id,),
            ).close()
        if (
            reservation_status is not None
            and reservation is not None
            and reservation["status"] == "ACTIVE"
        ):
            reservation_updated = conn.execute(
                """UPDATE portfolio_reservations SET status=?
                     WHERE intent_id=? AND status='ACTIVE'""",
                (reservation_status, validated_intent_id),
            )
            if reservation_updated.rowcount != 1:
                raise ValueError(
                    "portfolio reservation transition lost generation"
                )
        if delete_terminal_zero_claim:
            _assert_no_physical_claim_delete_db(conn, row["bot_name"], claim_base)
            deleted = conn.execute(
                """DELETE FROM bot_open_positions
                    WHERE bot_name=? AND symbol=?""",
                (row["bot_name"], claim_base),
            )
            if deleted.rowcount != 1:
                raise ValueError("terminal zero-fill claim release lost generation")
        _observe_no_send_db('prepare_commit', conn, no_send_ticket)
        if bounded:
            _commit_live_futures_telemetry_write(conn, deadline_monotonic)
        else:
            conn.commit()
        _observe_no_send_db('committed', conn, no_send_ticket)
    except sqlite3.IntegrityError as exc:
        _rollback_order_intent_transaction(
            conn,
            exc,
            "order-intent transition",
            tight=bounded or dispatch_no_wait,
        )
        translated_error = ValueError("order intent identifiers conflict")
        primary_error = translated_error
        raise translated_error from exc
    except BaseException as exc:
        primary_error = exc
        _rollback_order_intent_transaction(
            conn,
            exc,
            "order-intent transition",
            tight=bounded or dispatch_no_wait,
        )
        raise
    finally:
        if previous_sync is not None:
            _restore_sync_after_venue_boundary(
                conn,
                previous_sync,
                primary_error,
            )


def record_order_intent_fallback_evidence(
    intent_id: str,
    *,
    fallback_exchange_order_id=None,
    fallback_filled_amount,
    fallback_filled_notional,
    fallback_notional_complete,
    fallback_fee_usdt,
    error,
) -> dict:
    """Atomically persist cumulative fallback evidence and aggregate totals."""
    validated_recovery_error = _required_recovery_error_db(error)
    validated_intent_id = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    fallback_exchange_id = _optional_order_reference_db(
        fallback_exchange_order_id,
        "fallback_exchange_order_id",
        max_length=128,
    )
    observed_amount = _required_finite_float_db(
        fallback_filled_amount,
        "fallback_filled_amount",
        minimum=0.0,
    )
    observed_notional = _required_finite_float_db(
        fallback_filled_notional,
        "fallback_filled_notional",
        minimum=0.0,
    )
    if not isinstance(fallback_notional_complete, bool):
        raise ValueError("fallback_notional_complete must be boolean")
    if observed_amount <= 0.0 and observed_notional > 0.0:
        raise ValueError(
            "fallback fill notional requires positive fill amount"
        )
    if (
        fallback_notional_complete
        and observed_amount > 0.0
        and observed_notional <= 0.0
    ):
        raise ValueError(
            "complete fallback fill notional must be positive"
        )
    observed_fee = _required_finite_float_db(
        fallback_fee_usdt,
        "fallback_fee_usdt",
        minimum=0.0,
    )
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT * FROM order_intents WHERE intent_id=?",
            (validated_intent_id,),
        ).fetchone()
        if row is None:
            raise ValueError("order intent does not exist")
        current = str(row["status"])
        if current not in {"FALLBACK_SUBMITTING", "RECOVERY_REQUIRED"}:
            raise ValueError(
                "fallback evidence requires an active fallback recovery"
            )
        persisted_fallback_client_id = _persisted_optional_text_db(
            row["fallback_client_order_id"],
            "persisted fallback_client_order_id",
            max_length=32,
        )
        if persisted_fallback_client_id is None:
            raise ValueError("fallback client order id is missing")
        persisted_exchange_id = _persisted_optional_order_reference_db(
            row["fallback_exchange_order_id"],
            "persisted fallback_exchange_order_id",
            max_length=128,
        )
        if (
            persisted_exchange_id is not None
            and fallback_exchange_id is not None
            and persisted_exchange_id != fallback_exchange_id
        ):
            raise ValueError("fallback exchange order id cannot change")

        (
            prior_fallback_amount,
            prior_fallback_notional,
            prior_notional_complete,
            prior_fallback_fee,
        ) = _validated_persisted_fallback_evidence_db(
            row,
        )
        total_amount = _required_finite_float_db(
            row["filled_amount"], "persisted filled_amount", minimum=0.0
        )
        total_notional = _required_finite_float_db(
            row["filled_notional"], "persisted filled_notional", minimum=0.0
        )
        total_fee = _required_finite_float_db(
            row["fee_usdt"], "persisted fee_usdt", minimum=0.0
        )
        _validate_fallback_components_within_aggregate_db(
            prior_fallback_amount,
            prior_fallback_notional,
            prior_fallback_fee,
            total_amount=total_amount,
            total_notional=total_notional,
            total_fee=total_fee,
        )

        fill_tolerance = max(
            1e-12,
            max(prior_fallback_amount, observed_amount) * 1e-9,
        )
        recovery_error_to_set = validated_recovery_error
        notional_tolerance = max(
            1e-12,
            max(prior_fallback_notional, observed_notional) * 1e-9,
        )
        notional_decreased = (
            observed_notional + notional_tolerance
            < prior_fallback_notional
        )
        if observed_amount > prior_fallback_amount + fill_tolerance:
            merged_amount = observed_amount
            merged_notional = max(
                prior_fallback_notional,
                observed_notional,
            )
            merged_fee = max(prior_fallback_fee, observed_fee)
            merged_notional_complete = (
                fallback_notional_complete and not notional_decreased
            )
            if notional_decreased:
                recovery_error_to_set = (
                    "fallback fill notional decreased as fill amount grew"
                )
        elif observed_amount + fill_tolerance < prior_fallback_amount:
            merged_amount = prior_fallback_amount
            merged_notional = prior_fallback_notional
            merged_fee = prior_fallback_fee
            merged_notional_complete = bool(prior_notional_complete)
        else:
            merged_amount = max(prior_fallback_amount, observed_amount)
            merged_notional = max(
                prior_fallback_notional,
                observed_notional,
            )
            merged_fee = max(prior_fallback_fee, observed_fee)
            merged_notional_complete = (
                bool(prior_notional_complete)
                or (
                    fallback_notional_complete
                    and not notional_decreased
                )
            )
            if notional_decreased and not prior_notional_complete:
                recovery_error_to_set = (
                    "fallback fill notional decreased at unchanged fill amount"
                )
        aggregate_amount = total_amount - prior_fallback_amount + merged_amount
        aggregate_notional = (
            total_notional - prior_fallback_notional + merged_notional
        )
        aggregate_fee = total_fee - prior_fallback_fee + merged_fee
        evidence_updated = conn.execute(
            """UPDATE order_intents
                  SET status='RECOVERY_REQUIRED',
                      fallback_exchange_order_id=COALESCE(
                          ?, fallback_exchange_order_id
                      ),
                      fallback_filled_amount=?,
                      fallback_filled_notional=?,
                      fallback_notional_complete=?,
                      fallback_fee_usdt=?,
                      filled_amount=?, filled_notional=?, fee_usdt=?,
                      last_error=?, updated_at=?
                WHERE intent_id=? AND status=?""",
            (
                fallback_exchange_id,
                merged_amount,
                merged_notional,
                int(merged_notional_complete),
                merged_fee,
                aggregate_amount,
                aggregate_notional,
                aggregate_fee,
                recovery_error_to_set,
                _utcnow_str(),
                validated_intent_id,
                current,
            ),
        )
        if evidence_updated.rowcount != 1:
            raise ValueError("fallback evidence update lost generation")
        updated = conn.execute(
            "SELECT * FROM order_intents WHERE intent_id=?",
            (validated_intent_id,),
        ).fetchone()
        conn.commit()
        return dict(updated)
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "order-intent fallback evidence",
        )
        raise


def _order_id_text_db(value) -> str | None:
    from bot_utils.order_utils import order_id_text_or_none

    return order_id_text_or_none(value)


def _optional_finite_db(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) and number >= 0.0 else None


def _optional_signed_finite_db(value) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _positive_integer_db(value, field_name: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{field_name} must be a positive integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{field_name} must be a positive integer") from exc
    if parsed <= 0 or parsed != value:
        raise ValueError(f"{field_name} must be a positive integer")
    return parsed


def _validate_markout_tca_evidence_db(
    *,
    horizon: int,
    mark_price: float,
    markout_bps: float,
    stage,
    payload: dict,
    scope: str,
) -> str:
    normalized_stage = str(stage).strip()
    if normalized_stage != f"markout_{horizon}s":
        raise ValueError(f"{scope} markout TCA stage conflicts with horizon")
    checks = (
        ("mark_price", mark_price, _optional_finite_db, True),
        ("markout_bps", markout_bps, _optional_signed_finite_db, False),
    )
    if "horizon_seconds" in payload:
        try:
            payload_horizon = _positive_integer_db(
                payload["horizon_seconds"], "markout payload horizon"
            )
        except ValueError as exc:
            raise ValueError(
                f"{scope} markout TCA horizon conflicts with completion"
            ) from exc
        if payload_horizon != horizon:
            raise ValueError(
                f"{scope} markout TCA horizon conflicts with completion"
            )
    for field_name, expected, parser, require_positive in checks:
        if field_name not in payload:
            continue
        actual = parser(payload[field_name])
        if (
            actual is None
            or (require_positive and actual <= 0.0)
            or not math.isclose(
                actual,
                expected,
                rel_tol=1e-12,
                abs_tol=1e-12,
            )
        ):
            raise ValueError(
                f"{scope} markout TCA {field_name} conflicts with completion"
            )
    return normalized_stage


def _validate_markout_completion_result_db(
    pending,
    *,
    mark_price: float,
    markout_bps: float,
    payload: dict,
    scope: str,
) -> int:
    reference = _optional_finite_db(pending["reference_price"])
    side = str(pending["side"] or "").strip().lower()
    raw_attempts = pending["attempts"]
    try:
        attempts = int(raw_attempts)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"{scope} markout queue retry state is invalid") from exc
    if (
        reference is None
        or reference <= 0.0
        or side not in {"buy", "sell"}
        or isinstance(raw_attempts, bool)
        or attempts < 0
        or attempts != raw_attempts
    ):
        raise ValueError(f"{scope} markout queue result inputs are invalid")
    expected_attempt = attempts + 1
    if "attempt_number" in payload:
        try:
            payload_attempt = _positive_integer_db(
                payload["attempt_number"], "markout payload attempt number"
            )
        except ValueError as exc:
            raise ValueError(
                f"{scope} markout TCA retry metadata conflicts with queue"
            ) from exc
        if payload_attempt != expected_attempt:
            raise ValueError(
                f"{scope} markout TCA retry metadata conflicts with queue"
            )
    if "recovered_after_retry" in payload and (
        not isinstance(payload["recovered_after_retry"], bool)
        or payload["recovered_after_retry"] is not (attempts > 0)
    ):
        raise ValueError(
            f"{scope} markout TCA retry metadata conflicts with queue"
        )
    if "reference_price" in payload:
        payload_reference = _optional_finite_db(payload["reference_price"])
        if payload_reference is None or not math.isclose(
            payload_reference,
            reference,
            rel_tol=1e-12,
            abs_tol=1e-12,
        ):
            raise ValueError(
                f"{scope} markout TCA reference_price conflicts with queue"
            )
    sign = 1.0 if side == "buy" else -1.0
    expected_bps = sign * (mark_price - reference) / reference * 10_000.0
    if not math.isclose(
        markout_bps,
        expected_bps,
        rel_tol=1e-12,
        abs_tol=1e-6,
    ):
        raise ValueError(f"{scope} markout result conflicts with queue")
    return attempts


def _validate_markout_completion_time_db(
    pending,
    *,
    observed_at: str,
    evidence_due_at: str | None,
    scope: str,
) -> None:
    queue_due_at, queue_due = _trade_timestamp_db(
        pending["due_at"], "markout queue due_at"
    )
    _, observed = _trade_timestamp_db(observed_at, "markout measured_at")
    if evidence_due_at is not None and queue_due_at != evidence_due_at:
        raise ValueError(f"{scope} markout due time conflicts with queue")
    if observed < queue_due:
        raise RuntimeError(f"{scope} markout observation precedes queue due time")


def get_order_intent(intent_id: str) -> dict | None:
    validated_intent_id = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    row = get_connection().execute(
        "SELECT * FROM order_intents WHERE intent_id=?",
        (validated_intent_id,),
    ).fetchone()
    return dict(row) if row is not None else None


def list_nonterminal_order_intents(
    bot_name: str | None = None,
    *,
    mode: str | None = "LIVE",
) -> list[dict]:
    """List restart work, excluding explicit SIM rows by default.

    Legacy rows migrated with mode ``UNKNOWN`` remain in the default recovery
    scope: ambiguity about a possibly submitted real order must stay
    fail-closed.  Only durable, explicit ``SIM`` evidence is safe to exclude.
    """
    conn = get_connection()
    query = "SELECT * FROM order_intents WHERE status != 'FINALIZED'"
    params: list[str] = []
    if mode is not None:
        normalized_mode = _required_text_db(mode, "mode", max_length=8).upper()
        if normalized_mode not in {"LIVE", "SIM"}:
            raise ValueError("order intent mode must be LIVE or SIM")
        if normalized_mode == "LIVE":
            query += " AND UPPER(TRIM(mode)) != 'SIM'"
        else:
            query += " AND UPPER(TRIM(mode)) = 'SIM'"
    if bot_name is not None:
        query += " AND bot_name=?"
        params.append(str(bot_name))
    query += " ORDER BY created_at, intent_id"
    return [dict(row) for row in conn.execute(query, tuple(params)).fetchall()]


def list_expired_futures_pre_submit_intents(
    limit: int, *, after: tuple[str, str] = ("", ""),
) -> list[dict]:
    """List durable FUTURES checkpoints that never advanced to submission."""
    if type(limit) is not int or not 1 <= limit <= 32:
        raise ValueError("recovery limit must be between 1 and 32")
    rows = get_connection().execute(
        """SELECT * FROM order_intents
           WHERE bot_name='FUTURES' AND mode='LIVE' AND status!='FINALIZED'
             AND status IN ('PREPARED', 'RECOVERY_REQUIRED')
             AND pre_submit_deadline_epoch > 0 AND pre_submit_deadline_epoch <= ?
             AND (created_at, intent_id) > (?, ?)
           ORDER BY created_at, intent_id LIMIT ?""",
        (_time.time(), *after, limit),
    ).fetchall()
    return [dict(row) for row in rows]


_ORDER_RECOVERY_EVIDENCE_STATES = frozenset({
    "unattempted",
    "attempting",
    "found",
    "empty",
    "unavailable",
    "conflict",
    "attempt_error",
})
_ORDER_RECOVERY_SOURCE_STATES = frozenset({
    "found",
    "empty",
    "unavailable",
    "conflict",
})
_ORDER_RECOVERY_MAX_ITEMS = 8
_ORDER_RECOVERY_SCAN_MAX_ROWS = 1024
_ORDER_ZERO_FILL_MIN_AGE_SECONDS = 60
_ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS = 15
_ORDER_ZERO_FILL_REQUIRED_SOURCES = frozenset({
    "mexc_exact",
    "open_orders",
    "my_trades",
})
_ORDER_ZERO_FILL_HISTORY_SOURCES = frozenset({"orders", "closed_orders"})
_ORDER_ZERO_FILL_KNOWN_SOURCES = (
    _ORDER_ZERO_FILL_REQUIRED_SOURCES | _ORDER_ZERO_FILL_HISTORY_SOURCES
)


def _order_recovery_sources_db(value) -> tuple[dict[str, str], str]:
    if value is None:
        value = {}
    if not isinstance(value, dict):
        raise ValueError("recovery source status must be an object")
    normalized: dict[str, str] = {}
    for raw_name, raw_state in value.items():
        name = _required_text_db(
            raw_name, "recovery source name", max_length=32
        )
        state = _required_text_db(
            raw_state, "recovery source state", max_length=16
        ).lower()
        if state not in _ORDER_RECOVERY_SOURCE_STATES:
            raise ValueError("recovery source state is invalid")
        if name in normalized:
            raise ValueError("duplicate recovery source status")
        normalized[name] = state
    if len(normalized) > 8:
        raise ValueError("too many recovery source statuses")
    encoded = json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    if len(encoded.encode("utf-8")) > 512:
        raise ValueError("recovery source status exceeds storage bound")
    return normalized, encoded


def _complete_negative_order_sources_db(sources: dict[str, str]) -> bool:
    names = set(sources)
    return bool(
        names
        and names.issubset(_ORDER_ZERO_FILL_KNOWN_SOURCES)
        and _ORDER_ZERO_FILL_REQUIRED_SOURCES.issubset(names)
        and bool(names & _ORDER_ZERO_FILL_HISTORY_SOURCES)
        and all(state == "empty" for state in sources.values())
    )


def _zero_fill_intent_eligibility_db(
    row,
    *,
    now_dt: datetime,
) -> tuple[str, str]:
    if str(row["status"]).strip().upper() != "RECOVERY_REQUIRED":
        raise ValueError("zero-fill quorum intent is not recovery-required")
    if str(row["mode"]).strip().upper() != "LIVE":
        raise ValueError("zero-fill quorum intent is not LIVE")
    _, created_dt = _trade_timestamp_db(
        row["created_at"], "zero-fill intent creation time"
    )
    age_seconds = (now_dt - created_dt).total_seconds()
    if age_seconds < _ORDER_ZERO_FILL_MIN_AGE_SECONDS:
        raise ValueError("zero-fill quorum intent is too young")
    for field_name, max_length in (
        ("exchange_order_id", 128),
        ("fallback_client_order_id", 32),
        ("fallback_exchange_order_id", 128),
    ):
        if _persisted_optional_order_reference_db(
            row[field_name],
            f"persisted {field_name}",
            max_length=max_length,
        ) is not None:
            raise ValueError("zero-fill quorum intent has venue/fallback identity")
    client_id = _required_text_db(
        row["client_order_id"], "persisted client_order_id", max_length=32
    )
    if client_id != row["client_order_id"]:
        raise ValueError("persisted client_order_id is not normalized")
    target = _required_finite_float_db(
        row["target_amount"], "persisted target_amount", minimum=0.0
    )
    if target <= 0.0:
        raise ValueError("persisted target_amount must be positive")
    zero_fields = (
        "filled_amount",
        "filled_notional",
        "fee_usdt",
        "fallback_filled_amount",
        "fallback_filled_notional",
        "fallback_fee_usdt",
    )
    if any(
        _required_finite_float_db(
            row[field_name], f"persisted {field_name}", minimum=0.0
        ) != 0.0
        for field_name in zero_fields
    ):
        raise ValueError("zero-fill quorum intent contains fill evidence")
    if row["fallback_notional_complete"] != 0:
        raise ValueError("zero-fill quorum intent contains fallback evidence")
    base = _base_symbol(row["symbol"])
    if not base:
        raise ValueError("zero-fill quorum intent symbol is invalid")
    direction = str(row["direction"]).strip().upper()
    if direction not in {"LONG", "SHORT"}:
        raise ValueError("zero-fill quorum intent direction is invalid")
    return base, direction


def claim_due_order_intent_recoveries(
    bot_name: str,
    *,
    now: str | None = None,
    base_delay_seconds: int = 15,
    max_delay_seconds: int = 300,
    limit: int = 8,
) -> list[dict]:
    """Atomically lease due LIVE recovery work and persist its next retry.

    The next deadline is committed before any venue I/O. A crash therefore
    cannot reset the retry cadence, and competing bot processes cannot claim
    the same intent in one retry window.
    """
    validated_bot = _canonical_bot_name_db(bot_name)
    if isinstance(base_delay_seconds, bool) or not isinstance(
        base_delay_seconds, int
    ):
        raise ValueError("recovery base delay must be an integer")
    if isinstance(max_delay_seconds, bool) or not isinstance(
        max_delay_seconds, int
    ):
        raise ValueError("recovery maximum delay must be an integer")
    if not 5 <= base_delay_seconds <= 300:
        raise ValueError("recovery base delay must be between 5 and 300")
    if not base_delay_seconds <= max_delay_seconds <= 3600:
        raise ValueError("recovery maximum delay is invalid")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 32:
        raise ValueError("recovery claim limit must be between 1 and 32")
    if now is None:
        now_dt = _utcnow()
        now_text = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        now_text, now_dt = _trade_timestamp_db(now, "recovery now")

    conn = get_connection()
    claimed: list[dict] = []
    previous_sync = _enable_full_sync_for_venue_boundary(conn)
    primary_error = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            """SELECT intent.*, recovery.attempt_count,
                      recovery.last_attempt_at, recovery.next_attempt_at
                 FROM order_intents AS intent
            LEFT JOIN order_intent_recovery_state AS recovery
                   ON recovery.intent_id=intent.intent_id
                WHERE intent.bot_name=?
                  AND intent.status!='FINALIZED'
                  AND UPPER(TRIM(intent.mode))!='SIM'
             ORDER BY intent.created_at, intent.intent_id
                LIMIT ?""",
            (validated_bot, _ORDER_RECOVERY_SCAN_MAX_ROWS + 1),
        ).fetchall()
        if len(rows) > _ORDER_RECOVERY_SCAN_MAX_ROWS:
            raise ValueError("order recovery queue exceeds scan limit")
        for raw_row in rows:
            if len(claimed) >= limit:
                break
            row = dict(raw_row)
            if row.get("pre_submit_deadline_epoch") is not None:
                continue
            raw_attempts = row.get("attempt_count")
            attempts = 0 if raw_attempts is None else raw_attempts
            if (
                isinstance(attempts, bool)
                or not isinstance(attempts, int)
                or attempts < 0
                or attempts >= 1_000_000
            ):
                raise ValueError("persisted recovery attempt count is invalid")
            next_text = row.get("next_attempt_at")
            due = next_text in (None, "")
            if not due:
                next_text, next_dt = _trade_timestamp_db(
                    next_text, "persisted recovery next attempt"
                )
                remaining = (next_dt - now_dt).total_seconds()
                if remaining <= 0.0:
                    due = True
                elif remaining > max_delay_seconds:
                    # A backward wall-clock correction must not suspend a
                    # fail-closed recovery barrier indefinitely. Re-anchor the
                    # deadline without performing venue I/O in this call.
                    corrected = now_dt + timedelta(seconds=max_delay_seconds)
                    conn.execute(
                        """UPDATE order_intent_recovery_state
                              SET next_attempt_at=?, updated_at=?
                            WHERE intent_id=? AND bot_name=?""",
                        (
                            corrected.strftime("%Y-%m-%d %H:%M:%S"),
                            now_text,
                            row["intent_id"],
                            validated_bot,
                        ),
                    )
            if not due:
                continue
            claimed_attempt = attempts + 1
            exponent = min(attempts, 20)
            delay = min(
                max_delay_seconds,
                base_delay_seconds * (2 ** exponent),
            )
            next_attempt = (now_dt + timedelta(seconds=delay)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            lease_updated = conn.execute(
                """INSERT INTO order_intent_recovery_state
                       (intent_id, bot_name, attempt_count, last_attempt_at,
                        next_attempt_at, evidence_state, source_status_json,
                        budget_denied, updated_at)
                     VALUES (?, ?, ?, ?, ?, 'attempting', '{}', 0, ?)
                     ON CONFLICT(intent_id) DO UPDATE SET
                        bot_name=excluded.bot_name,
                        attempt_count=excluded.attempt_count,
                        last_attempt_at=excluded.last_attempt_at,
                        next_attempt_at=excluded.next_attempt_at,
                        evidence_state='attempting',
                        source_status_json='{}',
                        budget_denied=0,
                        updated_at=excluded.updated_at""",
                (
                    row["intent_id"],
                    validated_bot,
                    claimed_attempt,
                    now_text,
                    next_attempt,
                    now_text,
                ),
            )
            if lease_updated.rowcount != 1:
                raise ValueError("recovery lease update lost generation")
            lease = conn.execute(
                """SELECT bot_name, attempt_count, last_attempt_at,
                          next_attempt_at, evidence_state, source_status_json,
                          budget_denied, updated_at
                     FROM order_intent_recovery_state
                    WHERE intent_id=?""",
                (row["intent_id"],),
            ).fetchone()
            expected_lease = (
                validated_bot,
                claimed_attempt,
                now_text,
                next_attempt,
                "attempting",
                "{}",
                0,
                now_text,
            )
            if lease is None or tuple(lease) != expected_lease:
                raise ValueError("recovery lease persistence is inconsistent")
            row["recovery_attempt_count"] = claimed_attempt
            row["recovery_next_attempt_at"] = next_attempt
            claimed.append(row)
        conn.commit()
    except BaseException as exc:
        primary_error = exc
        _rollback_transaction_preserving(
            conn,
            exc,
            "order-intent recovery claim",
        )
        raise
    finally:
        _restore_sync_after_venue_boundary(
            conn,
            previous_sync,
            primary_error,
        )
    return claimed


def record_order_intent_recovery_evidence(
    intent_id: str,
    *,
    bot_name: str,
    expected_attempt_count: int,
    evidence_state: str,
    sources: dict | None = None,
    budget_denied: bool = False,
    complete_negative: bool = False,
    now: str | None = None,
) -> bool:
    """Attach bounded evidence and advance/reset a persistent zero-fill quorum."""
    validated_intent = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    validated_bot = _canonical_bot_name_db(bot_name)
    if (
        isinstance(expected_attempt_count, bool)
        or not isinstance(expected_attempt_count, int)
        or not 1 <= expected_attempt_count <= 1_000_000
    ):
        raise ValueError("expected recovery attempt count is invalid")
    state = _required_text_db(
        evidence_state, "recovery evidence state", max_length=16
    ).lower()
    if state not in _ORDER_RECOVERY_EVIDENCE_STATES - {"unattempted", "attempting"}:
        raise ValueError("recovery evidence state is invalid")
    if not isinstance(budget_denied, bool):
        raise ValueError("recovery budget flag must be boolean")
    if not isinstance(complete_negative, bool):
        raise ValueError("complete_negative must be boolean")
    normalized_sources, encoded_sources = _order_recovery_sources_db(sources)
    if complete_negative and (
        state != "empty"
        or budget_denied
        or not _complete_negative_order_sources_db(normalized_sources)
    ):
        raise ValueError("complete negative recovery evidence is incomplete")
    if now is None:
        now_dt = _utcnow()
        now_text = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        now_text, now_dt = _trade_timestamp_db(now, "recovery evidence time")
    conn = get_connection()

    def _reset_zero_fill_quorum() -> None:
        conn.execute(
            "DELETE FROM order_intent_zero_fill_quorum "
            "WHERE intent_id=? AND bot_name=? AND resolved_at IS NULL",
            (validated_intent, validated_bot),
        )
        remaining = conn.execute(
            "SELECT 1 FROM order_intent_zero_fill_quorum "
            "WHERE intent_id=? AND resolved_at IS NULL",
            (validated_intent,),
        ).fetchone()
        if remaining is not None:
            raise ValueError("zero-fill quorum reset lost generation")

    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.execute(
            """UPDATE order_intent_recovery_state
                  SET evidence_state=?, source_status_json=?,
                      budget_denied=?, updated_at=?
                WHERE intent_id=? AND bot_name=?
                  AND attempt_count=?
                  AND EXISTS (
                      SELECT 1 FROM order_intents AS intent
                       WHERE intent.intent_id=order_intent_recovery_state.intent_id
                         AND intent.status!='FINALIZED'
                         AND UPPER(TRIM(intent.mode))!='SIM'
                  )""",
            (
                state,
                encoded_sources,
                int(budget_denied),
                now_text,
                validated_intent,
                validated_bot,
                expected_attempt_count,
            ),
        )
        if cursor.rowcount == 1:
            if not complete_negative:
                _reset_zero_fill_quorum()
            else:
                intent = conn.execute(
                    """SELECT intent.*, recovery.attempt_count
                         FROM order_intents AS intent
                         JOIN order_intent_recovery_state AS recovery
                           ON recovery.intent_id=intent.intent_id
                        WHERE intent.intent_id=? AND intent.bot_name=?
                          AND recovery.attempt_count=?""",
                    (
                        validated_intent,
                        validated_bot,
                        expected_attempt_count,
                    ),
                ).fetchone()
                eligible = True
                if intent is None:
                    eligible = False
                else:
                    try:
                        _zero_fill_intent_eligibility_db(intent, now_dt=now_dt)
                    except ValueError:
                        eligible = False
                if not eligible:
                    _reset_zero_fill_quorum()
                else:
                    attempt_count = intent["attempt_count"]
                    if (
                        isinstance(attempt_count, bool)
                        or not isinstance(attempt_count, int)
                        or attempt_count <= 0
                    ):
                        raise ValueError("recovery attempt count is invalid")
                    quorum = conn.execute(
                        "SELECT * FROM order_intent_zero_fill_quorum "
                        "WHERE intent_id=? AND bot_name=?",
                        (validated_intent, validated_bot),
                    ).fetchone()
                    if quorum is None or quorum["resolved_at"] is not None:
                        if quorum is not None:
                            raise ValueError("resolved zero-fill quorum was reused")
                        quorum_updated = conn.execute(
                            """INSERT INTO order_intent_zero_fill_quorum
                               (intent_id, bot_name, observation_count,
                                last_attempt_count,
                                first_observed_at, last_observed_at,
                                source_status_json, qualified_at, resolved_at,
                                updated_at)
                               VALUES (?, ?, 1, ?, ?, ?, ?, NULL, NULL, ?)""",
                            (
                                validated_intent,
                                validated_bot,
                                attempt_count,
                                now_text,
                                now_text,
                                encoded_sources,
                                now_text,
                            ),
                        )
                    else:
                        count = quorum["observation_count"]
                        if (
                            isinstance(count, bool)
                            or not isinstance(count, int)
                            or count not in {1, 2}
                        ):
                            raise ValueError("persisted zero-fill quorum count is invalid")
                        last_attempt_count = quorum["last_attempt_count"]
                        if (
                            isinstance(last_attempt_count, bool)
                            or not isinstance(last_attempt_count, int)
                            or last_attempt_count <= 0
                            or attempt_count < last_attempt_count
                        ):
                            raise ValueError(
                                "persisted zero-fill quorum attempt is invalid"
                            )
                        _, first_dt = _trade_timestamp_db(
                            quorum["first_observed_at"],
                            "zero-fill first observation",
                        )
                        _, last_dt = _trade_timestamp_db(
                            quorum["last_observed_at"],
                            "zero-fill last observation",
                        )
                        if now_dt < first_dt or now_dt < last_dt:
                            quorum_updated = conn.execute(
                                """UPDATE order_intent_zero_fill_quorum
                                      SET observation_count=1,
                                          last_attempt_count=?,
                                          first_observed_at=?, last_observed_at=?,
                                          source_status_json=?, qualified_at=NULL,
                                          updated_at=?
                                    WHERE intent_id=? AND bot_name=?
                                      AND resolved_at IS NULL""",
                                (
                                    attempt_count,
                                    now_text,
                                    now_text,
                                    encoded_sources,
                                    now_text,
                                    validated_intent,
                                    validated_bot,
                                ),
                            )
                        elif (
                            count == 1
                            and attempt_count > last_attempt_count
                            and (now_dt - last_dt).total_seconds()
                            >= _ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS
                        ):
                            quorum_updated = conn.execute(
                                """UPDATE order_intent_zero_fill_quorum
                                      SET observation_count=2,
                                          last_attempt_count=?,
                                          last_observed_at=?,
                                          source_status_json=?, qualified_at=?,
                                          updated_at=?
                                    WHERE intent_id=? AND bot_name=?
                                      AND observation_count=1
                                      AND resolved_at IS NULL""",
                                (
                                    attempt_count,
                                    now_text,
                                    encoded_sources,
                                    now_text,
                                    now_text,
                                    validated_intent,
                                    validated_bot,
                                ),
                            )
                        elif (
                            count == 2
                            and attempt_count > last_attempt_count
                            and (now_dt - last_dt).total_seconds()
                            >= _ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS
                        ):
                            quorum_updated = conn.execute(
                                """UPDATE order_intent_zero_fill_quorum
                                      SET last_attempt_count=?,
                                          last_observed_at=?,
                                          source_status_json=?, qualified_at=?,
                                          updated_at=?
                                    WHERE intent_id=? AND bot_name=?
                                      AND observation_count=2
                                      AND last_attempt_count=?
                                      AND resolved_at IS NULL""",
                                (
                                    attempt_count,
                                    now_text,
                                    encoded_sources,
                                    now_text,
                                    now_text,
                                    validated_intent,
                                    validated_bot,
                                    last_attempt_count,
                                ),
                            )
                        else:
                            quorum_updated = conn.execute(
                                """UPDATE order_intent_zero_fill_quorum
                                      SET source_status_json=?, updated_at=?
                                    WHERE intent_id=? AND bot_name=?
                                      AND resolved_at IS NULL""",
                                (
                                    encoded_sources,
                                    now_text,
                                    validated_intent,
                                    validated_bot,
                                ),
                            )
                    if quorum_updated.rowcount != 1:
                        raise ValueError(
                            "zero-fill quorum persistence lost generation"
                        )
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "order-intent recovery evidence",
        )
        raise
    return cursor.rowcount == 1


def list_qualified_zero_fill_order_intents(
    bot_name: str,
    *,
    limit: int = _ORDER_RECOVERY_MAX_ITEMS,
) -> tuple[dict, ...]:
    """Return bounded qualified candidates; venue/local absence is checked by caller."""
    validated_bot = _canonical_bot_name_db(bot_name)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 32:
        raise ValueError("zero-fill quorum limit is invalid")
    rows = get_connection().execute(
        """SELECT intent.intent_id, intent.symbol, intent.direction,
                  quorum.last_attempt_count AS recovery_attempt_count
             FROM order_intent_zero_fill_quorum AS quorum
             JOIN order_intents AS intent ON intent.intent_id=quorum.intent_id
             JOIN order_intent_recovery_state AS recovery
               ON recovery.intent_id=intent.intent_id
             WHERE quorum.bot_name=?
               AND intent.bot_name=quorum.bot_name
               AND quorum.observation_count=2
              AND quorum.qualified_at IS NOT NULL
              AND quorum.resolved_at IS NULL
              AND intent.status='RECOVERY_REQUIRED'
              AND UPPER(TRIM(intent.mode))='LIVE'
              AND recovery.bot_name=quorum.bot_name
              AND recovery.attempt_count=quorum.last_attempt_count
              AND recovery.evidence_state='empty'
         ORDER BY quorum.qualified_at, quorum.intent_id
            LIMIT ?""",
        (validated_bot, limit),
    ).fetchall()
    return tuple(dict(row) for row in rows)


def finalize_qualified_zero_fill_order_intent(
    intent_id: str,
    *,
    bot_name: str,
    expected_attempt_count: int,
    allow_released_claim: bool = False,
    now: str | None = None,
) -> bool:
    """Atomically finalize one proven absent LIVE order and release its generation.

    The caller must first verify absence in the already-fetched complete venue
    position snapshot and in the in-memory state.  This transaction then
    linearizes that observation against the claim registry and refuses every
    state other than the exact empty CLAIMING generation created for the intent.
    """
    validated_intent = _required_text_db(
        intent_id, "intent_id", max_length=64
    )
    validated_bot = _canonical_bot_name_db(bot_name)
    if (
        isinstance(expected_attempt_count, bool)
        or not isinstance(expected_attempt_count, int)
        or not 1 <= expected_attempt_count <= 1_000_000
    ):
        raise ValueError("expected recovery attempt count is invalid")
    if not isinstance(allow_released_claim, bool):
        raise ValueError("released claim flag is invalid")
    if now is None:
        now_dt = _utcnow()
        now_text = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        now_text, now_dt = _trade_timestamp_db(now, "zero-fill resolution time")
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            """SELECT intent.*, quorum.observation_count,
                      quorum.first_observed_at, quorum.last_observed_at,
                      quorum.qualified_at, quorum.resolved_at,
                      quorum.source_status_json AS quorum_sources,
                      quorum.last_attempt_count,
                      recovery.attempt_count AS recovery_attempt_count,
                      recovery.evidence_state AS recovery_evidence_state
                 FROM order_intents AS intent
                 JOIN order_intent_zero_fill_quorum AS quorum
                   ON quorum.intent_id=intent.intent_id
                 JOIN order_intent_recovery_state AS recovery
                   ON recovery.intent_id=intent.intent_id
                WHERE intent.intent_id=? AND intent.bot_name=?
                  AND quorum.bot_name=? AND recovery.bot_name=?""",
            (
                validated_intent,
                validated_bot,
                validated_bot,
                validated_bot,
            ),
        ).fetchone()
        if row is None:
            raise ValueError("qualified zero-fill intent does not exist")
        if (
            str(row["status"]).strip().upper() == "FINALIZED"
            and row["resolved_at"] is not None
        ):
            conn.rollback()
            return False
        if (
            row["last_attempt_count"] != expected_attempt_count
            or row["recovery_attempt_count"] != expected_attempt_count
            or str(row["recovery_evidence_state"]).strip().lower() != "empty"
        ):
            conn.rollback()
            return False
        if row["observation_count"] != 2 or row["qualified_at"] is None:
            raise ValueError("zero-fill quorum is not qualified")
        if row["resolved_at"] is not None:
            raise ValueError("zero-fill quorum resolution is inconsistent")
        sources = json.loads(
            row["quorum_sources"],
            object_pairs_hook=_unique_json_object_db,
        )
        sources, _ = _order_recovery_sources_db(sources)
        if not _complete_negative_order_sources_db(sources):
            raise ValueError("persisted zero-fill quorum sources are incomplete")
        _, first_dt = _trade_timestamp_db(
            row["first_observed_at"], "zero-fill first observation"
        )
        _, last_dt = _trade_timestamp_db(
            row["last_observed_at"], "zero-fill last observation"
        )
        if (
            last_dt < first_dt
            or (last_dt - first_dt).total_seconds()
            < _ORDER_ZERO_FILL_QUORUM_INTERVAL_SECONDS
            or now_dt < last_dt
        ):
            raise ValueError("zero-fill quorum timing is invalid")
        claim_base, direction = _zero_fill_intent_eligibility_db(
            row, now_dt=now_dt
        )
        claim = conn.execute(
            """SELECT symbol, position_type, state, amount, invested_usdt,
                      extra_json
                 FROM bot_open_positions
                WHERE bot_name=? AND symbol=?""",
            (validated_bot, claim_base),
        ).fetchone()
        released_claim = claim is None and allow_released_claim
        if claim is None and not released_claim:
            raise ValueError("zero-fill claim is missing")
        if claim is not None:
            claim_extra = _strict_claim_extra_object(claim["extra_json"])
            if claim_extra is None:
                raise ValueError("zero-fill claim metadata is invalid")
            claim_amount = _required_finite_float_db(
                claim["amount"], "zero-fill claim amount", minimum=0.0
            )
            claim_invested = _required_finite_float_db(
                claim["invested_usdt"], "zero-fill claim invested", minimum=0.0
            )
            if not (
                str(claim["state"]).strip().upper() == "CLAIMING"
                and claim_amount == 0.0
                and claim_invested == 0.0
                and claim_extra.get("entry_id") == validated_intent
                and str(claim["position_type"]).strip().upper() == direction
            ):
                raise ValueError("zero-fill claim generation does not match intent")
        reservation = conn.execute(
            """SELECT bot_name, symbol, notional_usdt, mode, status
                 FROM portfolio_reservations WHERE intent_id=?""",
            (validated_intent,),
        ).fetchone()
        if reservation is None:
            raise ValueError("zero-fill reservation is missing")
        reserved_notional = _required_finite_float_db(
            reservation["notional_usdt"],
            "zero-fill reservation notional",
            minimum=0.0,
        )
        if not (
            reservation["bot_name"] == validated_bot
            and _base_symbol(reservation["symbol"]) == claim_base
            and str(reservation["mode"]).strip().upper() == "LIVE"
            and str(reservation["status"]).strip().upper()
            == ("RELEASED" if released_claim else "ACTIVE")
            and reserved_notional > 0.0
        ):
            raise ValueError("zero-fill reservation does not match intent")
        reason = "automatic recovery: two complete negative MEXC zero-fill quorums"
        canceled = conn.execute(
            """UPDATE order_intents
                  SET status='CANCELED', filled_amount=0, filled_notional=0,
                      fee_usdt=0, last_error=?, updated_at=?
                WHERE intent_id=? AND bot_name=?
                  AND status='RECOVERY_REQUIRED'""",
            (reason, now_text, validated_intent, validated_bot),
        )
        if canceled.rowcount != 1:
            raise ValueError("zero-fill intent cancellation lost generation")
        finalized = conn.execute(
            """UPDATE order_intents SET status='FINALIZED', updated_at=?
                WHERE intent_id=? AND bot_name=? AND status='CANCELED'""",
            (now_text, validated_intent, validated_bot),
        )
        if finalized.rowcount != 1:
            raise ValueError("zero-fill intent finalization lost generation")
        if not released_claim:
            released = conn.execute(
                """UPDATE portfolio_reservations SET status='RELEASED'
                    WHERE intent_id=? AND bot_name=? AND status='ACTIVE'""",
                (validated_intent, validated_bot),
            )
            if released.rowcount != 1:
                raise ValueError("zero-fill reservation release lost generation")
            _assert_no_physical_claim_delete_db(conn, validated_bot, claim_base)
            deleted = conn.execute(
                """DELETE FROM bot_open_positions
                    WHERE bot_name=? AND symbol=? AND state='CLAIMING'
                      AND amount=0 AND invested_usdt=0""",
                (validated_bot, claim_base),
            )
            if deleted.rowcount != 1:
                raise ValueError("zero-fill claim release lost generation")
        resolved = conn.execute(
            """UPDATE order_intent_zero_fill_quorum
                  SET resolved_at=?, updated_at=?
                WHERE intent_id=? AND bot_name=? AND resolved_at IS NULL""",
            (now_text, now_text, validated_intent, validated_bot),
        )
        if resolved.rowcount != 1:
            raise ValueError("zero-fill quorum resolution lost generation")
        conn.commit()
        return True
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "qualified zero-fill order-intent finalization",
        )
        raise


def _order_recovery_overflow_health(unresolved_count: int) -> dict:
    return {
        "ok": False,
        "component": "entry_recovery",
        "state": "blocked",
        "reason": "recovery_queue_overflow",
        "unresolved_count": unresolved_count,
        "oldest_age_seconds": 0.0,
        "next_retry_at": None,
        "next_retry_seconds": 0.0,
        "max_attempt_count": 0,
        "budget_denied": False,
        "zero_fill_qualified_count": 0,
        "evidence_counts": {},
        "source_counts": {},
        "items": [],
    }


def order_intent_recovery_health(
    bot_name: str,
    *,
    now: str | None = None,
    max_retry_seconds: int = 300,
) -> dict:
    """Return bounded, restart-reconstructed LIVE recovery diagnostics."""
    validated_bot = _canonical_bot_name_db(bot_name)
    if (
        isinstance(max_retry_seconds, bool)
        or not isinstance(max_retry_seconds, int)
        or not 5 <= max_retry_seconds <= 3600
    ):
        raise ValueError("recovery health retry bound is invalid")
    if now is None:
        now_dt = _utcnow()
    else:
        _, now_dt = _trade_timestamp_db(now, "recovery health time")
    connection = get_connection()
    count_row = connection.execute(
        """SELECT COUNT(*) AS unresolved_count
             FROM order_intents AS intent
            WHERE intent.bot_name=?
              AND intent.status!='FINALIZED'
              AND UPPER(TRIM(intent.mode))!='SIM'""",
        (validated_bot,),
    ).fetchone()
    unresolved_count = (
        count_row["unresolved_count"] if count_row is not None else 0
    )
    if (
        isinstance(unresolved_count, bool)
        or not isinstance(unresolved_count, int)
        or unresolved_count < 0
    ):
        raise ValueError("order recovery queue count is invalid")
    if unresolved_count > _ORDER_RECOVERY_SCAN_MAX_ROWS:
        return _order_recovery_overflow_health(unresolved_count)
    rows = connection.execute(
        """SELECT intent.symbol, intent.status, intent.created_at,
                   recovery.intent_id AS recovery_state_intent_id,
                   recovery.attempt_count, recovery.next_attempt_at,
                   recovery.evidence_state, recovery.source_status_json,
                   recovery.budget_denied,
                   quorum.intent_id AS quorum_intent_id,
                   quorum.observation_count,
                   quorum.qualified_at,
                   quorum.last_attempt_count AS quorum_attempt_count
              FROM order_intents AS intent
         LEFT JOIN order_intent_recovery_state AS recovery
                ON recovery.intent_id=intent.intent_id
               AND recovery.bot_name=intent.bot_name
         LEFT JOIN order_intent_zero_fill_quorum AS quorum
                ON quorum.intent_id=intent.intent_id
               AND quorum.bot_name=intent.bot_name
               AND quorum.resolved_at IS NULL
            WHERE intent.bot_name=?
              AND intent.status!='FINALIZED'
              AND UPPER(TRIM(intent.mode))!='SIM'
         ORDER BY intent.created_at, intent.intent_id
            LIMIT ?""",
        (validated_bot, _ORDER_RECOVERY_SCAN_MAX_ROWS + 1),
    ).fetchall()
    if len(rows) > _ORDER_RECOVERY_SCAN_MAX_ROWS:
        return _order_recovery_overflow_health(
            max(unresolved_count, len(rows))
        )
    if not rows:
        return {
            "ok": True,
            "component": "entry_recovery",
            "state": "clear",
            "reason": "",
            "unresolved_count": 0,
            "oldest_age_seconds": 0.0,
            "next_retry_at": None,
            "next_retry_seconds": None,
            "max_attempt_count": 0,
            "budget_denied": False,
            "zero_fill_qualified_count": 0,
            "evidence_counts": {},
            "source_counts": {},
            "items": [],
        }

    evidence_counts: dict[str, int] = {}
    source_counts: dict[str, int] = {}
    items = []
    oldest_age = 0.0
    next_retry_at = None
    next_retry_seconds = None
    retry_due_now = False
    max_attempt_count = 0
    any_budget_denied = False
    invalid_state = False
    zero_fill_qualified_count = 0
    for raw_row in rows:
        row = dict(raw_row)
        has_recovery_state = row.get("recovery_state_intent_id") is not None
        has_quorum = row.get("quorum_intent_id") is not None
        try:
            _, created_dt = _trade_timestamp_db(
                row.get("created_at"), "persisted intent creation time"
            )
            age = max(0.0, (now_dt - created_dt).total_seconds())
        except ValueError:
            age = 0.0
            invalid_state = True
        oldest_age = max(oldest_age, age)
        raw_attempts = row.get("attempt_count")
        if not has_recovery_state:
            attempts = 0
        elif (
            isinstance(raw_attempts, int)
            and not isinstance(raw_attempts, bool)
            and 0 <= raw_attempts <= 1_000_000
        ):
            attempts = raw_attempts
        else:
            attempts = 0
            invalid_state = True
        max_attempt_count = max(max_attempt_count, attempts)
        raw_evidence = row.get("evidence_state")
        if not has_recovery_state:
            evidence = "unattempted"
        elif (
            isinstance(raw_evidence, str)
            and raw_evidence == raw_evidence.strip().lower()
            and raw_evidence in _ORDER_RECOVERY_EVIDENCE_STATES
        ):
            evidence = raw_evidence
        else:
            evidence = "attempt_error"
            invalid_state = True
        try:
            sources = json.loads(
                row.get("source_status_json") or "{}",
                object_pairs_hook=_unique_json_object_db,
            )
            sources, _ = _order_recovery_sources_db(sources)
        except (TypeError, ValueError):
            sources = {}
            evidence = "attempt_error"
            invalid_state = True
        evidence_counts[evidence] = evidence_counts.get(evidence, 0) + 1
        for source_state in sources.values():
            source_counts[source_state] = source_counts.get(source_state, 0) + 1
        raw_budget_denied = row.get("budget_denied")
        if not has_recovery_state:
            budget_denied = False
        elif (
            isinstance(raw_budget_denied, int)
            and not isinstance(raw_budget_denied, bool)
            and raw_budget_denied in {0, 1}
        ):
            budget_denied = raw_budget_denied == 1
        else:
            budget_denied = False
            invalid_state = True
        any_budget_denied = any_budget_denied or budget_denied
        raw_quorum_count = row.get("observation_count")
        quorum_count = (
            raw_quorum_count
            if isinstance(raw_quorum_count, int)
            and not isinstance(raw_quorum_count, bool)
            and raw_quorum_count in {1, 2}
            else 0
        )
        if has_quorum and quorum_count == 0:
            invalid_state = True
        raw_quorum_attempt = row.get("quorum_attempt_count")
        quorum_attempt = (
            raw_quorum_attempt
            if isinstance(raw_quorum_attempt, int)
            and not isinstance(raw_quorum_attempt, bool)
            and raw_quorum_attempt > 0
            else 0
        )
        if has_quorum and quorum_attempt == 0:
            invalid_state = True
        raw_qualified_at = row.get("qualified_at")
        qualified_time_valid = False
        if raw_qualified_at is not None:
            try:
                qualified_at, _ = _trade_timestamp_db(
                    raw_qualified_at,
                    "zero-fill quorum qualification time",
                )
                qualified_time_valid = qualified_at == raw_qualified_at
            except ValueError:
                invalid_state = True
        if (quorum_count == 2) != qualified_time_valid:
            invalid_state = True
        quorum_qualified = (
            quorum_count == 2
            and qualified_time_valid
            and evidence == "empty"
            and attempts > 0
            and quorum_attempt == attempts
        )
        if quorum_qualified:
            zero_fill_qualified_count += 1
        retry_text = row.get("next_attempt_at")
        retry_seconds = 0.0
        if retry_text not in (None, ""):
            try:
                retry_text, retry_dt = _trade_timestamp_db(
                    retry_text, "persisted recovery next attempt"
                )
                retry_seconds = max(
                    0.0,
                    min(
                        float(max_retry_seconds),
                        (retry_dt - now_dt).total_seconds(),
                    ),
                )
                if (
                    not retry_due_now
                    and (next_retry_at is None or retry_text < next_retry_at)
                ):
                    next_retry_at = retry_text
                    next_retry_seconds = retry_seconds
            except ValueError:
                invalid_state = True
                retry_due_now = True
                retry_text = None
                next_retry_at = None
                next_retry_seconds = 0.0
                retry_seconds = 0.0
        else:
            retry_due_now = True
            next_retry_at = None
            next_retry_seconds = 0.0
        if len(items) < _ORDER_RECOVERY_MAX_ITEMS:
            items.append({
                "symbol": str(row.get("symbol") or "")[:64],
                "status": str(row.get("status") or "")[:24],
                "age_seconds": age,
                "attempt_count": attempts,
                "next_retry_at": retry_text,
                "next_retry_seconds": retry_seconds,
                "evidence_state": evidence,
                "sources": sources,
                "budget_denied": budget_denied,
                "zero_fill_quorum_count": quorum_count,
                "zero_fill_qualified": quorum_qualified,
            })
    if invalid_state:
        reason = "recovery_state_invalid"
    elif evidence_counts.get("conflict", 0):
        reason = "evidence_conflict"
    elif evidence_counts.get("unavailable", 0) or evidence_counts.get(
        "attempt_error", 0
    ):
        reason = "source_unavailable"
    elif zero_fill_qualified_count:
        reason = "position_confirmation_pending"
    else:
        reason = "unresolved_intents"
    return {
        "ok": False,
        "component": "entry_recovery",
        "state": "blocked",
        "reason": reason,
        "unresolved_count": len(rows),
        "oldest_age_seconds": oldest_age,
        "next_retry_at": next_retry_at,
        "next_retry_seconds": next_retry_seconds,
        "max_attempt_count": max_attempt_count,
        "budget_denied": any_budget_denied,
        "zero_fill_qualified_count": zero_fill_qualified_count,
        "evidence_counts": evidence_counts,
        "source_counts": source_counts,
        "items": items,
    }


def _unique_json_object_db(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate database JSON key: {key}")
        result[key] = value
    return result


def _canonical_finite_json_object_db(raw) -> tuple[dict, str] | None:
    try:
        payload = json.loads(raw, object_pairs_hook=_unique_json_object_db)
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError, OverflowError):
        return None
    if not isinstance(payload, dict):
        return None
    return payload, canonical


def _persist_execution_tca_stage(
    conn,
    intent_id: str,
    measured_at: str,
    stage: str,
    encoded: str,
    *,
    require_measured_at_match: bool = False,
) -> None:
    desired = _canonical_finite_json_object_db(encoded)
    if desired is None:
        raise ValueError("TCA payload must be a finite JSON object")
    existing_rows = conn.execute(
        """SELECT measured_at, payload_json FROM execution_tca
             WHERE intent_id=? AND stage=? ORDER BY id""",
        (intent_id, stage),
    ).fetchall()
    if require_measured_at_match and len(existing_rows) > 1:
        raise ValueError("conflicting LIVE TCA evidence already exists")
    for row in existing_rows:
        existing = _canonical_finite_json_object_db(row["payload_json"])
        if (
            existing is None
            or existing[1] != desired[1]
            or (
                require_measured_at_match
                and str(row["measured_at"]) != measured_at
            )
        ):
            raise ValueError("conflicting LIVE TCA evidence already exists")
    if existing_rows:
        return
    inserted = conn.execute(
        """INSERT INTO execution_tca
           (intent_id, measured_at, stage, payload_json)
           VALUES (?, ?, ?, ?)""",
        (intent_id, measured_at, stage, encoded),
    )
    if inserted.rowcount != 1:
        raise ValueError("TCA evidence persistence lost generation")


def record_execution_tca(intent_id: str, stage: str, payload: dict) -> None:
    validated_intent_id = _order_id_text_db(intent_id)
    if validated_intent_id is None:
        raise ValueError("TCA intent id is required")
    if not isinstance(stage, str) or not stage.strip():
        raise ValueError("TCA stage is required")
    validated_stage = stage.strip()
    if not isinstance(payload, dict):
        raise ValueError("TCA payload must be a dictionary")
    try:
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("TCA payload must be finite JSON") from exc
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        intent = conn.execute(
            "SELECT mode FROM order_intents WHERE intent_id=?",
            (validated_intent_id,),
        ).fetchone()
        if intent is not None and intent["mode"] != "LIVE":
            raise ValueError("LIVE TCA requires a LIVE order intent")
        _persist_execution_tca_stage(
            conn,
            validated_intent_id,
            _utcnow_str(),
            validated_stage,
            encoded,
        )
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "LIVE execution TCA persistence",
        )
        raise


def get_latest_execution_tca_payload(intent_id: str, stage: str) -> dict | None:
    """Return unambiguous finite TCA evidence for restart-safe enrichment."""
    conn = get_connection()
    rows = conn.execute(
        """SELECT payload_json FROM execution_tca
             WHERE intent_id=? AND stage=? ORDER BY id""",
        (str(intent_id), str(stage)),
    ).fetchall()
    if not rows:
        return None
    first = _canonical_finite_json_object_db(rows[0]["payload_json"])
    if first is None:
        return None
    for row in rows[1:]:
        candidate = _canonical_finite_json_object_db(row["payload_json"])
        if candidate is None or candidate[1] != first[1]:
            return None
    return first[0]


def schedule_execution_markouts(
    intent_id: str,
    *,
    symbol: str,
    side: str,
    reference_price: float,
    horizons: tuple[int, ...] = (1, 10, 60, 300, 900),
) -> None:
    """Persist restart-safe post-fill markouts without blocking the order path."""
    validated_intent_id = _order_id_text_db(intent_id)
    validated_symbol = _order_id_text_db(symbol)
    if validated_intent_id is None:
        raise ValueError("markout intent id is required")
    if validated_symbol is None:
        raise ValueError("markout symbol is required")
    price = _optional_finite_db(reference_price)
    if price is None or price <= 0.0:
        raise ValueError("markout reference price must be positive and finite")
    normalized_side = str(side).strip().lower()
    if normalized_side not in {"buy", "sell"}:
        raise ValueError("markout side must be buy or sell")
    try:
        raw_horizons = tuple(horizons)
    except TypeError as exc:
        raise ValueError("markout horizons must be a non-empty iterable") from exc
    if not raw_horizons:
        raise ValueError("at least one markout horizon is required")
    now = _utcnow()
    rows = []
    seen_horizons: set[int] = set()
    for raw_horizon in raw_horizons:
        if isinstance(raw_horizon, bool):
            raise ValueError("markout horizons must be positive integers")
        try:
            horizon = int(raw_horizon)
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError("markout horizons must be positive integers") from exc
        if horizon <= 0 or horizon != raw_horizon:
            raise ValueError("markout horizons must be positive integers")
        if horizon in seen_horizons:
            raise ValueError("markout horizons must be unique")
        seen_horizons.add(horizon)
        try:
            due = (now + timedelta(seconds=horizon)).strftime("%Y-%m-%d %H:%M:%S")
        except OverflowError as exc:
            raise ValueError("markout horizon is out of range") from exc
        rows.append(
            (
                validated_intent_id,
                horizon,
                validated_symbol,
                normalized_side,
                price,
                due,
            )
        )
    conn = get_connection()
    inserted = False
    try:
        conn.execute("BEGIN IMMEDIATE")
        intent = conn.execute(
            "SELECT mode, symbol FROM order_intents WHERE intent_id=?",
            (validated_intent_id,),
        ).fetchone()
        if intent is not None and intent["mode"] != "LIVE":
            raise ValueError("LIVE markout order intent scope is invalid")
        if intent is not None and not _candidate_symbol_matches_db(
            intent["symbol"], validated_symbol
        ):
            for (
                row_intent_id,
                horizon,
                row_symbol,
                row_side,
                row_reference,
                _due_at,
            ) in rows:
                existing = conn.execute(
                    """SELECT symbol, side, reference_price
                         FROM execution_markouts
                        WHERE intent_id=? AND horizon_seconds=?""",
                    (row_intent_id, horizon),
                ).fetchone()
                if existing is not None and tuple(existing) != (
                    row_symbol,
                    row_side,
                    row_reference,
                ):
                    raise ValueError(
                        "conflicting LIVE markout evidence already exists"
                    )
            raise ValueError("LIVE markout order intent scope is invalid")
        for row in rows:
            (
                row_intent_id,
                horizon,
                row_symbol,
                row_side,
                row_reference,
                due_at,
            ) = row
            existing = conn.execute(
                """SELECT symbol, side, reference_price
                     FROM execution_markouts
                    WHERE intent_id=? AND horizon_seconds=?""",
                (row_intent_id, horizon),
            ).fetchone()
            expected = (row_symbol, row_side, row_reference)
            if existing is None:
                queue_inserted = conn.execute(
                    """INSERT INTO execution_markouts
                       (intent_id, horizon_seconds, symbol, side,
                        reference_price, due_at, status)
                       VALUES (?, ?, ?, ?, ?, ?, 'PENDING')""",
                    (
                        row_intent_id,
                        horizon,
                        row_symbol,
                        row_side,
                        row_reference,
                        due_at,
                    ),
                )
                if queue_inserted.rowcount != 1:
                    raise ValueError(
                        "LIVE markout scheduling lost generation"
                    )
                inserted = True
            elif tuple(existing) != expected:
                raise ValueError("conflicting LIVE markout evidence already exists")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "LIVE execution markout scheduling",
        )
        raise
    if inserted:
        _notify_markout_queue_changed()


_MARKOUT_PRODUCER_BOTS = frozenset(
    {"FUTURES", "CROSS", "FUTREND", "SPOT", "TREND"}
)


def _markout_producer_bots_db(producer_bots) -> tuple[str, ...] | None:
    if producer_bots is None:
        return None
    if isinstance(producer_bots, (str, bytes)):
        raise ValueError("markout producer bots must be a non-empty collection")
    try:
        raw_bots = tuple(producer_bots)
    except TypeError as exc:
        raise ValueError(
            "markout producer bots must be a non-empty collection"
        ) from exc
    if not raw_bots:
        raise ValueError("markout producer bots must be non-empty")
    normalized = []
    for raw_bot in raw_bots:
        if not isinstance(raw_bot, str) or not raw_bot.strip():
            raise ValueError("markout producer bots contain an invalid bot")
        bot = raw_bot.strip().upper()
        if bot not in _MARKOUT_PRODUCER_BOTS:
            raise ValueError("markout producer bots contain an unsupported bot")
        normalized.append(bot)
    return tuple(sorted(set(normalized)))


def _markout_producer_filter_db(
    producer_bots: tuple[str, ...] | None,
    *,
    queue_table: str,
    identity_column: str,
    producer_table: str,
) -> tuple[str, tuple[str, ...]]:
    if producer_bots is None:
        return "", ()
    placeholders = ",".join("?" for _ in producer_bots)
    sql = (
        " AND EXISTS (SELECT 1 FROM "
        f"{producer_table} AS producer WHERE producer.{identity_column}="
        f"{queue_table}.{identity_column} AND UPPER(producer.bot_name) "
        f"IN ({placeholders}))"
    )
    return sql, producer_bots


def _markout_parent_scope_row_db(row, *, expected_mode: str) -> dict:
    result = dict(row)
    parent_mode = result.pop("_queue_parent_mode", None)
    parent_symbol = result.pop("_queue_parent_symbol", None)
    parent_present = parent_mode is not None or parent_symbol is not None
    result["queue_parent_invalid"] = bool(
        parent_present
        and (
            parent_mode != expected_mode
            or not _candidate_symbol_matches_db(
                parent_symbol, result.get("symbol")
            )
        )
    )
    return result


def _swap_markout_origin_payload_db(venue: str) -> str:
    if not isinstance(venue, str) or not venue or len(venue) > 64 or not venue.isascii() or not venue.isalnum():
        raise ValueError("swap markout venue is invalid")
    return json.dumps({"venue": venue}, separators=(",", ":"))


def _live_swap_markout_venue_filter_db(venue: str | None) -> tuple[str, tuple[str, ...]]:
    if venue is None:
        return "", ()
    return ("""
        AND EXISTS (
            SELECT 1 FROM execution_tca AS origin
            WHERE origin.intent_id=execution_markouts.intent_id AND origin.stage='markout_origin'
            GROUP BY origin.intent_id
            HAVING COUNT(*)=1 AND MAX(origin.payload_json)=?
        )""", (_swap_markout_origin_payload_db(venue),))


def _sim_swap_markout_venue_filter_db(venue: str | None) -> tuple[str, tuple[str, ...]]:
    if venue is None:
        return "", ()
    return ("""
        AND EXISTS (
            SELECT 1 FROM sim_execution_availability AS origin
            JOIN expectancy_candidates AS parent ON parent.entry_id=origin.entry_id
            WHERE origin.entry_id=sim_execution_markouts.entry_id
              AND origin.fact_key='entry_pair' AND origin.state IN ('PENDING', 'ACKED')
              AND origin.bot_name=parent.bot_name AND origin.mode='SIM' AND parent.mode='SIM'
              AND origin.market_type='swap' AND origin.venue=?
        )""", (venue,))


def list_due_execution_markouts(
    limit: int = 25,
    *,
    producer_bots=None,
    sim_swap_venue: str | None = None,
    live_swap_venue: str | None = None,
) -> list[dict]:
    conn = get_connection()
    row_limit = max(1, min(250, int(limit)))
    now = _utcnow_str()
    normalized_bots = _markout_producer_bots_db(producer_bots)
    live_filter, live_filter_params = _markout_producer_filter_db(
        normalized_bots,
        queue_table="execution_markouts",
        identity_column="intent_id",
        producer_table="order_intents",
    )
    venue_filter, venue_params = _live_swap_markout_venue_filter_db(live_swap_venue)
    live_filter += venue_filter
    live_filter_params += venue_params
    rows = [
        {
            **_markout_parent_scope_row_db(row, expected_mode="LIVE"),
            "telemetry_scope": "LIVE",
        }
        for row in conn.execute(
            f"""SELECT * FROM (
                    SELECT rowid AS queue_rowid, *,
                           (SELECT mode FROM order_intents AS parent
                             WHERE parent.intent_id=
                                   execution_markouts.intent_id)
                               AS _queue_parent_mode,
                           (SELECT symbol FROM order_intents AS parent
                             WHERE parent.intent_id=
                                   execution_markouts.intent_id)
                               AS _queue_parent_symbol,
                           0 AS queue_time_invalid
                      FROM execution_markouts
                     WHERE status='PENDING' AND due_at <= ?
                       AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                       AND {_MARKOUT_TIME_VALID_SQL}
                       {live_filter}
                    UNION ALL
                    SELECT rowid AS queue_rowid, *,
                           (SELECT mode FROM order_intents AS parent
                             WHERE parent.intent_id=
                                   execution_markouts.intent_id)
                               AS _queue_parent_mode,
                           (SELECT symbol FROM order_intents AS parent
                             WHERE parent.intent_id=
                                   execution_markouts.intent_id)
                               AS _queue_parent_symbol,
                           1 AS queue_time_invalid
                      FROM execution_markouts
                     WHERE status='PENDING'
                       AND {_MARKOUT_TIME_INVALID_SQL}
                       {live_filter}
                )
                ORDER BY queue_time_invalid DESC,
                         COALESCE(next_attempt_at, due_at),
                         due_at, intent_id, horizon_seconds
                LIMIT ?""",
            (
                now,
                now,
                *live_filter_params,
                *live_filter_params,
                row_limit,
            ),
        ).fetchall()
    ]
    sim_kwargs = {"producer_bots": normalized_bots}
    if sim_swap_venue is not None:
        sim_kwargs["sim_swap_venue"] = sim_swap_venue
    rows.extend(list_due_simulated_execution_markouts(limit=row_limit, **sim_kwargs))
    def queue_sort_key(row):
        raw_horizon = row.get("horizon_seconds")
        try:
            horizon = int(raw_horizon) if not isinstance(raw_horizon, bool) else -1
        except (TypeError, ValueError, OverflowError):
            horizon = -1
        return (
            0 if row.get("queue_time_invalid") == 1 else 1,
            str(row.get("next_attempt_at") or row.get("due_at") or ""),
            str(row.get("due_at") or ""),
            str(row.get("intent_id") or ""),
            horizon,
        )

    rows.sort(key=queue_sort_key)
    if row_limit < 2 or not rows:
        return rows[:row_limit]
    scopes = {
        str(row.get("telemetry_scope") or "").upper() for row in rows
    }
    if not {"LIVE", "SIM"} <= scopes:
        return rows[:row_limit]
    selected = {0}
    first_scope = str(rows[0].get("telemetry_scope") or "").upper()
    for index, row in enumerate(rows[1:], start=1):
        if str(row.get("telemetry_scope") or "").upper() != first_scope:
            selected.add(index)
            break
    for index in range(1, len(rows)):
        if len(selected) >= row_limit:
            break
        selected.add(index)
    return [rows[index] for index in sorted(selected)]


def has_due_execution_markouts(*, producer_bots=None) -> bool:
    """Return whether LIVE or SIM markout work is currently runnable.

    This intentionally stays read-only so frequent schedulers do not contend
    for SQLite's single writer lock while the queue is idle. The advisory lock
    in ``process_due_tca_markouts`` remains the cross-process execution gate.
    """
    return execution_markout_due_summary(
        producer_bots=producer_bots
    )["due_count"] > 0


def execution_markout_due_summary(
    *, producer_bots=None, sim_swap_venue: str | None = None, live_swap_venue: str | None = None
) -> dict:
    """Summarize runnable work and the next valid LIVE/SIM queue deadline."""
    conn = get_connection()
    now_dt = _utcnow()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=timezone.utc)
    now = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    normalized_bots = _markout_producer_bots_db(producer_bots)
    live_filter, live_filter_params = _markout_producer_filter_db(
        normalized_bots,
        queue_table="execution_markouts",
        identity_column="intent_id",
        producer_table="order_intents",
    )
    venue_filter, venue_params = _live_swap_markout_venue_filter_db(live_swap_venue)
    live_filter += venue_filter
    live_filter_params += venue_params
    sim_filter, sim_filter_params = _markout_producer_filter_db(
        normalized_bots,
        queue_table="sim_execution_markouts",
        identity_column="entry_id",
        producer_table="expectancy_candidates",
    )
    venue_filter, venue_params = _sim_swap_markout_venue_filter_db(sim_swap_venue)
    sim_filter += venue_filter
    sim_filter_params += venue_params
    rows = conn.execute(
        f"""SELECT scope,
                   COALESCE(SUM(is_due), 0) AS due_count,
                   MIN(CASE WHEN is_due=1 THEN due_at END) AS oldest_due_at,
                   COALESCE(SUM(invalid_time), 0) AS invalid_time_count,
                   MIN(next_runnable_at) AS next_runnable_at
              FROM (
                    SELECT 'LIVE' AS scope, due_at,
                           CASE
                               WHEN {_MARKOUT_TIME_INVALID_SQL} THEN 1
                               WHEN due_at <= ? AND (
                                   next_attempt_at IS NULL OR next_attempt_at <= ?
                               ) THEN 1
                               ELSE 0
                           END AS is_due,
                           CASE WHEN {_MARKOUT_TIME_INVALID_SQL}
                                THEN 1 ELSE 0 END AS invalid_time,
                           CASE WHEN {_MARKOUT_TIME_VALID_SQL} THEN
                               CASE WHEN next_attempt_at IS NOT NULL
                                          AND next_attempt_at > due_at
                                    THEN next_attempt_at ELSE due_at END
                           END AS next_runnable_at
                      FROM execution_markouts
                     WHERE status='PENDING' {live_filter}
                    UNION ALL
                    SELECT 'SIM' AS scope, due_at,
                           CASE
                               WHEN {_MARKOUT_TIME_INVALID_SQL} THEN 1
                               WHEN due_at <= ? AND (
                                   next_attempt_at IS NULL OR next_attempt_at <= ?
                               ) THEN 1
                               ELSE 0
                           END AS is_due,
                           CASE WHEN {_MARKOUT_TIME_INVALID_SQL}
                                THEN 1 ELSE 0 END AS invalid_time,
                           CASE WHEN {_MARKOUT_TIME_VALID_SQL} THEN
                               CASE WHEN next_attempt_at IS NOT NULL
                                          AND next_attempt_at > due_at
                                    THEN next_attempt_at ELSE due_at END
                           END AS next_runnable_at
                      FROM sim_execution_markouts
                     WHERE status='PENDING' {sim_filter}
                   )
             GROUP BY scope""",
        (
            now,
            now,
            *live_filter_params,
            now,
            now,
            *sim_filter_params,
        ),
    ).fetchall()

    def scope_summary(row) -> dict:
        due_count = max(0, int(row["due_count"] if row else 0))
        invalid_count = max(
            0, int(row["invalid_time_count"] if row else 0)
        )
        oldest = str(row["oldest_due_at"] or "") if row else ""
        next_runnable = str(row["next_runnable_at"] or "") if row else ""
        overdue = 0.0
        next_seconds = None
        try:
            if oldest:
                oldest_dt = datetime.strptime(
                    oldest, "%Y-%m-%d %H:%M:%S"
                ).replace(tzinfo=timezone.utc)
                overdue = max(0.0, (now_dt - oldest_dt).total_seconds())
        except (TypeError, ValueError, OverflowError):
            overdue = 0.0
        try:
            if next_runnable:
                next_dt = datetime.strptime(
                    next_runnable, "%Y-%m-%d %H:%M:%S"
                ).replace(tzinfo=timezone.utc)
                next_seconds = max(0.0, (next_dt - now_dt).total_seconds())
        except (TypeError, ValueError, OverflowError):
            next_runnable = ""
            next_seconds = None
        return {
            "due_count": due_count,
            "oldest_due_at": oldest or None,
            "oldest_overdue_seconds": overdue,
            "next_runnable_at": next_runnable or None,
            "next_runnable_seconds": next_seconds,
            "timestamps_valid": invalid_count == 0,
        }

    empty_scope = scope_summary(None)
    scopes = {"LIVE": dict(empty_scope), "SIM": dict(empty_scope)}
    for row in rows:
        scope = str(row["scope"] or "").upper()
        if scope in scopes:
            scopes[scope] = scope_summary(row)
    due_count = sum(item["due_count"] for item in scopes.values())
    oldest_values = [
        item["oldest_due_at"] for item in scopes.values()
        if item["oldest_due_at"]
    ]
    oldest_due_at = min(oldest_values) if oldest_values else None
    oldest_overdue_seconds = max(
        (item["oldest_overdue_seconds"] for item in scopes.values()),
        default=0.0,
    )
    next_values = [
        item["next_runnable_at"] for item in scopes.values()
        if item["next_runnable_at"]
    ]
    next_runnable_at = min(next_values) if next_values else None
    next_seconds_values = [
        item["next_runnable_seconds"] for item in scopes.values()
        if item["next_runnable_seconds"] is not None
    ]
    return {
        "due_count": due_count,
        "oldest_due_at": oldest_due_at,
        "oldest_overdue_seconds": oldest_overdue_seconds,
        "next_runnable_at": next_runnable_at,
        "next_runnable_seconds": (
            min(next_seconds_values) if next_seconds_values else None
        ),
        "timestamps_valid": all(
            item["timestamps_valid"] for item in scopes.values()
        ),
        "scopes": scopes,
    }


def _simulated_execution_evidence_health_snapshot(
    bot_name: str,
    *,
    now: str | None = None,
    overdue_grace_seconds: int = 60,
    _snapshot_connection,
) -> dict:
    """Read SIM evidence through a transaction owned by the public wrapper."""
    normalized_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if normalized_bot not in _SIM_TCA_BOTS:
        raise ValueError("simulated evidence health bot is unsupported")
    if (
        isinstance(overdue_grace_seconds, bool)
        or not isinstance(overdue_grace_seconds, int)
        or not 5 <= overdue_grace_seconds <= 3_600
    ):
        raise ValueError("simulated evidence overdue grace is invalid")
    if now is None:
        now_dt = _utcnow()
        now_text = now_dt.strftime("%Y-%m-%d %H:%M:%S")
    else:
        now_text, now_dt = _trade_timestamp_db(
            now, "simulated evidence health time"
        )
    grace_text = (now_dt - timedelta(seconds=overdue_grace_seconds)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    if _snapshot_connection is None:
        raise ValueError("SIM evidence snapshot connection is required")
    conn = _snapshot_connection
    owns_read_transaction = False
    evidence_cte = f"""
        WITH scoped_candidates AS (
            SELECT candidate.entry_id, candidate.candidate_time,
                   candidate.bot_name, candidate.symbol AS candidate_symbol
              FROM expectancy_candidates AS candidate
             WHERE candidate.bot_name=? AND candidate.mode='SIM'
        ),
        evidence_entries AS (
            SELECT candidate.entry_id, candidate.candidate_time,
                   candidate.bot_name, candidate.candidate_symbol
              FROM scoped_candidates AS candidate
             WHERE (
                    EXISTS (
                        SELECT 1 FROM sim_execution_markouts AS markout
                         WHERE markout.entry_id=candidate.entry_id
                    )
                    OR EXISTS (
                        SELECT 1 FROM candidate_microstructure AS micro
                         WHERE micro.entry_id=candidate.entry_id
                           AND micro.bot_name=candidate.bot_name
                           AND micro.mode='SIM'
                           AND micro.stage='arrival_book_unavailable'
                    )
               )
        ),
        tca_only_entries AS (
            SELECT candidate.entry_id
              FROM scoped_candidates AS candidate
             WHERE EXISTS (
                       SELECT 1 FROM sim_execution_tca AS tca
                        WHERE tca.entry_id=candidate.entry_id
                   )
               AND NOT EXISTS (
                       SELECT 1 FROM sim_execution_markouts AS markout
                        WHERE markout.entry_id=candidate.entry_id
                   )
               AND NOT EXISTS (
                       SELECT 1 FROM candidate_microstructure AS micro
                        WHERE micro.entry_id=candidate.entry_id
                          AND micro.bot_name=candidate.bot_name
                          AND micro.mode='SIM'
                          AND micro.stage='arrival_book_unavailable'
                   )
        ),
        tca_counts AS (
            SELECT evidence_entries.entry_id,
                   COALESCE(SUM(CASE WHEN tca.stage='arrival'
                                     THEN 1 ELSE 0 END), 0) AS arrival_count,
                   COALESCE(SUM(CASE WHEN tca.stage='fill'
                                     THEN 1 ELSE 0 END), 0) AS fill_count,
                   COALESCE(SUM(CASE WHEN tca.stage NOT IN (
                                         'arrival','fill','markout_1s',
                                         'markout_10s','markout_60s',
                                         'markout_300s','markout_900s'
                                     ) THEN 1 ELSE 0 END), 0)
                       AS unexpected_stage_count,
                   MIN(CASE WHEN tca.stage='arrival'
                            THEN tca.measured_at END) AS arrival_at,
                   MIN(CASE WHEN tca.stage='fill'
                            THEN tca.measured_at END) AS fill_at,
                   MIN(CASE WHEN tca.stage='arrival' THEN
                     CASE WHEN json_valid(tca.payload_json)=1 THEN
                       CASE WHEN json_type(tca.payload_json, '$')='object'
                                  AND (SELECT COUNT(*)
                                         FROM json_each(tca.payload_json))
                                      =(SELECT COUNT(DISTINCT key)
                                          FROM json_each(tca.payload_json))
                            THEN json(tca.payload_json) END
                     END
                   END) AS arrival_payload_canonical,
                   COALESCE(SUM(CASE WHEN tca.stage='fill' THEN
                     CASE WHEN json_valid(tca.payload_json)=1 THEN
                       CASE
                         WHEN json_type(tca.payload_json, '$')='object'
                          AND (SELECT COUNT(*)
                                 FROM json_each(tca.payload_json))
                              =(SELECT COUNT(DISTINCT key)
                                  FROM json_each(tca.payload_json))
                          AND (
                              json_type(
                                  tca.payload_json, '$.bot_name'
                              ) IS NULL
                              OR (
                                  json_type(
                                      tca.payload_json, '$.bot_name'
                                  )='text'
                                  AND upper(trim(json_extract(
                                      tca.payload_json, '$.bot_name'
                                  )))=evidence_entries.bot_name
                              )
                          )
                          AND (
                              json_type(tca.payload_json, '$.mode') IS NULL
                              OR (
                                  json_type(
                                      tca.payload_json, '$.mode'
                                  )='text'
                                  AND upper(trim(json_extract(
                                      tca.payload_json, '$.mode'
                                  )))='SIM'
                              )
                          )
                          AND (
                              json_type(
                                  tca.payload_json, '$.research_simulated'
                              ) IS NULL
                              OR json_type(
                                  tca.payload_json, '$.research_simulated'
                              )='true'
                          )
                         THEN 1 ELSE 0
                       END
                     ELSE 0 END
                   ELSE 0 END), 0) AS fill_payload_contract_count
              FROM evidence_entries
              LEFT JOIN sim_execution_tca AS tca
                ON tca.entry_id=evidence_entries.entry_id
             GROUP BY evidence_entries.entry_id
        ),
        unavailable_counts AS (
            SELECT evidence_entries.entry_id,
                   COUNT(micro.entry_id) AS unavailable_count,
                   COALESCE(SUM(CASE
                     WHEN micro.entry_id IS NULL THEN 0
                     WHEN micro.source!='sim_tca_capture'
                       OR micro.sequence_status!='capture_failed'
                       OR json_valid(micro.payload_json)!=1
                     THEN 0
                     ELSE CASE
                       WHEN json_type(micro.payload_json, '$')='object'
                        AND (SELECT COUNT(*)
                               FROM json_each(micro.payload_json))=8
                        AND json_type(
                                micro.payload_json, '$.bot_name'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.bot_name'
                            )=evidence_entries.bot_name
                        AND json_type(
                                micro.payload_json, '$.mode'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.mode'
                            )='SIM'
                        AND json_type(
                                micro.payload_json, '$.research_simulated'
                            )='true'
                        AND json_type(
                                micro.payload_json, '$.markouts_scheduled'
                            )='true'
                        AND json_type(
                                micro.payload_json,
                                '$.capture_contract_schema'
                            )='integer'
                        AND json_extract(
                                micro.payload_json,
                                '$.capture_contract_schema'
                            )={int(SIM_CAPTURE_CONTRACT_SCHEMA)}
                        AND json_type(
                                micro.payload_json, '$.capture_anchor_utc'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.capture_anchor_utc'
                            )=micro.measured_at
                        AND json_type(
                                micro.payload_json, '$.reason'
                            )='text'
                        AND length(trim(json_extract(
                                micro.payload_json, '$.reason'
                            ))) BETWEEN 1 AND 100
                        AND json_type(
                                micro.payload_json, '$.error_type'
                            )='text'
                        AND length(trim(json_extract(
                                micro.payload_json, '$.error_type'
                            ))) BETWEEN 1 AND 100
                       THEN 1 ELSE 0
                     END
                   END), 0) AS unavailable_contract_count,
                   MIN(micro.measured_at) AS unavailable_at,
                   MIN(micro.symbol) AS unavailable_symbol
              FROM evidence_entries
              LEFT JOIN candidate_microstructure AS micro
                ON micro.entry_id=evidence_entries.entry_id
               AND micro.bot_name=evidence_entries.bot_name
               AND micro.mode='SIM'
               AND micro.stage='arrival_book_unavailable'
             GROUP BY evidence_entries.entry_id
        ),
        available_book_counts AS (
            SELECT evidence_entries.entry_id,
                   COUNT(micro.entry_id) AS available_book_count,
                   COALESCE(SUM(CASE
                     WHEN micro.entry_id IS NULL
                       OR json_valid(micro.payload_json)!=1
                     THEN 0
                     ELSE CASE
                       WHEN json_type(micro.payload_json, '$')='object'
                        AND (SELECT COUNT(*)
                               FROM json_each(micro.payload_json))
                            =(SELECT COUNT(DISTINCT key)
                                FROM json_each(micro.payload_json))
                        AND (
                            json_type(micro.payload_json, '$.bot_name') IS NULL
                            OR (
                                json_type(
                                    micro.payload_json, '$.bot_name'
                                )='text'
                                AND upper(trim(json_extract(
                                    micro.payload_json, '$.bot_name'
                                )))=evidence_entries.bot_name
                            )
                        )
                        AND (
                            json_type(micro.payload_json, '$.mode') IS NULL
                            OR (
                                json_type(micro.payload_json, '$.mode')='text'
                                AND upper(trim(json_extract(
                                    micro.payload_json, '$.mode'
                                )))='SIM'
                            )
                        )
                        AND (
                            json_type(
                                micro.payload_json, '$.research_simulated'
                            ) IS NULL
                            OR json_type(
                                micro.payload_json, '$.research_simulated'
                            )='true'
                        )
                       THEN 1 ELSE 0
                     END
                   END), 0) AS available_book_contract_count,
                   MIN(micro.measured_at) AS available_book_at,
                   MIN(micro.symbol) AS available_book_symbol,
                   MIN(CASE WHEN json_valid(micro.payload_json)=1 THEN
                     CASE WHEN json_type(micro.payload_json, '$')='object'
                                AND (SELECT COUNT(*)
                                       FROM json_each(micro.payload_json))
                                    =(SELECT COUNT(DISTINCT key)
                                        FROM json_each(micro.payload_json))
                          THEN json(micro.payload_json) END
                   END) AS available_book_payload_canonical
              FROM evidence_entries
              LEFT JOIN candidate_microstructure AS micro
                ON micro.entry_id=evidence_entries.entry_id
               AND micro.bot_name=evidence_entries.bot_name
               AND micro.mode='SIM'
               AND micro.stage='arrival_book'
               AND micro.source='sim_tca_rest_orderbook'
               AND micro.sequence_status='unverified_unified_orderbook'
             GROUP BY evidence_entries.entry_id
        ),
        markout_symbols AS (
            SELECT evidence_entries.entry_id,
                   COUNT(markout.entry_id) AS markout_count,
                   COUNT(DISTINCT markout.symbol) AS markout_symbol_count,
                   COALESCE(SUM(CASE
                     WHEN typeof(markout.symbol)='text'
                      AND length(trim(markout.symbol)) BETWEEN 1 AND 64
                     THEN 1 ELSE 0 END), 0) AS valid_markout_symbol_count,
                   MIN(markout.symbol) AS markout_symbol
              FROM evidence_entries
              LEFT JOIN sim_execution_markouts AS markout
                ON markout.entry_id=evidence_entries.entry_id
             GROUP BY evidence_entries.entry_id
        ),
        recovery_counts AS (
            SELECT evidence_entries.entry_id,
                   COUNT(micro.entry_id) AS recovery_count,
                   COALESCE(SUM(CASE
                     WHEN micro.entry_id IS NULL THEN 0
                     WHEN micro.source!='sim_tca_capture'
                       OR micro.sequence_status!='capture_recovered'
                       OR json_valid(micro.payload_json)!=1
                     THEN 0
                     ELSE CASE
                       WHEN json_type(micro.payload_json, '$')='object'
                        AND (SELECT COUNT(*)
                               FROM json_each(micro.payload_json))=6
                        AND json_type(
                                micro.payload_json, '$.bot_name'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.bot_name'
                            )=evidence_entries.bot_name
                        AND json_type(
                                micro.payload_json, '$.mode'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.mode'
                            )='SIM'
                        AND json_type(
                                micro.payload_json, '$.research_simulated'
                            )='true'
                        AND json_type(
                                micro.payload_json, '$.reason'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.reason'
                            )='arrival_book_available'
                        AND json_type(
                                micro.payload_json,
                                '$.capture_contract_schema'
                            )='integer'
                        AND json_extract(
                                micro.payload_json,
                                '$.capture_contract_schema'
                            )={int(SIM_CAPTURE_CONTRACT_SCHEMA)}
                        AND json_type(
                                micro.payload_json, '$.capture_anchor_utc'
                            )='text'
                        AND json_extract(
                                micro.payload_json, '$.capture_anchor_utc'
                            )=micro.measured_at
                       THEN 1 ELSE 0
                     END
                   END), 0) AS recovery_contract_count,
                   MIN(micro.measured_at) AS recovery_at,
                   MIN(micro.symbol) AS recovery_symbol
              FROM evidence_entries
              LEFT JOIN candidate_microstructure AS micro
                ON micro.entry_id=evidence_entries.entry_id
               AND micro.bot_name=evidence_entries.bot_name
               AND micro.mode='SIM'
               AND micro.stage='arrival_book_recovered'
             GROUP BY evidence_entries.entry_id
        ),
        tca_shape_base AS (
            SELECT evidence_entries.entry_id,
                   evidence_entries.candidate_time,
                   evidence_entries.candidate_symbol,
                   tca_counts.arrival_count,
                   tca_counts.fill_count,
                   tca_counts.unexpected_stage_count,
                   tca_counts.arrival_at,
                   tca_counts.fill_at,
                   tca_counts.arrival_payload_canonical,
                   tca_counts.fill_payload_contract_count,
                   unavailable_counts.unavailable_count,
                   unavailable_counts.unavailable_contract_count,
                   unavailable_counts.unavailable_at,
                   unavailable_counts.unavailable_symbol,
                   available_book_counts.available_book_count,
                   available_book_counts.available_book_contract_count,
                   available_book_counts.available_book_at,
                   available_book_counts.available_book_symbol,
                   available_book_counts.available_book_payload_canonical,
                   markout_symbols.markout_count,
                   markout_symbols.markout_symbol_count,
                   markout_symbols.valid_markout_symbol_count,
                   markout_symbols.markout_symbol,
                   recovery_counts.recovery_count,
                   recovery_counts.recovery_contract_count,
                   recovery_counts.recovery_at,
                   recovery_counts.recovery_symbol,
                   CASE
                     WHEN tca_counts.arrival_count=1
                      AND tca_counts.fill_count=1
                      AND unavailable_counts.unavailable_count=0
                      AND recovery_counts.recovery_count=0
                      AND tca_counts.unexpected_stage_count=0
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(tca_counts.arrival_at))
                          =tca_counts.arrival_at
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(tca_counts.fill_at))
                          =tca_counts.fill_at
                      AND tca_counts.arrival_at<=tca_counts.fill_at
                     THEN 'AVAILABLE'
                     WHEN tca_counts.arrival_count=1
                      AND tca_counts.fill_count=1
                      AND unavailable_counts.unavailable_count=1
                      AND unavailable_counts.unavailable_contract_count=1
                      AND available_book_counts.available_book_count=1
                      AND available_book_counts.available_book_contract_count=1
                      AND recovery_counts.recovery_count=1
                      AND recovery_counts.recovery_contract_count=1
                      AND tca_counts.fill_payload_contract_count=1
                      AND tca_counts.unexpected_stage_count=0
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(tca_counts.arrival_at))
                          =tca_counts.arrival_at
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(tca_counts.fill_at))
                          =tca_counts.fill_at
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(unavailable_counts.unavailable_at))
                          =unavailable_counts.unavailable_at
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(recovery_counts.recovery_at))
                          =recovery_counts.recovery_at
                      AND tca_counts.arrival_at=tca_counts.fill_at
                      AND tca_counts.fill_at=unavailable_counts.unavailable_at
                      AND unavailable_counts.unavailable_at=
                          recovery_counts.recovery_at
                      AND recovery_counts.recovery_at=
                          available_book_counts.available_book_at
                      AND tca_counts.arrival_payload_canonical=
                          available_book_counts.available_book_payload_canonical
                      AND unavailable_counts.unavailable_symbol=
                          recovery_counts.recovery_symbol
                      AND recovery_counts.recovery_symbol=
                          available_book_counts.available_book_symbol
                      AND markout_symbols.markout_symbol_count=1
                      AND markout_symbols.valid_markout_symbol_count=
                          markout_symbols.markout_count
                      AND recovery_counts.recovery_symbol=
                          markout_symbols.markout_symbol
                      AND (
                          lower(trim(evidence_entries.candidate_symbol))=
                              lower(trim(markout_symbols.markout_symbol))
                          OR (
                              (instr(evidence_entries.candidate_symbol, '/')=0
                               OR instr(markout_symbols.markout_symbol, '/')=0)
                              AND lower(CASE
                                  WHEN instr(
                                      evidence_entries.candidate_symbol, '/'
                                  )>0
                                  THEN substr(
                                      evidence_entries.candidate_symbol,
                                      1,
                                      instr(
                                          evidence_entries.candidate_symbol, '/'
                                      )-1
                                  )
                                  ELSE evidence_entries.candidate_symbol
                              END)=lower(CASE
                                  WHEN instr(
                                      markout_symbols.markout_symbol, '/'
                                  )>0
                                  THEN substr(
                                      markout_symbols.markout_symbol,
                                      1,
                                      instr(
                                          markout_symbols.markout_symbol, '/'
                                      )-1
                                  )
                                  ELSE markout_symbols.markout_symbol
                              END)
                          )
                      )
                     THEN 'RECOVERED'
                     WHEN tca_counts.arrival_count=0
                      AND tca_counts.fill_count=0
                      AND unavailable_counts.unavailable_count=1
                      AND recovery_counts.recovery_count=0
                      AND tca_counts.unexpected_stage_count=0
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(unavailable_counts.unavailable_at))
                          =unavailable_counts.unavailable_at
                     THEN 'UNAVAILABLE'
                     ELSE 'INVALID'
                   END AS shape_kind,
                   CASE
                     WHEN tca_counts.arrival_count=1
                      AND tca_counts.fill_count=1
                      AND unavailable_counts.unavailable_count=0
                      AND recovery_counts.recovery_count=0
                      AND tca_counts.unexpected_stage_count=0
                     THEN 'AVAILABLE'
                     WHEN tca_counts.arrival_count=1
                      AND tca_counts.fill_count=1
                      AND unavailable_counts.unavailable_count=1
                      AND unavailable_counts.unavailable_contract_count=1
                      AND available_book_counts.available_book_count=1
                      AND available_book_counts.available_book_contract_count=1
                      AND recovery_counts.recovery_count=1
                      AND recovery_counts.recovery_contract_count=1
                      AND tca_counts.fill_payload_contract_count=1
                      AND tca_counts.unexpected_stage_count=0
                      AND tca_counts.arrival_payload_canonical=
                          available_book_counts.available_book_payload_canonical
                      AND markout_symbols.markout_symbol_count=1
                      AND markout_symbols.valid_markout_symbol_count=
                          markout_symbols.markout_count
                      AND recovery_counts.recovery_symbol=
                          markout_symbols.markout_symbol
                      AND (
                          lower(trim(evidence_entries.candidate_symbol))=
                              lower(trim(markout_symbols.markout_symbol))
                          OR (
                              (instr(evidence_entries.candidate_symbol, '/')=0
                               OR instr(markout_symbols.markout_symbol, '/')=0)
                              AND lower(CASE
                                  WHEN instr(
                                      evidence_entries.candidate_symbol, '/'
                                  )>0
                                  THEN substr(
                                      evidence_entries.candidate_symbol,
                                      1,
                                      instr(
                                          evidence_entries.candidate_symbol, '/'
                                      )-1
                                  )
                                  ELSE evidence_entries.candidate_symbol
                              END)=lower(CASE
                                  WHEN instr(
                                      markout_symbols.markout_symbol, '/'
                                  )>0
                                  THEN substr(
                                      markout_symbols.markout_symbol,
                                      1,
                                      instr(
                                          markout_symbols.markout_symbol, '/'
                                      )-1
                                  )
                                  ELSE markout_symbols.markout_symbol
                              END)
                          )
                      )
                     THEN 'RECOVERED'
                     WHEN tca_counts.arrival_count=0
                      AND tca_counts.fill_count=0
                      AND unavailable_counts.unavailable_count=1
                      AND recovery_counts.recovery_count=0
                      AND tca_counts.unexpected_stage_count=0
                     THEN 'UNAVAILABLE'
                     ELSE 'INVALID'
                   END AS structural_kind
              FROM evidence_entries
              JOIN tca_counts USING (entry_id)
              JOIN unavailable_counts USING (entry_id)
              JOIN available_book_counts USING (entry_id)
              JOIN markout_symbols USING (entry_id)
              JOIN recovery_counts USING (entry_id)
        ),
        tca_shape_anchor AS (
            SELECT tca_shape_base.*,
                   CASE
                     WHEN shape_kind IN ('AVAILABLE','RECOVERED')
                     THEN fill_at
                     WHEN shape_kind='UNAVAILABLE' THEN unavailable_at
                     ELSE NULL
                   END AS raw_causal_anchor_at
              FROM tca_shape_base
        ),
        tca_shape AS (
            SELECT tca_shape_anchor.*,
                   CASE
                     WHEN raw_causal_anchor_at IS NOT NULL
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(candidate_time))=candidate_time
                      AND candidate_time<=raw_causal_anchor_at
                     THEN raw_causal_anchor_at
                     ELSE NULL
                   END AS causal_anchor_at,
                   CASE
                     WHEN raw_causal_anchor_at IS NOT NULL
                      AND strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(candidate_time))=candidate_time
                      AND candidate_time>raw_causal_anchor_at
                     THEN 1 ELSE 0
                   END AS candidate_after_anchor
              FROM tca_shape_anchor
        )
    """
    try:
        if owns_read_transaction:
            conn.execute("BEGIN")
        entry = conn.execute(
            evidence_cte
            + """
        SELECT COUNT(*) AS entry_count,
               (SELECT COUNT(*) FROM tca_only_entries) AS tca_only_entry_count,
               MAX(candidate_time) AS latest_entry_at,
               COALESCE(SUM(CASE WHEN causal_anchor_at IS NOT NULL
                                       AND shape_kind IN
                                           ('AVAILABLE','RECOVERED')
                                 THEN 1 ELSE 0 END), 0)
                   AS complete_tca_count,
               COALESCE(SUM(CASE WHEN causal_anchor_at IS NOT NULL
                                       AND shape_kind='UNAVAILABLE'
                                 THEN 1 ELSE 0 END), 0)
                   AS unavailable_tca_count,
               COALESCE(SUM(CASE WHEN unavailable_count>0
                                      AND (arrival_count>0 OR fill_count>0)
                                      AND shape_kind!='RECOVERED'
                                 THEN 1 ELSE 0 END), 0)
                   AS conflicting_tca_count,
                COALESCE(SUM(CASE WHEN arrival_count>1 OR fill_count>1
                                  THEN 1 ELSE 0 END), 0)
                    AS duplicate_tca_count,
                COALESCE(SUM(CASE WHEN unexpected_stage_count>0
                                  THEN 1 ELSE 0 END), 0)
                    AS unexpected_tca_stage_count,
                COALESCE(SUM(candidate_after_anchor), 0)
                    AS candidate_after_anchor_count,
                COALESCE(SUM(CASE WHEN structural_kind!='INVALID'
                                       AND causal_anchor_at IS NULL
                    THEN 1 ELSE 0 END), 0) AS invalid_tca_time_count,
                COALESCE(SUM(CASE WHEN causal_anchor_at IS NULL
                                      AND NOT (arrival_count>1 OR fill_count>1)
                                      AND unexpected_stage_count=0
                                      AND NOT (
                                          unavailable_count>0
                                          AND (arrival_count>0 OR fill_count>0)
                                      )
                                      AND NOT (
                                          structural_kind!='INVALID'
                                          AND causal_anchor_at IS NULL
                                      )
                                  THEN 1 ELSE 0 END), 0)
                    AS incomplete_tca_count,
                COALESCE(SUM(CASE WHEN causal_anchor_at IS NULL
                                  THEN 1 ELSE 0 END), 0) AS invalid_tca_count
               ,COALESCE(SUM(CASE WHEN causal_anchor_at IS NULL
                                       AND EXISTS (
                                           SELECT 1
                                             FROM sim_execution_markouts pending
                                            WHERE pending.entry_id=tca_shape.entry_id
                                              AND pending.status='PENDING'
                                       )
                                  THEN 1 ELSE 0 END), 0)
                    AS active_invalid_tca_count
          FROM tca_shape
            """,
            (normalized_bot,),
        ).fetchone()
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "SIM execution evidence health entry snapshot",
            )
        raise
    try:
        entry_count = max(0, int(entry["entry_count"] or 0))
        tca_only_entry_count = max(0, int(entry["tca_only_entry_count"] or 0))
        complete_tca = max(0, int(entry["complete_tca_count"] or 0))
        unavailable_tca = max(0, int(entry["unavailable_tca_count"] or 0))
        conflicting_tca = max(0, int(entry["conflicting_tca_count"] or 0))
        duplicate_tca = max(0, int(entry["duplicate_tca_count"] or 0))
        unexpected_tca_stage = max(
            0, int(entry["unexpected_tca_stage_count"] or 0)
        )
        candidate_after_anchor = max(
            0, int(entry["candidate_after_anchor_count"] or 0)
        )
        invalid_tca_time = max(0, int(entry["invalid_tca_time_count"] or 0))
        incomplete_tca = max(0, int(entry["incomplete_tca_count"] or 0))
        invalid_tca = max(0, int(entry["invalid_tca_count"] or 0))
        active_invalid_tca = max(0, int(entry["active_invalid_tca_count"] or 0))
        expected_horizons = (1, 10, 60, 300, 900)
        horizon_sql = ",".join("?" for _ in expected_horizons)
        markout_mirror_cte = evidence_cte + """
        , markout_mirrors AS (
            SELECT markout.entry_id, markout.horizon_seconds,
                   COUNT(tca.id) AS mirror_count,
                   MIN(tca.measured_at) AS mirror_at
              FROM sim_execution_markouts AS markout
              JOIN evidence_entries
                ON evidence_entries.entry_id=markout.entry_id
              LEFT JOIN sim_execution_tca AS tca
                ON tca.entry_id=markout.entry_id
               AND tca.stage=(
                   'markout_' || CAST(markout.horizon_seconds AS TEXT) || 's'
               )
             GROUP BY markout.entry_id, markout.horizon_seconds
        )
        """
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "SIM execution evidence health entry validation",
            )
        raise
    try:
        markouts = conn.execute(
            markout_mirror_cte
            + f"""
        SELECT COUNT(*) AS observed_count,
               COALESCE(SUM(CASE WHEN markout.horizon_seconds IN ({horizon_sql})
                                 THEN 1 ELSE 0 END), 0) AS expected_rows,
               COALESCE(SUM(CASE WHEN markout.horizon_seconds NOT IN ({horizon_sql})
                                 THEN 1 ELSE 0 END), 0) AS unexpected_rows,
               COALESCE(SUM(CASE WHEN markout.status='COMPLETE'
                                 THEN 1 ELSE 0 END), 0) AS complete_count,
               COALESCE(SUM(CASE WHEN markout.status='FAILED'
                                 THEN 1 ELSE 0 END), 0) AS failed_count,
               COALESCE(SUM(CASE WHEN markout.status='PENDING'
                                      AND markout.due_at>? THEN 1 ELSE 0 END), 0)
                   AS pending_not_due_count,
               COALESCE(SUM(CASE WHEN markout.status='PENDING'
                                      AND markout.due_at<=?
                                      AND markout.due_at>=? THEN 1 ELSE 0 END), 0)
                   AS pending_grace_count,
               COALESCE(SUM(CASE WHEN markout.status='PENDING'
                                      AND markout.due_at<? THEN 1 ELSE 0 END), 0)
                   AS overdue_count,
               COALESCE(SUM(CASE WHEN markout.status NOT IN
                                      ('PENDING','COMPLETE','FAILED')
                                 THEN 1 ELSE 0 END), 0) AS invalid_status_count,
                COALESCE(SUM(CASE WHEN
                   (markout.status='COMPLETE' AND (
                       strftime('%Y-%m-%d %H:%M:%S',
                                julianday(markout.measured_at)) IS NULL
                       OR strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(markout.measured_at))
                          !=markout.measured_at
                       OR typeof(markout.mark_price) NOT IN ('integer','real')
                       OR markout.mark_price<=0
                       OR typeof(markout.markout_bps) NOT IN ('integer','real')
                       OR markout.failed_at IS NOT NULL
                   ))
                   OR (markout.status='FAILED' AND (
                       strftime('%Y-%m-%d %H:%M:%S',
                                julianday(markout.failed_at)) IS NULL
                       OR strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(markout.failed_at))
                          !=markout.failed_at
                   ))
                   OR (markout.status='PENDING' AND (
                       markout.failed_at IS NOT NULL
                       OR markout.measured_at IS NOT NULL
                       OR markout.mark_price IS NOT NULL
                       OR markout.markout_bps IS NOT NULL
                    )) THEN 1 ELSE 0 END), 0) AS invalid_result_count,
               COALESCE(SUM(CASE WHEN markout.status='PENDING' AND (
                       markout.failed_at IS NOT NULL
                       OR markout.measured_at IS NOT NULL
                       OR markout.mark_price IS NOT NULL
                       OR markout.markout_bps IS NOT NULL
                   ) THEN 1 ELSE 0 END), 0) AS active_invalid_result_count,
                COALESCE(SUM(CASE WHEN
                   strftime('%Y-%m-%d %H:%M:%S', julianday(markout.due_at))
                       IS NULL
                   OR strftime('%Y-%m-%d %H:%M:%S', julianday(markout.due_at))
                       !=markout.due_at
                   OR (markout.next_attempt_at IS NOT NULL AND (
                       strftime('%Y-%m-%d %H:%M:%S',
                                julianday(markout.next_attempt_at)) IS NULL
                       OR strftime('%Y-%m-%d %H:%M:%S',
                                   julianday(markout.next_attempt_at))
                          !=markout.next_attempt_at
                     )) THEN 1 ELSE 0 END), 0) AS invalid_time_count
               ,COALESCE(SUM(CASE WHEN markout.status='PENDING' AND (
                    strftime('%Y-%m-%d %H:%M:%S', julianday(markout.due_at))
                        IS NULL
                    OR strftime('%Y-%m-%d %H:%M:%S', julianday(markout.due_at))
                        !=markout.due_at
                    OR (markout.next_attempt_at IS NOT NULL AND (
                        strftime('%Y-%m-%d %H:%M:%S',
                                 julianday(markout.next_attempt_at)) IS NULL
                        OR strftime('%Y-%m-%d %H:%M:%S',
                                    julianday(markout.next_attempt_at))
                           !=markout.next_attempt_at
                    ))
                   ) THEN 1 ELSE 0 END), 0) AS active_invalid_time_count
               ,COALESCE(SUM(CASE WHEN
                    tca_shape.causal_anchor_at IS NULL
                    OR datetime(tca_shape.causal_anchor_at,
                                '+' || markout.horizon_seconds || ' seconds')
                       IS NULL
                    OR markout.due_at < datetime(
                           tca_shape.causal_anchor_at,
                           '+' || markout.horizon_seconds || ' seconds'
                       )
                     OR (markout.status='COMPLETE'
                         AND markout.measured_at < markout.due_at)
                     OR (markout.status='FAILED'
                         AND markout.failed_at < markout.due_at)
                      THEN 1 ELSE 0 END), 0) AS noncausal_count
               ,COALESCE(SUM(CASE WHEN markout.status='PENDING' AND (
                    tca_shape.causal_anchor_at IS NULL
                    OR datetime(tca_shape.causal_anchor_at,
                                '+' || markout.horizon_seconds || ' seconds')
                       IS NULL
                    OR markout.due_at < datetime(
                           tca_shape.causal_anchor_at,
                           '+' || markout.horizon_seconds || ' seconds'
                       )
                   ) THEN 1 ELSE 0 END), 0) AS active_noncausal_count
               ,COALESCE(SUM(CASE WHEN markout.status='COMPLETE'
                                       AND markout_mirrors.mirror_count=0
                                  THEN 1 ELSE 0 END), 0)
                    AS missing_complete_mirror_count
               ,COALESCE(SUM(CASE WHEN markout_mirrors.mirror_count>1
                                  THEN 1 ELSE 0 END), 0)
                    AS duplicate_mirror_count
               ,COALESCE(SUM(CASE WHEN markout.status!='COMPLETE'
                                       AND markout_mirrors.mirror_count>0
                                  THEN 1 ELSE 0 END), 0)
                    AS premature_mirror_count
               ,COALESCE(SUM(CASE WHEN markout.status='PENDING'
                                       AND markout_mirrors.mirror_count>0
                                  THEN 1 ELSE 0 END), 0)
                    AS active_premature_mirror_count
               ,COALESCE(SUM(CASE WHEN markout.status='COMPLETE'
                                       AND markout_mirrors.mirror_count=1
                                       AND markout_mirrors.mirror_at
                                           !=markout.measured_at
                                  THEN 1 ELSE 0 END), 0)
                    AS mirror_time_mismatch_count
          FROM sim_execution_markouts AS markout
          JOIN tca_shape ON tca_shape.entry_id=markout.entry_id
          JOIN markout_mirrors
            ON markout_mirrors.entry_id=markout.entry_id
           AND markout_mirrors.horizon_seconds=markout.horizon_seconds
            """,
            (
                normalized_bot,
                *expected_horizons,
                *expected_horizons,
                now_text,
                now_text,
                grace_text,
                grace_text,
            ),
        ).fetchone()
        if owns_read_transaction:
            conn.commit()
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "SIM execution evidence health markout snapshot",
            )
        raise
    observed = max(0, int(markouts["observed_count"] or 0))
    expected_rows = max(0, int(markouts["expected_rows"] or 0))
    unexpected = max(0, int(markouts["unexpected_rows"] or 0))
    expected_count = entry_count * len(expected_horizons)
    missing = max(0, expected_count - expected_rows)
    counts = {
        "complete_markout_count": max(0, int(markouts["complete_count"] or 0)),
        "failed_markout_count": max(0, int(markouts["failed_count"] or 0)),
        "pending_not_due_count": max(
            0, int(markouts["pending_not_due_count"] or 0)
        ),
        "pending_grace_count": max(
            0, int(markouts["pending_grace_count"] or 0)
        ),
        "overdue_markout_count": max(0, int(markouts["overdue_count"] or 0)),
        "invalid_status_count": max(
            0, int(markouts["invalid_status_count"] or 0)
        ),
        "invalid_result_count": max(
            0, int(markouts["invalid_result_count"] or 0)
        ),
        "active_invalid_result_count": max(
            0, int(markouts["active_invalid_result_count"] or 0)
        ),
        "invalid_time_count": max(0, int(markouts["invalid_time_count"] or 0)),
        "active_invalid_time_count": max(
            0, int(markouts["active_invalid_time_count"] or 0)
        ),
        "noncausal_markout_count": max(
            0, int(markouts["noncausal_count"] or 0)
        ),
        "active_noncausal_markout_count": max(
            0, int(markouts["active_noncausal_count"] or 0)
        ),
        "missing_complete_mirror_count": max(
            0, int(markouts["missing_complete_mirror_count"] or 0)
        ),
        "duplicate_markout_mirror_count": max(
            0, int(markouts["duplicate_mirror_count"] or 0)
        ),
        "premature_markout_mirror_count": max(
            0, int(markouts["premature_mirror_count"] or 0)
        ),
        "active_premature_markout_mirror_count": max(
            0, int(markouts["active_premature_mirror_count"] or 0)
        ),
        "markout_mirror_time_mismatch_count": max(
            0, int(markouts["mirror_time_mismatch_count"] or 0)
        ),
    }
    integrity_invalid = bool(
        invalid_tca
        or missing
        or unexpected
        or counts["invalid_status_count"]
        or counts["invalid_result_count"]
        or counts["invalid_time_count"]
        or counts["noncausal_markout_count"]
        or counts["missing_complete_mirror_count"]
        or counts["duplicate_markout_mirror_count"]
        or counts["premature_markout_mirror_count"]
        or counts["markout_mirror_time_mismatch_count"]
    )
    if integrity_invalid:
        reason = "evidence_integrity_invalid"
    elif counts["failed_markout_count"]:
        reason = "markout_failed"
    elif counts["overdue_markout_count"]:
        reason = "markout_overdue"
    else:
        reason = ""
    ok = not reason
    runtime_integrity_invalid = bool(
        active_invalid_tca
        or counts["invalid_status_count"]
        or counts["active_invalid_result_count"]
        or counts["active_invalid_time_count"]
        or counts["active_noncausal_markout_count"]
        or counts["active_premature_markout_mirror_count"]
    )
    if runtime_integrity_invalid:
        runtime_reason = "active_evidence_integrity_invalid"
    elif counts["overdue_markout_count"]:
        runtime_reason = "markout_overdue"
    else:
        runtime_reason = ""
    runtime_ok = not runtime_reason
    return {
        "ok": ok,
        "data_quality_ok": ok,
        "runtime_ok": runtime_ok,
        "component": "sim_execution_evidence",
        "state": (
            "awaiting_evidence"
            if entry_count == 0
            else "healthy" if ok else "degraded"
        ),
        "reason": reason,
        "runtime_state": "healthy" if runtime_ok else "degraded",
        "runtime_reason": runtime_reason,
        "bot_name": normalized_bot,
        "evidence_entry_count": entry_count,
        "tca_only_entry_count": tca_only_entry_count,
        "latest_entry_at": entry["latest_entry_at"],
        "complete_tca_entry_count": complete_tca,
        "unavailable_tca_entry_count": unavailable_tca,
        "invalid_tca_entry_count": invalid_tca,
        "active_invalid_tca_entry_count": active_invalid_tca,
        "incomplete_tca_entry_count": incomplete_tca,
        "conflicting_tca_entry_count": conflicting_tca,
        "duplicate_tca_entry_count": duplicate_tca,
        "unexpected_tca_stage_entry_count": unexpected_tca_stage,
        "candidate_after_anchor_entry_count": candidate_after_anchor,
        "invalid_tca_time_entry_count": invalid_tca_time,
        "expected_markout_count": expected_count,
        "observed_markout_count": observed,
        "missing_markout_count": missing,
        "unexpected_markout_count": unexpected,
        "overdue_grace_seconds": overdue_grace_seconds,
        **counts,
    }


def simulated_execution_evidence_health(
    bot_name: str,
    *,
    now: str | None = None,
    overdue_grace_seconds: int = 60,
) -> dict:
    """Return one transactionally consistent SIM evidence-health snapshot."""
    normalized_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if normalized_bot not in _SIM_TCA_BOTS:
        raise ValueError("simulated evidence health bot is unsupported")
    if (
        isinstance(overdue_grace_seconds, bool)
        or not isinstance(overdue_grace_seconds, int)
        or not 5 <= overdue_grace_seconds <= 3_600
    ):
        raise ValueError("simulated evidence overdue grace is invalid")
    if now is not None:
        _trade_timestamp_db(now, "simulated evidence health time")

    conn = get_connection()
    owns_read_transaction = not conn.in_transaction
    try:
        if owns_read_transaction:
            conn.execute("BEGIN")
        result = _simulated_execution_evidence_health_snapshot(
            normalized_bot,
            now=now,
            overdue_grace_seconds=overdue_grace_seconds,
            _snapshot_connection=conn,
        )
        if owns_read_transaction:
            conn.commit()
        return result
    except BaseException as exc:
        if owns_read_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "SIM execution evidence health snapshot",
            )
        raise


def quarantine_execution_markout(
    telemetry_scope: str,
    queue_rowid: int,
    error: str,
) -> bool:
    """Atomically fail one malformed persisted queue row by stable rowid."""
    if not isinstance(telemetry_scope, str):
        raise ValueError("markout telemetry scope must be LIVE or SIM")
    scope = telemetry_scope.strip().upper()
    if scope not in {"LIVE", "SIM"}:
        raise ValueError("markout telemetry scope must be LIVE or SIM")
    rowid = _positive_integer_db(queue_rowid, "markout queue rowid")
    if not isinstance(error, str) or not error.strip():
        raise ValueError("markout quarantine reason is required")
    table = "execution_markouts" if scope == "LIVE" else "sim_execution_markouts"
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        cursor = conn.execute(
            f"""UPDATE {table}
                    SET status='FAILED', attempts=CASE
                            WHEN typeof(attempts)='integer'
                             AND attempts>=0
                             AND attempts<9223372036854775807
                            THEN attempts+1 ELSE 1 END,
                        last_error=?, next_attempt_at=NULL, failed_at=?
                  WHERE rowid=? AND status='PENDING'""",
            (error.strip()[:500], _utcnow_str(), rowid),
        )
        conn.commit()
        return cursor.rowcount == 1
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "execution markout quarantine",
        )
        raise


def complete_execution_markout(
    intent_id: str,
    horizon_seconds: int,
    *,
    mark_price: float,
    markout_bps: float,
    tca_stage: str,
    tca_payload: dict,
    measured_at: str | None = None,
) -> bool:
    if isinstance(mark_price, bool) or isinstance(markout_bps, bool):
        raise ValueError("markout values must be finite numbers")
    try:
        price = float(mark_price)
        bps = float(markout_bps)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("markout values must be finite numbers") from exc
    if not math.isfinite(price) or price <= 0.0 or not math.isfinite(bps):
        raise ValueError("markout values must be finite and price must be positive")
    if isinstance(horizon_seconds, bool):
        raise ValueError("markout horizon must be a positive integer")
    try:
        horizon = int(horizon_seconds)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("markout horizon must be a positive integer") from exc
    if horizon <= 0 or horizon != horizon_seconds:
        raise ValueError("markout horizon must be a positive integer")
    if not isinstance(tca_payload, dict):
        raise ValueError("markout TCA stage and payload are required")
    stage = _validate_markout_tca_evidence_db(
        horizon=horizon,
        mark_price=price,
        markout_bps=bps,
        stage=tca_stage,
        payload=tca_payload,
        scope="LIVE",
    )
    try:
        encoded = json.dumps(tca_payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("markout TCA payload must be finite JSON") from exc

    observed_at, evidence_due_at = _markout_measured_at_db(
        tca_payload,
        measured_at,
    )
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        pending = conn.execute(
            """SELECT markout.due_at, markout.side,
                      markout.reference_price, markout.attempts,
                      markout.symbol, intent.mode AS parent_mode,
                      intent.symbol AS parent_symbol
                 FROM execution_markouts AS markout
            LEFT JOIN order_intents AS intent
                   ON intent.intent_id=markout.intent_id
                WHERE markout.intent_id=? AND markout.horizon_seconds=?
                  AND markout.status='PENDING'""",
            (str(intent_id), horizon),
        ).fetchone()
        if pending is not None:
            parent_present = (
                pending["parent_mode"] is not None
                or pending["parent_symbol"] is not None
            )
            if (
                parent_present
                and (
                    pending["parent_mode"] != "LIVE"
                    or not _candidate_symbol_matches_db(
                        pending["parent_symbol"], pending["symbol"]
                    )
                )
            ):
                raise ValueError("LIVE markout queue parent scope is invalid")
            _validate_markout_completion_time_db(
                pending,
                observed_at=observed_at,
                evidence_due_at=evidence_due_at,
                scope="LIVE",
            )
            prior_attempts = _validate_markout_completion_result_db(
                pending,
                mark_price=price,
                markout_bps=bps,
                payload=tca_payload,
                scope="LIVE",
            )
            evidence_payload = dict(tca_payload)
            evidence_payload["attempt_number"] = prior_attempts + 1
            evidence_payload["recovered_after_retry"] = prior_attempts > 0
            encoded = json.dumps(
                evidence_payload, sort_keys=True, allow_nan=False
            )
        cur = conn.execute(
            """UPDATE execution_markouts
                  SET status='COMPLETE', measured_at=?, failed_at=NULL, mark_price=?,
                      markout_bps=?, attempts=attempts+1, last_error=NULL,
                      next_attempt_at=NULL
                WHERE intent_id=? AND horizon_seconds=? AND status='PENDING'""",
            (observed_at, price, bps, str(intent_id), horizon),
        )
        if cur.rowcount == 1:
            _persist_execution_tca_stage(
                conn,
                str(intent_id),
                observed_at,
                stage,
                encoded,
                require_measured_at_match=True,
            )
        conn.commit()
        return cur.rowcount == 1
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "LIVE execution markout completion",
        )
        raise


_MARKOUT_RETRY_BASE_SECONDS = 30
_MARKOUT_RETRY_MAX_SECONDS = 300
_MARKOUT_RETRY_EXPIRY_SECONDS = 24 * 60 * 60


def _record_markout_failure(
    *,
    table: str,
    identity_column: str,
    identity_value: str,
    horizon: int,
    failure_reason: str,
    attempt_limit: int,
    retryable: bool,
) -> None:
    table = _safe_ident(table)
    identity_column = _safe_ident(identity_column)
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            f"""SELECT attempts,due_at
                  FROM {table}
                 WHERE {identity_column}=? AND horizon_seconds=?
                   AND status='PENDING'""",
            (identity_value, horizon),
        ).fetchone()
        if row is None:
            conn.commit()
            return

        attempts = int(row["attempts"] or 0) + 1
        now = _utcnow()
        if retryable:
            try:
                due_at = datetime.strptime(
                    str(row["due_at"]), "%Y-%m-%d %H:%M:%S"
                )
                expired = (
                    now - due_at
                ).total_seconds() >= _MARKOUT_RETRY_EXPIRY_SECONDS
            except (TypeError, ValueError, OverflowError):
                expired = True
            if expired:
                status = "FAILED"
                next_attempt_at = None
            else:
                exponent = min(max(0, attempts - 1), 16)
                retry_delay = min(
                    _MARKOUT_RETRY_MAX_SECONDS,
                    _MARKOUT_RETRY_BASE_SECONDS * (2**exponent),
                )
                status = "PENDING"
                next_attempt_at = (
                    now + timedelta(seconds=retry_delay)
                ).strftime("%Y-%m-%d %H:%M:%S")
        else:
            status = "FAILED" if attempts >= attempt_limit else "PENDING"
            next_attempt_at = None
        failed_at = (
            now.strftime("%Y-%m-%d %H:%M:%S")
            if status == "FAILED"
            else None
        )

        updated = conn.execute(
            f"""UPDATE {table}
                   SET attempts=?, status=?, last_error=?, next_attempt_at=?,
                       failed_at=?
                 WHERE {identity_column}=? AND horizon_seconds=?
                   AND status='PENDING'""",
            (
                attempts,
                status,
                failure_reason,
                next_attempt_at,
                failed_at,
                identity_value,
                horizon,
            ),
        )
        if updated.rowcount != 1:
            raise ValueError("markout failure update lost generation")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "execution markout failure persistence",
        )
        raise


def fail_execution_markout(
    intent_id: str,
    horizon_seconds: int,
    error: str,
    *,
    max_attempts: int = 5,
    retryable: bool = False,
) -> None:
    validated_intent_id = _order_id_text_db(intent_id)
    if validated_intent_id is None:
        raise ValueError("markout intent id is required")
    horizon = _positive_integer_db(horizon_seconds, "markout horizon")
    attempt_limit = _positive_integer_db(max_attempts, "markout max attempts")
    if not isinstance(retryable, bool):
        raise ValueError("markout retryable flag must be boolean")
    if not isinstance(error, str) or not error.strip():
        raise ValueError("markout failure reason is required")
    failure_reason = error.strip()[:500]
    _record_markout_failure(
        table="execution_markouts",
        identity_column="intent_id",
        identity_value=validated_intent_id,
        horizon=horizon,
        failure_reason=failure_reason,
        attempt_limit=attempt_limit,
        retryable=retryable,
    )


def _persist_simulated_execution_tca_stage(
    conn,
    entry_id: str,
    measured_at: str,
    stage: str,
    encoded: str,
    *,
    require_measured_at_match: bool = False,
) -> None:
    desired = _canonical_finite_json_object_db(encoded)
    if desired is None:
        raise ValueError("SIM TCA payload must be a finite JSON object")
    existing_rows = conn.execute(
        """SELECT measured_at, payload_json FROM sim_execution_tca
             WHERE entry_id=? AND stage=? ORDER BY id""",
        (entry_id, stage),
    ).fetchall()
    if require_measured_at_match and len(existing_rows) > 1:
        raise ValueError("conflicting SIM TCA evidence already exists")
    for row in existing_rows:
        existing = _canonical_finite_json_object_db(row["payload_json"])
        if (
            existing is None
            or existing[1] != desired[1]
            or (
                require_measured_at_match
                and str(row["measured_at"]) != measured_at
            )
        ):
            raise ValueError("conflicting SIM TCA evidence already exists")
    if existing_rows:
        return
    inserted = conn.execute(
        """INSERT INTO sim_execution_tca
           (entry_id, measured_at, stage, payload_json)
           VALUES (?, ?, ?, ?)""",
        (entry_id, measured_at, stage, encoded),
    )
    if inserted.rowcount != 1:
        raise ValueError("SIM TCA evidence persistence lost generation")


def _validate_sim_tca_payload_scope_db(payload: dict, bot_name: str) -> None:
    payload_bot = payload.get("bot_name")
    payload_mode = payload.get("mode")
    research_simulated = payload.get("research_simulated")
    if (
        ("bot_name" in payload and (
            not isinstance(payload_bot, str)
            or payload_bot.strip().upper() != bot_name
        ))
        or ("mode" in payload and (
            not isinstance(payload_mode, str)
            or payload_mode.strip().upper() != "SIM"
        ))
        or ("research_simulated" in payload and research_simulated is not True)
    ):
        raise ValueError("SIM TCA payload scope conflicts with candidate")


def record_simulated_execution_tca(
    entry_id: str, stage: str, payload: dict
) -> None:
    """Persist research-only SIM TCA without manufacturing a LIVE order intent."""
    validated_entry_id = _causal_entry_id_db(entry_id, required=True)
    if not isinstance(stage, str) or not stage.strip():
        raise ValueError("SIM TCA stage is required")
    validated_stage = stage.strip()
    if not isinstance(payload, dict):
        raise ValueError("SIM TCA payload must be a dictionary")
    try:
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("SIM TCA payload must be finite JSON") from exc
    conn = get_connection()
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidate = conn.execute(
            """SELECT bot_name FROM expectancy_candidates
                WHERE entry_id=? AND mode='SIM'""",
            (validated_entry_id,),
        ).fetchone()
        if candidate is None:
            raise ValueError("SIM TCA requires a persisted SIM candidate")
        _validate_sim_tca_payload_scope_db(payload, candidate["bot_name"])
        _persist_simulated_execution_tca_stage(
            conn,
            validated_entry_id,
            _utcnow_str(),
            validated_stage,
            encoded,
        )
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "SIM execution TCA persistence",
        )
        raise


_FEATURE_AVAILABILITY_TABLES = {"candidate": "candidate_feature_availability", "entry": "sim_feature_entry_bindings"}


def _feature_encode_db(value):
    from trading.candidate_feature_evidence import MAX_FEATURE_EVIDENCE_BYTES
    raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    if len(raw.encode("utf-8")) > MAX_FEATURE_EVIDENCE_BYTES:
        raise ValueError("feature evidence byte budget exceeded")
    return raw


def _feature_json_db(raw):
    from trading.candidate_feature_evidence import MAX_FEATURE_EVIDENCE_BYTES
    if not isinstance(raw, str) or len(raw.encode("utf-8")) > MAX_FEATURE_EVIDENCE_BYTES:
        raise ValueError("feature evidence JSON is oversized")
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate feature JSON key")
            result[key] = value
        return result
    def invalid(_value):
        raise ValueError("nonfinite feature JSON")
    try:
        return json.loads(raw, object_pairs_hook=unique, parse_constant=invalid)
    except (TypeError, ValueError, OverflowError, RecursionError) as exc:
        raise ValueError("invalid bounded feature evidence JSON") from exc


def _feature_proof_row_db(conn, family, entry_id):
    table = _FEATURE_AVAILABILITY_TABLES[family]
    sizes = {"entry_id": 64, "schema_version": 32, "facts_sha256": 64, "state": 16,
             "available_by_ms": 64, "witness_kind": 32, "clock_bound_kind": 64}
    sizes.update({"fact_json": 8192, "receipt_json": 8192, "bot_name": 32, "mode": 8, "symbol": 64}
                 if family == "candidate" else {"binding_json": 8192, "capsule_json": 8192})
    bounds = " AND ".join(f"({field} IS NULL OR length(CAST({field} AS BLOB))<={size})" for field, size in sizes.items())
    cursor = conn.execute(f"SELECT {','.join(sizes)} FROM {table} WHERE entry_id=? AND {bounds} LIMIT 2", (entry_id,))
    rows = cursor.fetchmany(2)
    if len(rows) != 1:
        # Distinguish absent original evidence from a corrupt oversized row.
        if conn.execute(f"SELECT 1 FROM {table} WHERE entry_id=? LIMIT 1", (entry_id,)).fetchone():
            raise ValueError("feature proof exceeds read budget")
        return None
    return dict(zip((item[0] for item in cursor.description), rows[0]))


def _read_candidate_feature_fact_db(conn, entry_id, proof=None):
    from trading.candidate_feature_evidence import decode_feature_evidence, build_feature_fact, feature_fact_sha256
    proof = _feature_proof_row_db(conn, "candidate", entry_id) if proof is None else proof
    if proof is None:
        return None
    fact = decode_feature_evidence(proof["fact_json"], kind="fact")
    cursor = conn.execute("""SELECT entry_id,bot_name,mode,symbol,candidate_time,schema_version,features_json
        FROM expectancy_candidates WHERE entry_id=? AND length(CAST(features_json AS BLOB))<=8192
        AND length(CAST(entry_id AS BLOB))<=64 AND length(CAST(bot_name AS BLOB))<=32
        AND length(CAST(mode AS BLOB))<=8 AND length(CAST(symbol AS BLOB))<=64
        AND length(CAST(candidate_time AS BLOB))<=32 AND length(CAST(schema_version AS BLOB))<=32 LIMIT 2""", (entry_id,))
    rows = cursor.fetchmany(2)
    directions = conn.execute("SELECT direction FROM expectancy_candidate_context WHERE entry_id=? "
                              "AND length(CAST(direction AS BLOB))<=8 LIMIT 2", (entry_id,)).fetchmany(2)
    if len(rows) != 1 or len(directions) != 1:
        raise ValueError("feature original candidate or direction is unavailable")
    row = dict(zip((item[0] for item in cursor.description), rows[0]))
    context = fact["context"]
    if (fact["entry_id"] != entry_id or tuple(proof[key] for key in ("bot_name", "mode", "symbol"))
            != tuple(context[key] for key in ("bot_name", "mode", "symbol"))
            or tuple(row[key] for key in ("bot_name", "mode", "symbol"))
            != tuple(context[key] for key in ("bot_name", "mode", "symbol"))
            or directions[0][0] != context["direction"]):
        raise ValueError("feature frozen scope conflicts")
    actual = build_feature_fact(entry_id=row["entry_id"], context=context, candidate_time=row["candidate_time"],
        feature_schema_version=row["schema_version"], features=_feature_json_db(row["features_json"]))
    if actual != fact or feature_fact_sha256(actual) != proof["facts_sha256"]:
        raise ValueError("feature original facts changed")
    return fact


def read_candidate_feature_evidence(conn, entry_id, *, cutoff_ms=None):
    """Read exact original facts and FirstACK in the caller's read snapshot."""
    from trading.candidate_feature_evidence import decode_feature_evidence, CLOCK_BOUND_KIND
    if not conn.in_transaction:
        raise ValueError("feature proof reader requires caller-owned snapshot")
    proof = _feature_proof_row_db(conn, "candidate", entry_id)
    if proof is not None and proof["state"] == "CONFLICT":
        raise ValueError("feature original facts conflict")
    if proof is None or proof["state"] == "PENDING" or proof["clock_bound_kind"] is None:
        return None
    fact = _read_candidate_feature_fact_db(conn, entry_id, proof)
    if (type(proof["schema_version"]) is not int or proof["schema_version"] != 1
            or proof["state"] != "ACKED" or proof["clock_bound_kind"] != CLOCK_BOUND_KIND
            or proof["witness_kind"] not in {"commit_ack", "recovery_read"}):
        raise ValueError("feature availability proof is invalid")
    receipt = decode_feature_evidence(proof["receipt_json"], kind="receipt")
    from trading.candidate_feature_evidence import build_feature_receipt
    expected = build_feature_receipt(fact, available_by_ms=proof["available_by_ms"])
    if receipt != expected or receipt["available_by_ms"] < _feature_minimum_db("candidate", fact):
        raise ValueError("feature FirstACK conflicts with original facts")
    if cutoff_ms is not None:
        cutoff = _required_finite_float_db(cutoff_ms, "feature cutoff", minimum=0.0)
        if receipt["available_by_ms"] > cutoff:
            return None
    return {"fact": fact, "receipt": receipt, "proof": proof}


def get_candidate_feature_receipt(*, entry_id, expected_fact_sha256, context):
    """Bounded read only; this getter never creates or repairs authority."""
    from trading.candidate_feature_evidence import normalize_feature_context, normalize_feature_receipt
    conn, began = None, False
    try:
        if not _INIT_DB_DONE:
            return None
        context = normalize_feature_context(context)
        conn = get_connection()
        if conn.in_transaction:
            return None
        conn.execute("BEGIN")
        began = True
        result = read_candidate_feature_evidence(conn, entry_id)
        if result is None:
            return None
        return normalize_feature_receipt(result["receipt"], expected_entry_id=entry_id,
            expected_fact_sha256=expected_fact_sha256, expected_context=context)
    except Exception:
        return None
    finally:
        if began:
            try:
                conn.rollback()
            except Exception as exc:
                _discard_feature_connection_db(conn, exc)


def _read_feature_entry_pair_db(conn, entry_id):
    from trading.sim_evidence_availability import read_sim_availability_facts
    prior = conn.getlimit(sqlite3.SQLITE_LIMIT_LENGTH)
    try:
        conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, min(prior, 65536))
        return read_sim_availability_facts(conn, entry_id, "entry_pair")
    finally:
        conn.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, prior)


def _read_feature_entry_fact_db(conn, entry_id, proof=None):
    import hashlib
    from trading.candidate_feature_evidence import decode_feature_evidence, build_feature_entry_binding
    from trading.sim_evidence_availability import sim_availability_facts_digest
    proof = _feature_proof_row_db(conn, "entry", entry_id) if proof is None else proof
    if proof is None:
        return None
    capsule = decode_feature_evidence(proof["capsule_json"], kind="capsule")
    binding = decode_feature_evidence(proof["binding_json"], kind="binding")
    first = read_candidate_feature_evidence(conn, entry_id)
    if first is None or capsule["prefill"]["receipt"] != first["receipt"]:
        raise ValueError("feature entry does not reference the original FirstACK")
    pair = _read_feature_entry_pair_db(conn, entry_id)
    expected = build_feature_entry_binding(capsule, entry_pair_facts_sha256=sim_availability_facts_digest(pair))
    fill = next(row["payload"] for row in pair["stages"] if row["stage"] == "fill")
    arrival = next(row["payload"] for row in pair["stages"] if row["stage"] == "arrival")
    context = binding["context"]
    expected_side = "buy" if context["direction"] == "LONG" else "sell"
    if (binding != expected or binding["entry_id"] != entry_id
            or capsule["fill_time_ms"] != fill.get("fill_time_ms")
            or context["venue_symbol"] != pair["arrival_book"]["symbol"]
            or arrival.get("side") != expected_side
            or any(row["side"] != expected_side for row in pair["scheduled_markouts"])
            or pair.get("capture_scope") != {key: context[key] for key in ("bot_name", "mode", "venue", "market_type")}
            or hashlib.sha256(_feature_encode_db(binding).encode("utf-8")).hexdigest() != proof["facts_sha256"]):
        raise ValueError("feature entry binding conflicts with original SIM facts")
    return {"binding": binding, "capsule": capsule}


def read_sim_feature_entry_binding(conn, entry_id, *, cutoff_ms=None):
    from trading.candidate_feature_evidence import CLOCK_BOUND_KIND
    if not conn.in_transaction:
        raise ValueError("feature entry reader requires caller-owned snapshot")
    proof = _feature_proof_row_db(conn, "entry", entry_id)
    if proof is not None and proof["state"] == "CONFLICT":
        raise ValueError("feature entry original facts conflict")
    if proof is None or proof["state"] == "PENDING" or proof["clock_bound_kind"] is None:
        return None
    result = _read_feature_entry_fact_db(conn, entry_id, proof)
    if (type(proof["schema_version"]) is not int or proof["schema_version"] != 1
            or proof["state"] != "ACKED" or proof["clock_bound_kind"] != CLOCK_BOUND_KIND
            or proof["witness_kind"] not in {"commit_ack", "recovery_read"}
            or type(proof["available_by_ms"]) not in (int, float)
            or not math.isfinite(proof["available_by_ms"])
            or proof["available_by_ms"] < _feature_minimum_db("entry", result)):
        raise ValueError("feature entry availability is invalid")
    if cutoff_ms is not None and proof["available_by_ms"] > _required_finite_float_db(cutoff_ms, "feature cutoff", minimum=0.0):
        return None
    return {**result, "proof": proof}


def _feature_minimum_db(family, facts):
    if family == "candidate":
        return datetime.strptime(facts["candidate_time"], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000
    capsule = facts["capsule"]
    return max(capsule["fill_time_ms"], capsule["prefill"]["receipt"]["available_by_ms"], capsule["prefill"]["decision_upper_ms"])


def _ensure_candidate_feature_availability_schema(conn):
    for family, table in _FEATURE_AVAILABILITY_TABLES.items():
        payload = ("fact_json TEXT NOT NULL,receipt_json TEXT,bot_name TEXT NOT NULL,mode TEXT NOT NULL,symbol TEXT NOT NULL,"
                   if family == "candidate" else "binding_json TEXT NOT NULL,capsule_json TEXT NOT NULL,")
        conn.execute(f"""CREATE TABLE IF NOT EXISTS {table} (
            entry_id TEXT PRIMARY KEY REFERENCES expectancy_candidates(entry_id) ON DELETE CASCADE,
            schema_version INTEGER NOT NULL CHECK(schema_version=1),{payload}
            facts_sha256 TEXT NOT NULL CHECK(length(facts_sha256)=64),
            state TEXT NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','ACKED','CONFLICT')),
            available_by_ms REAL,witness_kind TEXT CHECK(witness_kind IN ('commit_ack','recovery_read')),
            clock_bound_kind TEXT,
            CHECK((available_by_ms IS NULL AND witness_kind IS NULL AND clock_bound_kind IS NULL)
                OR (available_by_ms>0 AND witness_kind IS NOT NULL AND clock_bound_kind IS NOT NULL)))""")
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{table}_pending ON {table}(state,entry_id)")


def _discard_feature_connection_db(conn, exc):
    _log_db_background_failure_preserving("rollback optional feature evidence", exc, primary=exc)
    try:
        conn.close()
    except Exception as close_error:
        _log_db_background_failure_preserving("close failed feature evidence handle", close_error, primary=exc)
    finally:
        if getattr(_conn_local, "conn", None) is conn:
            del _conn_local.conn


def _stage_feature_savepoint_db(conn, operation):
    if not conn.in_transaction:
        raise sqlite3.OperationalError("feature staging requires original transaction")
    saved = False
    try:
        conn.execute("SAVEPOINT optional_feature_evidence")
        saved = True
        pending = operation()
        conn.execute("RELEASE optional_feature_evidence")
        return pending
    except Exception:
        if not conn.in_transaction:
            raise sqlite3.OperationalError("original transaction lost during optional feature staging")
        if saved:
            try:
                conn.execute("ROLLBACK TO optional_feature_evidence")
                conn.execute("RELEASE optional_feature_evidence")
            except Exception as exc:
                _discard_feature_connection_db(conn, exc)
                raise sqlite3.OperationalError("optional feature savepoint rollback failed") from exc
        return None


def _stage_candidate_feature_availability(conn, fact):
    from trading.candidate_feature_evidence import feature_fact_sha256
    def stage():
        context = fact["context"]
        digest = feature_fact_sha256(fact)
        conn.execute("""INSERT INTO candidate_feature_availability
            (entry_id,schema_version,fact_json,facts_sha256,bot_name,mode,symbol) VALUES (?,1,?,?,?,?,?)""",
            (fact["entry_id"], _feature_encode_db(fact), digest, context["bot_name"], context["mode"], context["symbol"]))
        if _read_candidate_feature_fact_db(conn, fact["entry_id"]) != fact:
            raise ValueError("new feature original facts conflict")
        try:
            witness = _sim_availability_clock_witness()
        except Exception:
            witness = None
        return digest, witness
    return _stage_feature_savepoint_db(conn, stage)


def _stage_sim_feature_entry_binding(conn, entry_id, capsule, pair_digest):
    import hashlib
    from trading.candidate_feature_evidence import normalize_feature_capsule, build_feature_entry_binding
    def stage():
        normalized = normalize_feature_capsule(capsule, expected_entry_id=entry_id)
        binding = build_feature_entry_binding(normalized, entry_pair_facts_sha256=pair_digest)
        raw = _feature_encode_db(binding)
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
        conn.execute("""INSERT INTO sim_feature_entry_bindings
            (entry_id,schema_version,binding_json,capsule_json,facts_sha256) VALUES (?,1,?,?,?)""",
            (entry_id, raw, _feature_encode_db(normalized), digest))
        _read_feature_entry_fact_db(conn, entry_id)
        try:
            witness = _sim_availability_clock_witness()
        except Exception:
            witness = None
        return digest, witness
    return _stage_feature_savepoint_db(conn, stage)


def _ack_feature_availability_db(conn, family, entry_id, digest, *, witness=None, recovery=False):
    from trading.candidate_feature_evidence import CLOCK_BOUND_KIND, build_feature_receipt
    if conn.in_transaction:
        return False
    timeout, began = None, False
    table = _FEATURE_AVAILABILITY_TABLES[family]
    try:
        timeout = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
        conn.execute("PRAGMA busy_timeout=100")
        wall, mono = _sim_availability_clock_witness()
        if witness is not None:
            previous, observed = witness
            if (not all(type(value) in (int, float) and math.isfinite(value) for value in witness)
                    or previous <= 0 or mono < observed):
                return False
            wall = max(wall, previous + (mono - observed) * 1000)
        conn.execute("BEGIN IMMEDIATE")
        began = True
        proof = _feature_proof_row_db(conn, family, entry_id)
        if proof is None or proof["facts_sha256"] != digest or proof["state"] == "CONFLICT":
            return False
        try:
            facts = (_read_candidate_feature_fact_db(conn, entry_id, proof) if family == "candidate"
                     else _read_feature_entry_fact_db(conn, entry_id, proof))
        except (KeyError, TypeError, ValueError, OverflowError, StopIteration):
            conn.execute(f"UPDATE {table} SET state='CONFLICT' WHERE entry_id=?", (entry_id,))
            conn.commit()
            began = False
            return False
        if proof["state"] == "ACKED":
            return proof["available_by_ms"] is not None and proof["clock_bound_kind"] == CLOCK_BOUND_KIND
        minimum = _feature_minimum_db(family, facts)
        if witness is None and wall < minimum:
            return False
        available = max(wall, minimum)
        extra, values = "", []
        if family == "candidate":
            extra = ",receipt_json=?"
            values.append(_feature_encode_db(build_feature_receipt(facts, available_by_ms=available)))
        changed = conn.execute(f"""UPDATE {table} SET state='ACKED',available_by_ms=?,witness_kind=?,clock_bound_kind=?{extra}
            WHERE entry_id=? AND facts_sha256=? AND state='PENDING' AND available_by_ms IS NULL""",
            (available, "recovery_read" if recovery else "commit_ack", CLOCK_BOUND_KIND, *values, entry_id, digest))
        conn.commit()
        began = False
        return changed.rowcount == 1
    except Exception:
        return False
    finally:
        if began:
            try:
                conn.rollback()
            except Exception as exc:
                _discard_feature_connection_db(conn, exc)
        if timeout is not None:
            try:
                conn.execute(f"PRAGMA busy_timeout={timeout}")
            except Exception:
                pass


def _finish_candidate_feature_availability(conn, entry_id, pending=None, *, family="candidate"):
    try:
        if pending is None:
            row = _feature_proof_row_db(conn, family, entry_id)
            if row is None or row["state"] != "PENDING":
                return
            digest, witness, recovery = row["facts_sha256"], None, True
        else:
            digest, witness = pending
            recovery = False
        _ack_feature_availability_db(conn, family, entry_id, digest, witness=witness, recovery=recovery)
    except Exception:
        pass


def _recover_feature_availability_db(*, family, limit=5, producer_bots=None):
    count = min(5, _positive_integer_db(limit, "feature availability recovery limit"))
    bots = _markout_producer_bots_db(producer_bots)
    if bots and "FUTURES" not in bots:
        return 0
    conn = get_connection()
    if conn.in_transaction:
        return 0
    table = _FEATURE_AVAILABILITY_TABLES[family]
    rows = conn.execute(f"SELECT entry_id,facts_sha256 FROM {table} WHERE state='PENDING' ORDER BY entry_id LIMIT ?", (count,)).fetchall()
    return sum(bool(_ack_feature_availability_db(conn, family, entry_id, digest, recovery=True)) for entry_id, digest in rows)


def recover_candidate_feature_availability(*, limit=5, producer_bots=None):
    return _recover_feature_availability_db(family="candidate", limit=limit, producer_bots=producer_bots)


def recover_sim_feature_entry_bindings(*, limit=5, producer_bots=None):
    return _recover_feature_availability_db(family="entry", limit=limit, producer_bots=producer_bots)


def _ensure_sim_trade_fragment_availability_schema(conn) -> None:
    """A separate forward-only family; no legacy journal backfill."""
    conn.execute("""CREATE TABLE IF NOT EXISTS sim_trade_fragment_availability (
        trade_id INTEGER PRIMARY KEY REFERENCES trades(id) ON DELETE CASCADE,
        schema_version INTEGER NOT NULL CHECK(schema_version=1),
        entry_id TEXT NOT NULL,bot_name TEXT NOT NULL,is_sim INTEGER NOT NULL CHECK(is_sim=1),
        facts_sha256 TEXT NOT NULL CHECK(length(facts_sha256)=64),
        state TEXT NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','ACKED','CONFLICT')),
        available_by_ms REAL,witness_kind TEXT CHECK(witness_kind IN ('commit_ack','recovery_read')),
        clock_bound_kind TEXT,
        CHECK((available_by_ms IS NULL AND witness_kind IS NULL AND clock_bound_kind IS NULL)
           OR (available_by_ms>0 AND witness_kind IS NOT NULL AND clock_bound_kind IS NOT NULL))
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sim_trade_fragment_pending "
                 "ON sim_trade_fragment_availability(state,bot_name,trade_id)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sim_trade_fragment_entry "
                 "ON sim_trade_fragment_availability(entry_id,available_by_ms,trade_id)")


def _discard_sim_trade_fragment_connection(conn, primary) -> None:
    _log_db_background_failure_preserving("rollback SIM fragment witness", primary, primary=primary)
    try:
        conn.close()
    except Exception as close_error:
        _log_db_background_failure_preserving("close failed SIM fragment handle", close_error, primary=primary)
    finally:
        if getattr(_conn_local, "conn", None) is conn:
            del _conn_local.conn


def _stage_sim_trade_fragment_availability(conn, trade_id):
    """Optional staging shares the original trade/daily-PnL transaction."""
    from trading.sim_trade_fragment_availability import (
        read_trade_fragment_facts, trade_fragment_facts_digest,
    )
    if not conn.in_transaction:
        raise sqlite3.OperationalError("trade fragment staging requires the original transaction")
    saved = False
    try:
        conn.execute("SAVEPOINT sim_trade_fragment_stage")
        saved = True
        facts = read_trade_fragment_facts(conn, trade_id)
        digest = trade_fragment_facts_digest(facts)
        row = facts["trade"]
        conn.execute("""INSERT INTO sim_trade_fragment_availability
            (trade_id,schema_version,entry_id,bot_name,is_sim,facts_sha256)
            VALUES (?,1,?,?,?,?)""",
            (trade_id, row["entry_id"], row["bot_name"], row["is_sim"], digest))
        try:
            witness = _sim_availability_clock_witness()
        except Exception:
            witness = None
        conn.execute("RELEASE sim_trade_fragment_stage")
        return digest, witness
    except Exception:
        if not conn.in_transaction:
            raise sqlite3.OperationalError("original trade transaction was lost during optional staging")
        if saved:
            # Failure here must reach the normal accounting error path. An
            # uncertain/lost original transaction must never report success.
            try:
                conn.execute("ROLLBACK TO sim_trade_fragment_stage")
                conn.execute("RELEASE sim_trade_fragment_stage")
            except Exception as rollback_error:
                _discard_sim_trade_fragment_connection(conn, rollback_error)
                raise
        return None


def _ack_sim_trade_fragment_availability(conn, trade_id, expected_digest,
                                        *, witness=None, recovery=False) -> bool:
    """Optional separate CAS attests only already committed original rows."""
    from trading.sim_evidence_availability import CLOCK_BOUND_KIND
    from trading.sim_trade_fragment_availability import (
        read_trade_fragment_facts, trade_fragment_facts_digest, trade_fragment_minimum_time_ms,
    )
    if conn.in_transaction:
        return False
    prior_timeout, began = None, False
    try:
        prior_timeout = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
        conn.execute("PRAGMA busy_timeout=100")
        wall, mono = _sim_availability_clock_witness()
        if witness is not None:
            previous_wall, previous_mono = witness
            if (not all(type(value) in (int, float) and math.isfinite(value)
                        for value in (previous_wall, previous_mono))
                    or previous_wall <= 0 or mono < previous_mono):
                return False
            wall = max(wall, previous_wall + (mono - previous_mono) * 1000)
        conn.execute("BEGIN IMMEDIATE")
        began = True
        proof = conn.execute("""SELECT facts_sha256,state,available_by_ms,entry_id,bot_name,is_sim,
            clock_bound_kind FROM sim_trade_fragment_availability WHERE trade_id=?""", (trade_id,)).fetchone()
        if proof is None or proof[0] != expected_digest or proof[1] == "CONFLICT":
            return False
        try:
            facts = read_trade_fragment_facts(conn, trade_id)
            row = facts["trade"]
            matching = (trade_fragment_facts_digest(facts) == expected_digest
                        and tuple(proof)[3:6] == tuple(row[key] for key in ("entry_id", "bot_name", "is_sim")))
        except (KeyError, TypeError, ValueError, OverflowError):
            matching = False
        if not matching:
            conn.execute("UPDATE sim_trade_fragment_availability SET state='CONFLICT' WHERE trade_id=?", (trade_id,))
            conn.commit()
            began = False
            return False
        if proof[1] == "ACKED":
            return proof[2] is not None and proof[6] == CLOCK_BOUND_KIND
        minimum = trade_fragment_minimum_time_ms(facts)
        if witness is None and wall < minimum:
            return False
        updated = conn.execute("""UPDATE sim_trade_fragment_availability
            SET state='ACKED',available_by_ms=?,witness_kind=?,clock_bound_kind=?
            WHERE trade_id=? AND facts_sha256=? AND state='PENDING' AND available_by_ms IS NULL""",
            (max(wall, minimum), "recovery_read" if recovery else "commit_ack", CLOCK_BOUND_KIND,
             trade_id, expected_digest))
        conn.commit()
        began = False
        return updated.rowcount == 1
    except Exception:
        return False
    finally:
        if began:
            try:
                conn.rollback()
            except Exception as rollback_error:
                # An optional failed transaction may not retain a write lock
                # or poison the thread's next genuine accounting operation.
                _discard_sim_trade_fragment_connection(conn, rollback_error)
        if prior_timeout is not None:
            try:
                conn.execute(f"PRAGMA busy_timeout={prior_timeout}")
            except Exception:
                pass


def _finish_sim_trade_fragment_availability(conn, trade_id, pending=None, *, recovery=False) -> None:
    try:
        if pending is None:
            # Dedup is a later read, never permission to invent original
            # staging for a legacy row whose original commit was unwitnessed.
            row = conn.execute("SELECT facts_sha256 FROM sim_trade_fragment_availability "
                               "WHERE trade_id=? AND state='PENDING'", (trade_id,)).fetchone()
            if row is None:
                return
            digest, witness = row[0], None
            recovery = True
        else:
            digest, witness = pending
        _ack_sim_trade_fragment_availability(conn, trade_id, digest, witness=witness, recovery=recovery)
    except Exception:
        # The original trade has already committed. This is not an accounting
        # failure and must never replace its successful public return value.
        pass


def recover_sim_trade_fragment_availability(*, limit=25, producer_bots=None) -> int:
    count = min(25, _positive_integer_db(limit, "trade fragment recovery limit"))
    bots = _markout_producer_bots_db(producer_bots)
    if bots and "FUTURES" not in bots:
        return 0
    conn = get_connection()
    if conn.in_transaction:
        return 0
    rows = conn.execute("""SELECT trade_id,facts_sha256 FROM sim_trade_fragment_availability
        WHERE state='PENDING' AND bot_name='FUTURES (SIM)' AND is_sim=1 ORDER BY trade_id LIMIT ?""",
        (count,)).fetchall()
    return sum(bool(_ack_sim_trade_fragment_availability(conn, identity, digest, recovery=True))
               for identity, digest in rows)


def _ensure_sim_execution_availability_schema(conn) -> None:
    """Add only nullable post-commit witnesses; old facts remain unattested."""
    conn.execute("""CREATE TABLE IF NOT EXISTS sim_execution_availability (
        entry_id TEXT NOT NULL,
        fact_key TEXT NOT NULL,
        schema_version INTEGER NOT NULL CHECK(schema_version=1),
        facts_sha256 TEXT NOT NULL CHECK(length(facts_sha256)=64),
        state TEXT NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','ACKED','CONFLICT')),
        available_by_ms REAL,
        witness_kind TEXT CHECK(witness_kind IN ('commit_ack','recovery_read')),
        PRIMARY KEY(entry_id,fact_key),
        FOREIGN KEY(entry_id) REFERENCES expectancy_candidates(entry_id) ON DELETE CASCADE,
        CHECK((available_by_ms IS NULL AND witness_kind IS NULL)
           OR (available_by_ms>0 AND witness_kind IS NOT NULL))
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sim_availability_pending "
                 "ON sim_execution_availability(state,entry_id,fact_key)")
    columns = {row[1] for row in conn.execute("PRAGMA table_info(sim_execution_availability)")}
    for field in ("bot_name", "mode", "venue", "market_type", "clock_bound_kind"):
        if field not in columns:
            try:
                conn.execute(f"ALTER TABLE sim_execution_availability ADD COLUMN {field} TEXT")
            except sqlite3.OperationalError:
                if field not in {row[1] for row in conn.execute("PRAGMA table_info(sim_execution_availability)")}:
                    raise
    conn.execute("CREATE INDEX IF NOT EXISTS idx_sim_availability_scope "
                 "ON sim_execution_availability(bot_name,mode,venue,market_type,available_by_ms)")


def _sim_availability_clock_witness():
    from core.clock import availability_upper_bound_ms

    bound = availability_upper_bound_ms()
    if bound is None:
        raise ValueError("SIM availability requires a measured exchange RTT upper bound")
    wall, monotonic = float(bound), float(_time.monotonic())
    if not math.isfinite(wall) or wall <= 0 or not math.isfinite(monotonic):
        raise ValueError("invalid SIM availability clock witness")
    return wall, monotonic


def _stage_sim_execution_availability(conn, entry_id, fact_key):
    """Stage the immutable digest inside the ORIGINAL facts transaction."""
    from trading.sim_evidence_availability import (
        read_sim_availability_facts, sim_availability_facts_digest,
    )

    try:
        if not conn.in_transaction:
            return None
        facts = read_sim_availability_facts(conn, entry_id, fact_key)
        digest = sim_availability_facts_digest(facts)
        scope = facts.get("capture_scope") or {}
        scope_values = tuple(scope.get(key) for key in ("bot_name", "mode", "venue", "market_type"))
        conn.execute("""INSERT OR IGNORE INTO sim_execution_availability
            (entry_id,fact_key,schema_version,facts_sha256,bot_name,mode,venue,market_type)
            VALUES (?,?,1,?,?,?,?,?)""", (entry_id, fact_key, digest, *scope_values))
        row = conn.execute("SELECT facts_sha256,bot_name,mode,venue,market_type FROM sim_execution_availability "
                           "WHERE entry_id=? AND fact_key=?", (entry_id, fact_key)).fetchone()
        if row is None or tuple(row) != (digest, *scope_values):
            return None
        try:
            witness = _sim_availability_clock_witness()
        except Exception:
            witness = None
        return digest, witness
    except Exception:
        # Telemetry without a complete digest remains diagnostic. It must not
        # undo the independently valid original execution-evidence transaction.
        return None


def _ack_sim_execution_availability(conn, entry_id, fact_key, expected_digest,
                                    *, witness=None, recovery=False) -> bool:
    """Attest original facts AFTER their commit, in a separate bounded CAS.

    The second transaction's own availability is not being backdated. This
    later witness certifies only the availability of the original facts.
    """
    from trading.sim_evidence_availability import (
        read_sim_availability_facts, sim_availability_facts_digest,
        sim_availability_minimum_time_ms, CLOCK_BOUND_KIND,
    )

    if conn.in_transaction:
        return False
    prior_timeout = None
    began = False
    try:
        prior_timeout = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
        conn.execute("PRAGMA busy_timeout=100")
        now_wall, now_mono = _sim_availability_clock_witness()
        if witness is not None:
            wall, mono = witness
            if now_mono < mono:
                return False
            now_wall = max(now_wall, wall + (now_mono - mono) * 1000)
        conn.execute("BEGIN IMMEDIATE")
        began = True
        facts = read_sim_availability_facts(conn, entry_id, fact_key)
        if sim_availability_facts_digest(facts) != expected_digest:
            conn.execute("UPDATE sim_execution_availability SET state='CONFLICT' "
                         "WHERE entry_id=? AND fact_key=?", (entry_id, fact_key))
            conn.commit()
            began = False
            return False
        minimum = sim_availability_minimum_time_ms(facts)
        if witness is None and now_wall < minimum:
            return False
        available = max(now_wall, minimum)
        row = conn.execute("SELECT facts_sha256,state,available_by_ms,bot_name,mode,venue,market_type,clock_bound_kind FROM sim_execution_availability "
                           "WHERE entry_id=? AND fact_key=?", (entry_id, fact_key)).fetchone()
        if row is None or row[0] != expected_digest or row[1] == "CONFLICT":
            return False
        scope = facts.get("capture_scope") or {}
        if tuple(row)[3:7] != tuple(scope.get(key) for key in ("bot_name", "mode", "venue", "market_type")):
            raise ValueError("SIM availability frozen scope conflicts")
        if row[1] == "ACKED":
            return row[2] is not None and row[7] == CLOCK_BOUND_KIND
        updated = conn.execute("""UPDATE sim_execution_availability
            SET state='ACKED',available_by_ms=?,witness_kind=?,clock_bound_kind=?
            WHERE entry_id=? AND fact_key=? AND facts_sha256=?
              AND state='PENDING' AND available_by_ms IS NULL""",
            (available, "recovery_read" if recovery else "commit_ack", CLOCK_BOUND_KIND,
             entry_id, fact_key, expected_digest))
        conn.commit()
        began = False
        return updated.rowcount == 1
    except (KeyError, TypeError, ValueError, OverflowError):
        if began:
            try:
                conn.execute("UPDATE sim_execution_availability SET state='CONFLICT' "
                             "WHERE entry_id=? AND fact_key=? AND state='PENDING'", (entry_id, fact_key))
                conn.commit()
                began = False
            except Exception:
                pass
        return False
    except Exception:
        return False
    finally:
        if began:
            try:
                conn.rollback()
            except Exception as rollback_error:
                _log_db_background_failure_preserving(
                    "rollback SIM availability witness", rollback_error,
                    primary=rollback_error,
                )
                # Only this optional transaction is affected. Do not let its
                # failed rollback poison the next call on a cached handle.
                try:
                    conn.close()
                except Exception as close_error:
                    _log_db_background_failure_preserving(
                        "close failed SIM availability handle", close_error,
                        primary=rollback_error,
                    )
                finally:
                    if getattr(_conn_local, "conn", None) is conn:
                        del _conn_local.conn
        if prior_timeout is not None:
            try:
                conn.execute(f"PRAGMA busy_timeout={prior_timeout}")
            except Exception:
                pass


def _finish_sim_execution_availability(conn, entry_id, fact_key, pending) -> None:
    if pending is None:
        return
    try:
        digest, witness = pending
        _ack_sim_execution_availability(conn, entry_id, fact_key, digest, witness=witness)
    except Exception:
        # Original facts already committed; a missing witness is not a failed fill.
        pass


def recover_sim_execution_availability(*, limit=25, producer_bots=None) -> int:
    """Bounded conservative recovery in the existing execution worker."""
    count = min(25, _positive_integer_db(limit, "SIM availability recovery limit"))
    bots = _markout_producer_bots_db(producer_bots)
    conn = get_connection()
    if conn.in_transaction:
        return 0
    clause, values = "", []
    if bots:
        clause = " AND candidate.bot_name IN (" + ",".join("?" for _ in bots) + ")"
        values.extend(bots)
    rows = conn.execute("""SELECT proof.entry_id,proof.fact_key,proof.facts_sha256
        FROM sim_execution_availability proof JOIN expectancy_candidates candidate
          ON candidate.entry_id=proof.entry_id
        WHERE proof.state='PENDING' AND candidate.mode='SIM'""" + clause
        + " ORDER BY proof.entry_id,proof.fact_key LIMIT ?", (*values, count)).fetchall()
    completed = 0
    for entry_id, fact_key, digest in rows:
        completed += bool(_ack_sim_execution_availability(
            conn, entry_id, fact_key, digest, recovery=True))
    # Two new optional families have a fixed extra budget of at most 5 each,
    # also capped by the requested batch. The old V1 return count is unchanged.
    for recover in (recover_candidate_feature_availability, recover_sim_feature_entry_bindings):
        try:
            recover(limit=min(5, count), producer_bots=producer_bots)
        except Exception:
            pass
    return completed


_SIM_TCA_BOTS = frozenset({"FUTURES", "CROSS", "FUTREND", "SPOT", "TREND"})


def has_simulated_expectancy_candidate(entry_id: str, bot_name: str) -> bool:
    """Read-only causal preflight for production SIM execution telemetry."""
    try:
        validated_entry_id = _causal_entry_id_db(entry_id, required=True)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        if normalized_bot not in _SIM_TCA_BOTS:
            return False
    except (TypeError, ValueError, OverflowError):
        return False
    if not _INIT_DB_DONE:
        init_db()
    return get_connection().execute(
        """SELECT 1 FROM expectancy_candidates
            WHERE entry_id=? AND bot_name=? AND mode='SIM'""",
        (validated_entry_id, normalized_bot),
    ).fetchone() is not None


def persist_simulated_entry_tca_bundle(
    entry_id: str,
    *,
    bot_name: str,
    symbol: str,
    side: str,
    reference_price: float,
    measured_at: str,
    arrival_payload: dict,
    fill_payload: dict,
    horizons: tuple[int, ...] = (1, 10, 60, 300, 900),
    feature_capsule: dict | None = None,
) -> None:
    """Atomically persist one idempotent SIM execution-evidence bundle."""
    validated_entry_id = _causal_entry_id_db(entry_id, required=True)
    normalized_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if normalized_bot not in _SIM_TCA_BOTS:
        raise ValueError("simulated TCA bot is unsupported")
    normalized_symbol = _required_text_db(symbol, "symbol", max_length=64)
    normalized_side = str(side).strip().lower()
    reference = _optional_finite_db(reference_price)
    normalized_time, fill_time = _trade_timestamp_db(measured_at, "measured_at")
    if normalized_side not in {"buy", "sell"}:
        raise ValueError("SIM markout side must be buy or sell")
    if reference is None or reference <= 0.0:
        raise ValueError("SIM markout reference price must be positive and finite")
    if not isinstance(arrival_payload, dict) or not isinstance(fill_payload, dict):
        raise ValueError("SIM TCA payloads must be dictionaries")
    _validate_sim_tca_payload_scope_db(arrival_payload, normalized_bot)
    _validate_sim_tca_payload_scope_db(fill_payload, normalized_bot)
    try:
        encoded_tca = {
            "arrival": json.dumps(
                arrival_payload, sort_keys=True, allow_nan=False
            ),
            "fill": json.dumps(fill_payload, sort_keys=True, allow_nan=False),
        }
        encoded_snapshot = json.dumps(
            arrival_payload,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        encoded_recovery = json.dumps(
            {
                "bot_name": normalized_bot,
                "capture_anchor_utc": normalized_time,
                "capture_contract_schema": SIM_CAPTURE_CONTRACT_SCHEMA,
                "mode": "SIM",
                "reason": "arrival_book_available",
                "research_simulated": True,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        raw_horizons = tuple(horizons)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("SIM TCA bundle must contain finite evidence") from exc
    if not raw_horizons:
        raise ValueError("at least one SIM markout horizon is required")
    markout_rows = []
    seen: set[int] = set()
    for raw_horizon in raw_horizons:
        horizon = _positive_integer_db(raw_horizon, "SIM markout horizon")
        if horizon != raw_horizon or horizon in seen:
            raise ValueError("SIM markout horizons must be unique integers")
        seen.add(horizon)
        try:
            due_at = (fill_time + timedelta(seconds=horizon)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
        except OverflowError as exc:
            raise ValueError("SIM markout horizon is out of range") from exc
        markout_rows.append((horizon, due_at))

    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    inserted_markout = False
    feature_binding_pending = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        feature_bundle_is_new = (feature_capsule is not None and conn.execute("""SELECT 1 FROM sim_execution_tca
            WHERE entry_id=? AND stage IN ('arrival','fill') LIMIT 1""", (validated_entry_id,)).fetchone() is None
            and conn.execute("SELECT 1 FROM candidate_microstructure WHERE entry_id=? AND stage='arrival_book' LIMIT 1",
                             (validated_entry_id,)).fetchone() is None
            and conn.execute("SELECT 1 FROM sim_execution_markouts WHERE entry_id=? LIMIT 1",
                             (validated_entry_id,)).fetchone() is None)
        candidate = conn.execute(
            """SELECT symbol FROM expectancy_candidates
                WHERE entry_id=? AND bot_name=? AND mode='SIM'""",
            (validated_entry_id, normalized_bot),
        ).fetchone()
        if candidate is None:
            raise ValueError("SIM TCA requires a matching persisted candidate")
        if not _candidate_symbol_matches_db(
            candidate["symbol"], normalized_symbol
        ):
            raise ValueError("SIM TCA candidate symbol conflicts with venue symbol")

        for stage, encoded in encoded_tca.items():
            _persist_simulated_execution_tca_stage(
                conn,
                validated_entry_id,
                normalized_time,
                stage,
                encoded,
                require_measured_at_match=True,
            )

        snapshot_existing = conn.execute(
            """SELECT bot_name, mode, symbol, measured_at,
                      source, sequence_status,
                      payload_json
                 FROM candidate_microstructure
                WHERE entry_id=? AND stage='arrival_book'""",
            (validated_entry_id,),
        ).fetchone()
        snapshot_values = (
            normalized_bot,
            "SIM",
            normalized_symbol,
            normalized_time,
            "sim_tca_rest_orderbook",
            "unverified_unified_orderbook",
            encoded_snapshot,
        )
        if snapshot_existing is None:
            snapshot_inserted = conn.execute(
                """INSERT INTO candidate_microstructure
                   (entry_id, stage, bot_name, mode, symbol, measured_at,
                    source, sequence_status, payload_json)
                   VALUES (?, 'arrival_book', ?, 'SIM', ?, ?,
                           'sim_tca_rest_orderbook',
                           'unverified_unified_orderbook', ?)""",
                (
                    validated_entry_id,
                    normalized_bot,
                    normalized_symbol,
                    normalized_time,
                    encoded_snapshot,
                ),
            )
            if snapshot_inserted.rowcount != 1:
                raise ValueError(
                    "SIM entry bundle persistence lost generation"
                )
        elif tuple(snapshot_existing) != snapshot_values:
            raise ValueError("conflicting SIM microstructure evidence already exists")

        prior_capture_failure = conn.execute(
            """SELECT 1 FROM candidate_microstructure
                WHERE entry_id=? AND stage='arrival_book_unavailable'""",
            (validated_entry_id,),
        ).fetchone()
        if prior_capture_failure is not None:
            recovery_existing = conn.execute(
                """SELECT bot_name, mode, symbol, measured_at,
                          source, sequence_status,
                          payload_json
                     FROM candidate_microstructure
                    WHERE entry_id=? AND stage='arrival_book_recovered'""",
                (validated_entry_id,),
            ).fetchone()
            recovery_values = (
                normalized_bot,
                "SIM",
                normalized_symbol,
                normalized_time,
                "sim_tca_capture",
                "capture_recovered",
                encoded_recovery,
            )
            if recovery_existing is None:
                recovery_inserted = conn.execute(
                    """INSERT INTO candidate_microstructure
                       (entry_id, stage, bot_name, mode, symbol, measured_at,
                        source, sequence_status, payload_json)
                       VALUES (?, 'arrival_book_recovered', ?, 'SIM', ?, ?,
                               'sim_tca_capture', 'capture_recovered', ?)""",
                    (
                        validated_entry_id,
                        normalized_bot,
                        normalized_symbol,
                        normalized_time,
                        encoded_recovery,
                    ),
                )
                if recovery_inserted.rowcount != 1:
                    raise ValueError(
                        "SIM entry bundle persistence lost generation"
                    )
            elif tuple(recovery_existing) != recovery_values:
                raise ValueError("conflicting SIM capture recovery already exists")

        for horizon, due_at in markout_rows:
            existing = conn.execute(
                """SELECT symbol, side, reference_price, due_at
                     FROM sim_execution_markouts
                    WHERE entry_id=? AND horizon_seconds=?""",
                (validated_entry_id, horizon),
            ).fetchone()
            expected = (normalized_symbol, normalized_side, reference, due_at)
            if existing is None:
                markout_inserted = conn.execute(
                    """INSERT INTO sim_execution_markouts
                       (entry_id, horizon_seconds, symbol, side,
                        reference_price, due_at, status)
                       VALUES (?, ?, ?, ?, ?, ?, 'PENDING')""",
                    (
                        validated_entry_id,
                        horizon,
                        normalized_symbol,
                        normalized_side,
                        reference,
                        due_at,
                    ),
                )
                if markout_inserted.rowcount != 1:
                    raise ValueError(
                        "SIM entry bundle persistence lost generation"
                    )
                inserted_markout = True
            elif tuple(existing) != expected:
                raise ValueError("conflicting SIM markout evidence already exists")
        availability_pending = _stage_sim_execution_availability(
            conn, validated_entry_id, "entry_pair"
        )
        if feature_bundle_is_new and feature_capsule is not None and availability_pending is not None:
            feature_binding_pending = _stage_sim_feature_entry_binding(
                conn, validated_entry_id, feature_capsule, availability_pending[0])
        if not conn.in_transaction:
            raise ValueError("SIM evidence transaction lost before commit")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "SIM entry TCA bundle persistence",
        )
        raise
    _finish_sim_execution_availability(
        conn, validated_entry_id, "entry_pair", availability_pending
    )
    if normalized_bot == "FUTURES":
        _finish_candidate_feature_availability(conn, validated_entry_id, feature_binding_pending, family="entry")
    if inserted_markout:
        _notify_markout_queue_changed()


def schedule_simulated_execution_markouts(
    entry_id: str,
    *,
    symbol: str,
    side: str,
    reference_price: float,
    horizons: tuple[int, ...] = (1, 10, 60, 300, 900),
    measured_at: str | None = None,
) -> None:
    """Schedule restart-safe research markouts from one causal fill anchor."""
    validated_entry_id = _causal_entry_id_db(entry_id, required=True)
    validated_symbol = _order_id_text_db(symbol)
    price = _optional_finite_db(reference_price)
    normalized_side = str(side).strip().lower()
    if validated_symbol is None:
        raise ValueError("SIM markout symbol is required")
    if price is None or price <= 0.0:
        raise ValueError("SIM markout reference price must be positive and finite")
    if normalized_side not in {"buy", "sell"}:
        raise ValueError("SIM markout side must be buy or sell")
    try:
        raw_horizons = tuple(horizons)
    except TypeError as exc:
        raise ValueError("SIM markout horizons must be iterable") from exc
    if not raw_horizons:
        raise ValueError("at least one SIM markout horizon is required")
    if measured_at is None:
        fill_time = _utcnow()
    else:
        _, fill_time = _trade_timestamp_db(measured_at, "measured_at")
    rows = []
    seen: set[int] = set()
    for raw_horizon in raw_horizons:
        horizon = _positive_integer_db(raw_horizon, "SIM markout horizon")
        if horizon != raw_horizon or horizon in seen:
            raise ValueError("SIM markout horizons must be unique integers")
        seen.add(horizon)
        rows.append(
            (
                validated_entry_id,
                horizon,
                validated_symbol,
                normalized_side,
                price,
                (fill_time + timedelta(seconds=horizon)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
            )
        )
    conn = get_connection()
    inserted = False
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidate = conn.execute(
            """SELECT symbol FROM expectancy_candidates
                WHERE entry_id=? AND mode='SIM'""",
            (validated_entry_id,),
        ).fetchone()
        if candidate is None:
            raise ValueError("SIM markouts require a persisted SIM candidate")
        if not _candidate_symbol_matches_db(
            candidate["symbol"], validated_symbol
        ):
            raise ValueError(
                "SIM markout candidate symbol conflicts with venue symbol"
            )
        for row in rows:
            _, horizon, symbol_value, side_value, price_value, due_at = row
            existing = conn.execute(
                """SELECT symbol,side,reference_price,due_at
                     FROM sim_execution_markouts
                    WHERE entry_id=? AND horizon_seconds=?""",
                (validated_entry_id, horizon),
            ).fetchone()
            expected = (symbol_value, side_value, price_value, due_at)
            if existing is None:
                queue_inserted = conn.execute(
                    """INSERT INTO sim_execution_markouts
                       (entry_id, horizon_seconds, symbol, side,
                        reference_price, due_at, status)
                       VALUES (?, ?, ?, ?, ?, ?, 'PENDING')""",
                    (
                        validated_entry_id,
                        horizon,
                        symbol_value,
                        side_value,
                        price_value,
                        due_at,
                    ),
                )
                if queue_inserted.rowcount != 1:
                    raise ValueError(
                        "SIM markout scheduling lost generation"
                    )
                inserted = True
            elif tuple(existing) != expected:
                raise ValueError("conflicting SIM markout evidence already exists")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "SIM execution markout scheduling",
        )
        raise
    if inserted:
        _notify_markout_queue_changed()


def persist_simulated_entry_tca_unavailable_bundle(
    entry_id: str,
    *,
    bot_name: str,
    symbol: str,
    side: str,
    reference_price: float,
    measured_at: str,
    reason: str,
    error_type: str,
    horizons: tuple[int, ...] = (1, 10, 60, 300, 900),
) -> None:
    """Atomically persist honest missing-book evidence and causal markouts."""
    validated_entry_id = _causal_entry_id_db(entry_id, required=True)
    normalized_bot = _required_text_db(
        bot_name, "bot_name", max_length=32
    ).upper()
    if normalized_bot not in _SIM_TCA_BOTS:
        raise ValueError("simulated TCA bot is unsupported")
    normalized_symbol = _required_text_db(symbol, "symbol", max_length=64)
    normalized_side = str(side).strip().lower()
    reference = _optional_finite_db(reference_price)
    normalized_time, fill_time = _trade_timestamp_db(measured_at, "measured_at")
    normalized_reason = _required_text_db(reason, "reason", max_length=100)
    normalized_error = _required_text_db(
        error_type or "UnknownError", "error_type", max_length=100
    )
    if normalized_side not in {"buy", "sell"}:
        raise ValueError("SIM markout side must be buy or sell")
    if reference is None or reference <= 0.0:
        raise ValueError("SIM markout reference price must be positive and finite")
    try:
        raw_horizons = tuple(horizons)
        encoded_snapshot = json.dumps(
            {
                "bot_name": normalized_bot,
                "capture_anchor_utc": normalized_time,
                "capture_contract_schema": SIM_CAPTURE_CONTRACT_SCHEMA,
                "error_type": normalized_error,
                "markouts_scheduled": True,
                "mode": "SIM",
                "reason": normalized_reason,
                "research_simulated": True,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("SIM unavailable bundle must contain finite evidence") from exc
    if not raw_horizons:
        raise ValueError("at least one SIM markout horizon is required")
    markout_rows = []
    seen: set[int] = set()
    for raw_horizon in raw_horizons:
        horizon = _positive_integer_db(raw_horizon, "SIM markout horizon")
        if horizon != raw_horizon or horizon in seen:
            raise ValueError("SIM markout horizons must be unique integers")
        seen.add(horizon)
        try:
            due_at = (fill_time + timedelta(seconds=horizon)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
        except OverflowError as exc:
            raise ValueError("SIM markout horizon is out of range") from exc
        markout_rows.append((horizon, due_at))

    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    inserted_markout = False
    try:
        conn.execute("BEGIN IMMEDIATE")
        candidate = conn.execute(
            """SELECT symbol FROM expectancy_candidates
                WHERE entry_id=? AND bot_name=? AND mode='SIM'""",
            (validated_entry_id, normalized_bot),
        ).fetchone()
        if candidate is None:
            raise ValueError(
                "SIM unavailable evidence requires a matching persisted candidate"
            )
        if not _candidate_symbol_matches_db(
            candidate["symbol"], normalized_symbol
        ):
            raise ValueError(
                "SIM unavailable evidence symbol conflicts with candidate"
            )

        existing_snapshot = conn.execute(
            """SELECT bot_name, mode, symbol, measured_at,
                      source, sequence_status,
                      payload_json
                 FROM candidate_microstructure
                WHERE entry_id=? AND stage='arrival_book_unavailable'""",
            (validated_entry_id,),
        ).fetchone()
        expected_snapshot = (
            normalized_bot,
            "SIM",
            normalized_symbol,
            normalized_time,
            "sim_tca_capture",
            "capture_failed",
            encoded_snapshot,
        )
        if existing_snapshot is None:
            conn.execute(
                """INSERT INTO candidate_microstructure
                   (entry_id, stage, bot_name, mode, symbol, measured_at,
                    source, sequence_status, payload_json)
                   VALUES (?, 'arrival_book_unavailable', ?, 'SIM', ?, ?,
                           'sim_tca_capture', 'capture_failed', ?)""",
                (
                    validated_entry_id,
                    normalized_bot,
                    normalized_symbol,
                    normalized_time,
                    encoded_snapshot,
                ),
            )
        elif tuple(existing_snapshot) != expected_snapshot:
            raise ValueError("conflicting SIM unavailable evidence already exists")

        for horizon, due_at in markout_rows:
            existing = conn.execute(
                """SELECT symbol, side, reference_price, due_at
                     FROM sim_execution_markouts
                    WHERE entry_id=? AND horizon_seconds=?""",
                (validated_entry_id, horizon),
            ).fetchone()
            expected = (normalized_symbol, normalized_side, reference, due_at)
            if existing is None:
                conn.execute(
                    """INSERT INTO sim_execution_markouts
                       (entry_id, horizon_seconds, symbol, side,
                        reference_price, due_at, status)
                       VALUES (?, ?, ?, ?, ?, ?, 'PENDING')""",
                    (
                        validated_entry_id,
                        horizon,
                        normalized_symbol,
                        normalized_side,
                        reference,
                        due_at,
                    ),
                )
                inserted_markout = True
            elif tuple(existing) != expected:
                raise ValueError("conflicting SIM markout evidence already exists")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "SIM unavailable TCA bundle persistence",
        )
        raise
    if inserted_markout:
        _notify_markout_queue_changed()


def _simulated_execution_capture_anchor_db(
    conn: sqlite3.Connection,
    entry_id: str,
) -> datetime | None:
    """Return one unambiguous causal anchor for a persisted SIM capture."""
    tca_rows = conn.execute(
        """SELECT stage, measured_at FROM sim_execution_tca
            WHERE entry_id=? AND stage IN ('arrival','fill')
            ORDER BY id""",
        (entry_id,),
    ).fetchall()
    unavailable_rows = conn.execute(
        """SELECT measured_at FROM candidate_microstructure
            WHERE entry_id=? AND stage='arrival_book_unavailable'""",
        (entry_id,),
    ).fetchall()
    if tca_rows:
        if (
            len(tca_rows) != 2
            or {str(row["stage"]) for row in tca_rows} != {"arrival", "fill"}
        ):
            raise ValueError("SIM capture anchor is incomplete or ambiguous")
        parsed = [
            _trade_timestamp_db(row["measured_at"], "SIM TCA measured_at")[1]
            for row in tca_rows
        ]
        if parsed[0] != parsed[1]:
            raise ValueError("SIM capture stages have conflicting anchors")
        anchor = parsed[0]
        if len(unavailable_rows) > 1:
            raise ValueError("SIM unavailable capture anchor is ambiguous")
        if unavailable_rows:
            unavailable_anchor = _trade_timestamp_db(
                unavailable_rows[0]["measured_at"],
                "SIM unavailable measured_at",
            )[1]
            if unavailable_anchor != anchor:
                raise ValueError("SIM recovered capture anchors conflict")
        return anchor
    if len(unavailable_rows) > 1:
        raise ValueError("SIM unavailable capture anchor is ambiguous")
    if unavailable_rows:
        return _trade_timestamp_db(
            unavailable_rows[0]["measured_at"],
            "SIM unavailable measured_at",
        )[1]
    return None


def has_durable_simulated_entry_tca(
    entry_id: str,
    bot_name: str,
    horizons: tuple[int, ...] = (1, 10, 60, 300, 900),
) -> bool:
    """Return whether capture success/failure and every markout are durable."""
    try:
        validated_entry_id = _causal_entry_id_db(entry_id, required=True)
        normalized_bot = _required_text_db(
            bot_name, "bot_name", max_length=32
        ).upper()
        raw_horizons = tuple(horizons)
        expected_horizons = {
            _positive_integer_db(value, "SIM markout horizon")
            for value in raw_horizons
        }
        if (
            normalized_bot not in _SIM_TCA_BOTS
            or not expected_horizons
            or len(expected_horizons) != len(raw_horizons)
        ):
            return False
    except (TypeError, ValueError, OverflowError):
        return False
    if not _INIT_DB_DONE:
        init_db()
    conn = get_connection()
    if conn.in_transaction:
        return False
    primary_error = None
    try:
        conn.execute("BEGIN")
        candidate = conn.execute(
            """SELECT 1 FROM expectancy_candidates
                WHERE entry_id=? AND bot_name=? AND mode='SIM'""",
            (validated_entry_id, normalized_bot),
        ).fetchone()
        if candidate is None:
            return False
        try:
            anchor = _simulated_execution_capture_anchor_db(
                conn, validated_entry_id
            )
        except (TypeError, ValueError, OverflowError):
            return False
        if anchor is None:
            return False
        markout_rows = conn.execute(
            """SELECT horizon_seconds, due_at
                 FROM sim_execution_markouts WHERE entry_id=?""",
            (validated_entry_id,),
        ).fetchall()
        scheduled = {}
        try:
            for row in markout_rows:
                horizon = _positive_integer_db(
                    row["horizon_seconds"], "SIM markout horizon"
                )
                _, due_at = _trade_timestamp_db(
                    row["due_at"], "SIM markout due_at"
                )
                scheduled[horizon] = due_at
        except (TypeError, ValueError, OverflowError):
            return False
        return all(
            horizon in scheduled
            and scheduled[horizon] >= anchor + timedelta(seconds=horizon)
            for horizon in expected_horizons
        )
    except BaseException as exc:
        primary_error = exc
        if conn.in_transaction:
            _rollback_transaction_preserving(
                conn,
                exc,
                "SIM TCA durability snapshot",
            )
        raise
    finally:
        if primary_error is None and conn.in_transaction:
            conn.rollback()


def list_due_simulated_execution_markouts(
    limit: int = 25,
    *,
    producer_bots=None,
    sim_swap_venue: str | None = None,
) -> list[dict]:
    conn = get_connection()
    now = _utcnow_str()
    normalized_bots = _markout_producer_bots_db(producer_bots)
    sim_filter, sim_filter_params = _markout_producer_filter_db(
        normalized_bots,
        queue_table="sim_execution_markouts",
        identity_column="entry_id",
        producer_table="expectancy_candidates",
    )
    venue_filter, venue_params = _sim_swap_markout_venue_filter_db(sim_swap_venue)
    sim_filter += venue_filter
    sim_filter_params += venue_params
    return [
        _markout_parent_scope_row_db(row, expected_mode="SIM")
        for row in conn.execute(
            f"""SELECT * FROM (
                    SELECT rowid AS queue_rowid, entry_id AS intent_id,
                           horizon_seconds, symbol, side, reference_price,
                           due_at, status, attempts, last_error,
                           next_attempt_at, measured_at, mark_price,
                           markout_bps, 'SIM' AS telemetry_scope,
                           (SELECT mode FROM expectancy_candidates AS parent
                             WHERE parent.entry_id=
                                   sim_execution_markouts.entry_id)
                               AS _queue_parent_mode,
                           (SELECT symbol FROM expectancy_candidates AS parent
                             WHERE parent.entry_id=
                                   sim_execution_markouts.entry_id)
                               AS _queue_parent_symbol,
                           0 AS queue_time_invalid
                      FROM sim_execution_markouts
                     WHERE status='PENDING' AND due_at <= ?
                       AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                       AND {_MARKOUT_TIME_VALID_SQL}
                       {sim_filter}
                    UNION ALL
                    SELECT rowid AS queue_rowid, entry_id AS intent_id,
                           horizon_seconds, symbol, side, reference_price,
                           due_at, status, attempts, last_error,
                           next_attempt_at, measured_at, mark_price,
                           markout_bps, 'SIM' AS telemetry_scope,
                           (SELECT mode FROM expectancy_candidates AS parent
                             WHERE parent.entry_id=
                                   sim_execution_markouts.entry_id)
                               AS _queue_parent_mode,
                           (SELECT symbol FROM expectancy_candidates AS parent
                             WHERE parent.entry_id=
                                   sim_execution_markouts.entry_id)
                               AS _queue_parent_symbol,
                           1 AS queue_time_invalid
                      FROM sim_execution_markouts
                     WHERE status='PENDING'
                       AND {_MARKOUT_TIME_INVALID_SQL}
                       {sim_filter}
                )
                ORDER BY queue_time_invalid DESC,
                         COALESCE(next_attempt_at, due_at),
                         due_at, intent_id, horizon_seconds
                LIMIT ?""",
            (
                now,
                now,
                *sim_filter_params,
                *sim_filter_params,
                max(1, min(250, int(limit))),
            ),
        ).fetchall()
    ]


def complete_simulated_execution_markout(
    entry_id: str,
    horizon_seconds: int,
    *,
    mark_price: float,
    markout_bps: float,
    tca_stage: str,
    tca_payload: dict,
    measured_at: str | None = None,
) -> bool:
    price = _optional_finite_db(mark_price)
    bps = _optional_signed_finite_db(markout_bps)
    horizon = _positive_integer_db(horizon_seconds, "SIM markout horizon")
    if price is None or price <= 0.0 or bps is None:
        raise ValueError("SIM markout values must be finite")
    if not isinstance(tca_payload, dict):
        raise ValueError("SIM markout TCA stage and payload are required")
    stage = _validate_markout_tca_evidence_db(
        horizon=horizon,
        mark_price=price,
        markout_bps=bps,
        stage=tca_stage,
        payload=tca_payload,
        scope="SIM",
    )
    try:
        encoded = json.dumps(tca_payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("SIM markout TCA payload must be finite JSON") from exc
    observed_at, evidence_due_at = _markout_measured_at_db(
        tca_payload,
        measured_at,
    )
    conn = get_connection()
    availability_pending = None
    try:
        conn.execute("BEGIN IMMEDIATE")
        pending = conn.execute(
            """SELECT markout.due_at, markout.side,
                      markout.reference_price, markout.attempts,
                      markout.symbol, candidate.mode AS parent_mode,
                      candidate.symbol AS parent_symbol
                 FROM sim_execution_markouts AS markout
            LEFT JOIN expectancy_candidates AS candidate
                   ON candidate.entry_id=markout.entry_id
                WHERE markout.entry_id=? AND markout.horizon_seconds=?
                  AND markout.status='PENDING'""",
            (str(entry_id), horizon),
        ).fetchone()
        if pending is not None:
            parent_present = (
                pending["parent_mode"] is not None
                or pending["parent_symbol"] is not None
            )
            if (
                parent_present
                and (
                    pending["parent_mode"] != "SIM"
                    or not _candidate_symbol_matches_db(
                        pending["parent_symbol"], pending["symbol"]
                    )
                )
            ):
                raise ValueError("SIM markout queue parent scope is invalid")
            capture_anchor = _simulated_execution_capture_anchor_db(
                conn, str(entry_id)
            )
            if capture_anchor is not None:
                _, queue_due = _trade_timestamp_db(
                    pending["due_at"], "SIM markout due_at"
                )
                if queue_due < capture_anchor + timedelta(seconds=horizon):
                    raise ValueError("SIM markout predates capture anchor")
            _validate_markout_completion_time_db(
                pending,
                observed_at=observed_at,
                evidence_due_at=evidence_due_at,
                scope="SIM",
            )
            prior_attempts = _validate_markout_completion_result_db(
                pending,
                mark_price=price,
                markout_bps=bps,
                payload=tca_payload,
                scope="SIM",
            )
            evidence_payload = dict(tca_payload)
            evidence_payload["attempt_number"] = prior_attempts + 1
            evidence_payload["recovered_after_retry"] = prior_attempts > 0
            encoded = json.dumps(
                evidence_payload, sort_keys=True, allow_nan=False
            )
        cursor = conn.execute(
            """UPDATE sim_execution_markouts
                  SET status='COMPLETE', measured_at=?, failed_at=NULL, mark_price=?,
                      markout_bps=?, attempts=attempts+1, last_error=NULL,
                      next_attempt_at=NULL
                WHERE entry_id=? AND horizon_seconds=? AND status='PENDING'""",
            (observed_at, price, bps, str(entry_id), horizon),
        )
        if cursor.rowcount == 1:
            _persist_simulated_execution_tca_stage(
                conn,
                str(entry_id),
                observed_at,
                stage,
                encoded,
                require_measured_at_match=True,
            )
            availability_pending = _stage_sim_execution_availability(
                conn, str(entry_id), f"markout_{horizon}"
            )
        if not conn.in_transaction:
            raise ValueError("SIM markout transaction lost before commit")
        conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(
            conn,
            exc,
            "SIM execution markout completion",
        )
        raise
    _finish_sim_execution_availability(
        conn, str(entry_id), f"markout_{horizon}", availability_pending
    )
    return cursor.rowcount == 1


def fail_simulated_execution_markout(
    entry_id: str,
    horizon_seconds: int,
    error: str,
    *,
    max_attempts: int = 5,
    retryable: bool = False,
) -> None:
    validated_entry_id = _causal_entry_id_db(entry_id, required=True)
    horizon = _positive_integer_db(horizon_seconds, "SIM markout horizon")
    attempt_limit = _positive_integer_db(max_attempts, "SIM markout max attempts")
    if not isinstance(retryable, bool):
        raise ValueError("SIM markout retryable flag must be boolean")
    if not isinstance(error, str) or not error.strip():
        raise ValueError("SIM markout failure reason is required")
    _record_markout_failure(
        table="sim_execution_markouts",
        identity_column="entry_id",
        identity_value=validated_entry_id,
        horizon=horizon,
        failure_reason=error.strip()[:500],
        attempt_limit=attempt_limit,
        retryable=retryable,
    )


def register_experiment_trial(
    trial_id: str, experiment_name: str, params: dict, *, status: str
) -> None:
    """Append one immutable trial so rejected searches remain in DSR/PBO counts."""
    trial_id, experiment_name, status = normalize_experiment_metadata(
        trial_id, experiment_name, status
    )
    payload = encode_experiment_params(params)
    conn = None
    try:
        conn = get_connection()
        conn.execute(
            """INSERT INTO experiment_registry
               (trial_id, experiment_name, params_json, status, created_at)
               VALUES (?, ?, ?, ?, ?)""",
            (trial_id, experiment_name, payload, status, _utcnow_str()),
        )
        conn.commit()
    except sqlite3.IntegrityError as exc:
        try:
            if conn is not None:
                conn.rollback()
        except Exception:
            pass
        raise ValueError("experiment trial ids are immutable and unique") from exc
    except Exception:
        try:
            if conn is not None:
                conn.rollback()
        except Exception:
            pass
        raise


def list_experiment_trials(experiment_name: str | None = None) -> list[dict]:
    conn = get_connection()
    query = "SELECT * FROM experiment_registry"
    params: tuple = ()
    if experiment_name is not None:
        query += " WHERE experiment_name=?"
        params = (str(experiment_name),)
    query += " ORDER BY created_at, trial_id"
    rows = []
    for row in conn.execute(query, params).fetchall():
        item = dict(row)
        decoded = _canonical_finite_json_object_db(item.pop("params_json"))
        if decoded is None:
            raise ValueError(
                "persisted experiment params must be a finite "
                "unambiguous JSON object"
            )
        item["params"] = decoded[0]
        rows.append(item)
    return rows


_CARRY_CAMPAIGN_STATES = frozenset({
    "REJECTED",
    "CAPITAL_RESERVED",
    "SPOT_FILLED",
    "HEDGED",
    "UNWIND_REQUIRED",
    "RECONCILED",
})


def _carry_campaign_envelope(
    campaign_id,
    state,
    payload,
) -> tuple[str, str]:
    if not isinstance(campaign_id, str) or not campaign_id:
        raise ValueError("carry campaign_id must be non-empty text")
    if not isinstance(state, str) or state not in _CARRY_CAMPAIGN_STATES:
        raise ValueError("carry state is invalid")
    if not isinstance(payload, dict):
        raise ValueError("carry payload must be a mapping")
    if payload.get("campaign_id") != campaign_id:
        raise ValueError("carry campaign_id conflicts with payload")
    if payload.get("state") != state:
        raise ValueError("carry state conflicts with payload")
    return campaign_id, state


def _log_open_carry_skip(campaign_id, detail: str) -> None:
    try:
        from core.logger import log_event

        safe_id = str(campaign_id or "<unknown>").replace(
            "\r", " "
        ).replace("\n", " ")[:100]
        log_event(
            f"[carry] skipping invalid open campaign {safe_id}: {detail}",
            "WARN",
        )
    except Exception:
        pass


def save_carry_campaign(campaign_id: str, state: str, payload: dict) -> None:
    campaign_id, state = _carry_campaign_envelope(
        campaign_id, state, payload
    )
    try:
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("carry campaign must be finite JSON") from exc
    conn = get_connection()
    cursor = conn.execute(
        """INSERT INTO carry_campaigns
           (campaign_id, state, payload_json, updated_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(campaign_id) DO UPDATE SET
             state=excluded.state,
             payload_json=excluded.payload_json,
             updated_at=excluded.updated_at
           WHERE carry_campaigns.state=excluded.state
              OR (carry_campaigns.state='CAPITAL_RESERVED'
                  AND excluded.state='SPOT_FILLED')
              OR (carry_campaigns.state='SPOT_FILLED'
                  AND excluded.state IN ('HEDGED','UNWIND_REQUIRED'))
              OR (carry_campaigns.state IN ('HEDGED','UNWIND_REQUIRED')
                  AND excluded.state='RECONCILED')""",
        (campaign_id, str(state), encoded, _utcnow_str()),
    )
    if cursor.rowcount == 0:
        conn.rollback()
        raise ValueError("illegal carry lifecycle transition")
    conn.commit()


def load_open_carry_campaigns() -> list[dict]:
    conn = get_connection()
    rows = conn.execute(
        """SELECT campaign_id, state, payload_json FROM carry_campaigns
             WHERE state NOT IN ('REJECTED', 'RECONCILED')
                OR (
                    json_valid(payload_json)=1
                    AND (
                        json_type(payload_json, '$.state') IS NULL
                        OR json_type(payload_json, '$.state') != 'text'
                        OR json_extract(payload_json, '$.state') != state
                    )
                )
             ORDER BY updated_at, campaign_id"""
    ).fetchall()
    payloads = []
    for row in rows:
        try:
            payload = json.loads(
                row["payload_json"],
                object_pairs_hook=_unique_json_object_db,
            )
        except (TypeError, ValueError) as exc:
            _log_open_carry_skip(
                row["campaign_id"],
                f"malformed JSON ({type(exc).__name__})",
            )
            continue
        try:
            _carry_campaign_envelope(
                row["campaign_id"], row["state"], payload
            )
        except ValueError as exc:
            _log_open_carry_skip(row["campaign_id"], str(exc))
            continue
        payloads.append(payload)
    return payloads


#  Performance metrics

def get_performance_metrics(bot_name: str, days: int = 30) -> dict:
    validated_bot = _validated_metric_bot_db(bot_name)
    if isinstance(days, bool) or not isinstance(days, int):
        raise ValueError("days must be an integer")
    if not 1 <= days <= 3_650:
        raise ValueError("days must be between 1 and 3650")
    import statistics as _stat
    _empty = {
        "sharpe_ratio": None, "sortino_ratio": None, "profit_factor": None,
        "expectancy_usdt": None, "max_drawdown_pct": None, "win_rate": None,
        "avg_win_usdt": None, "avg_loss_usdt": None,
        "trade_count": 0, "exposure_pct": None,
    }
    conn = get_connection()
    now = _utcnow()
    cutoff = (now - timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")
    rows = _complete_trade_positions(
        conn,
        validated_bot,
        cutoff=cutoff,
        strict=True,
    )
    rows.sort(key=lambda row: (row["sell_time"], row["id"]))

    validated_rows = []
    latest_allowed = now + timedelta(minutes=5)
    for row in rows:
        pnl = _required_finite_float_db(row["profit_usdt"], "profit_usdt")
        return_pct = _required_finite_float_db(
            row["profit_pct"], "profit_pct"
        )
        _, buy_dt = _trade_timestamp_db(row["buy_time"], "buy_time")
        _, sell_dt = _trade_timestamp_db(row["sell_time"], "sell_time")
        if sell_dt < buy_dt:
            raise ValueError("sell_time must not precede buy_time")
        if sell_dt > latest_allowed:
            raise ValueError("sell_time is materially in the future")
        validated_rows.append((pnl, return_pct, buy_dt, sell_dt))

    n = len(validated_rows)
    if n < 5:
        _empty["trade_count"] = n
        return _empty

    pnls = [row[0] for row in validated_rows]
    returns = [row[1] for row in validated_rows]
    wins   = [p for p in pnls if p >= 0]
    losses = [p for p in pnls if p < 0]
    win_rate     = len(wins) / n
    avg_win      = _stat.mean(wins)   if wins   else 0.0
    avg_loss     = _stat.mean(losses) if losses else 0.0
    gross_profit = sum(wins)
    gross_loss   = abs(sum(losses))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else None
    expectancy   = _stat.mean(pnls)

    mean_return = _stat.mean(returns)
    annualization = math.sqrt(n / days * 365.0)
    std_all = _stat.stdev(returns) if n > 1 else 0.0
    sharpe = (
        mean_return / std_all * annualization
        if std_all > 0 else None
    )
    # Downside deviation around MAR=0 includes every observation. Equal losses
    # carry downside risk even though their sample standard deviation is zero.
    neg_dev = math.hypot(*(min(value, 0.0) for value in returns)) / math.sqrt(n)
    sortino = (
        mean_return / neg_dev * annualization
        if neg_dev > 0 else None
    )

    equity, equity_peak, max_dd_pct = 1.0, 1.0, 0.0
    for return_pct in returns:
        equity *= max(0.0, 1.0 + return_pct / 100.0)
        if not math.isfinite(equity):
            raise ValueError("return series produces non-finite equity")
        equity_peak = max(equity_peak, equity)
        drawdown_pct = (equity_peak - equity) / equity_peak * 100.0
        max_dd_pct = max(max_dd_pct, drawdown_pct)

    held = sum(
        (sell_dt - buy_dt).total_seconds()
        for _, _, buy_dt, sell_dt in validated_rows
    )
    exposure_pct = min(100.0, held / (days * 86400.0) * 100)

    for value, field_name in (
        (win_rate, "win_rate"),
        (avg_win, "avg_win_usdt"),
        (avg_loss, "avg_loss_usdt"),
        (expectancy, "expectancy_usdt"),
        (exposure_pct, "exposure_pct"),
    ):
        _required_finite_float_db(value, field_name)
    for value, field_name in (
        (profit_factor, "profit_factor"),
        (sharpe, "sharpe_ratio"),
        (sortino, "sortino_ratio"),
        (max_dd_pct, "max_drawdown_pct"),
    ):
        if value is not None:
            _required_finite_float_db(value, field_name)

    return {
        "sharpe_ratio":     round(sharpe, 3) if sharpe is not None else None,
        "sortino_ratio":    round(sortino, 3) if sortino is not None else None,
        "profit_factor":    round(profit_factor, 3) if profit_factor is not None else None,
        "expectancy_usdt":  round(expectancy, 4),
        "max_drawdown_pct": round(max_dd_pct, 2) if max_dd_pct is not None else None,
        "win_rate":         round(win_rate, 4),
        "avg_win_usdt":     round(avg_win, 4),
        "avg_loss_usdt":    round(avg_loss, 4),
        "trade_count":      n,
        "exposure_pct":     round(exposure_pct, 2),
    }


def bootstrap_cross_sim_epoch(scope: str, current_slot: int) -> bool:
    """Initialize CROSS once on a database created from an empty schema."""
    from core.cross_bot import _encode_rebalance_state
    from trading.cross_rebalance_evidence import read_empty_cross_state_evidence

    conn = get_connection()
    if conn.execute(
        """SELECT 1 FROM bot_params WHERE bot_name='CROSS'
           AND param_name='SIM_EPOCH_BOOTSTRAP_V1' AND param_value='1'"""
    ).fetchone() is None:
        return False
    trade_hwm = conn.execute("SELECT COALESCE(MAX(id),0) FROM trades").fetchone()[0]
    payload = _encode_rebalance_state(
        max(0, current_slot - 1), [], False, risk_schema=3,
        risk_evidence={
            "scope": scope, "cursor": trade_hwm, "reentry_slot": None, "pending": None,
        },
    )
    reset_cross_risk_epoch(
        payload, mode_is_sim=True,
        expected_old_sha256="e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        expected_trade_hwm=trade_hwm, expected_state=read_empty_cross_state_evidence(),
        reason="First CROSS SIM epoch on a newly initialized database",
        bootstrap_new_sim_db=True,
    )
    return True


def _cross_epoch_has_activity(conn) -> bool:
    return conn.execute(
        """SELECT 1 FROM trades WHERE UPPER(TRIM(bot_name)) IN ('CROSS','CROSS (SIM)')
           UNION ALL SELECT 1 FROM cross_rebalance_operations LIMIT 1"""
    ).fetchone() is not None


def _cross_sim_genesis_matches(conn, row, scope: str, current_slot: int) -> bool:
    import hashlib
    from core.cross_bot import _encode_rebalance_state

    if (row is None or row["reason"] != "explicit administrative CROSS risk epoch reset"
            or current_slot <= 0 or _cross_epoch_has_activity(conn)):
        return False
    raw = row["param_value"]
    risk = json.loads(raw)["risk"]
    expected = _encode_rebalance_state(
        current_slot, [], False, risk_schema=3,
        risk_evidence={"scope": scope, "cursor": risk["cursor"],
                       "reentry_slot": None, "pending": None},
    )
    if raw != expected:
        return False
    audits = conn.execute(
        """SELECT old_value,new_value FROM learning_log
           WHERE bot_name='CROSS (SIM)' AND action='CROSS_RISK_EPOCH_RESET' LIMIT 2"""
    ).fetchall()
    return (
        len(audits) == 1
        and audits[0]["old_value"] == hashlib.sha256(b"").hexdigest()
        and audits[0]["new_value"] == hashlib.sha256(raw.encode("utf-8")).hexdigest()
    )


def repair_cross_sim_genesis_slot(scope: str, current_slot: int) -> bool:
    """Repair the legacy current-slot seed before any CROSS activity."""
    import hashlib
    from core.cross_bot import _encode_rebalance_state
    from trading.cross_rebalance_evidence import (
        cross_epoch_local_blockers, read_empty_cross_state_evidence,
    )

    conn = get_connection()
    row = conn.execute(
        """SELECT param_value,reason FROM bot_params
           WHERE bot_name='CROSS' AND param_name='REBALANCE_STATE_V2'"""
    ).fetchone()
    if not _cross_sim_genesis_matches(conn, row, scope, current_slot):
        return False
    if cross_epoch_local_blockers(conn, simulation=True):
        return False
    trade_hwm = conn.execute("SELECT COALESCE(MAX(id),0) FROM trades").fetchone()[0]
    if json.loads(row["param_value"])["risk"]["cursor"] > trade_hwm:
        return False
    payload = _encode_rebalance_state(
        current_slot - 1, [], False, risk_schema=3,
        risk_evidence={"scope": scope, "cursor": trade_hwm,
                       "reentry_slot": None, "pending": None},
    )
    reset_cross_risk_epoch(
        payload, mode_is_sim=True,
        expected_old_sha256=hashlib.sha256(row["param_value"].encode("utf-8")).hexdigest(),
        expected_trade_hwm=trade_hwm, expected_state=read_empty_cross_state_evidence(),
        reason="Correct the initial CROSS SIM slot before the first rebalance",
        expected_initial_sim_slot=current_slot,
    )
    return True


def reset_cross_risk_epoch(
    payload: str, *, mode_is_sim: bool, expected_old_sha256: str,
    expected_trade_hwm: int, expected_state: dict, reason: str,
    native_evidence: dict | None = None,
    bootstrap_new_sim_db: bool = False,
    expected_initial_sim_slot: int | None = None,
) -> None:
    """Administrative epoch reset, never historical-return reconstruction.

    The administrative caller holds the lifecycle lock and checks that project
    processes are stopped. It obtains LIVE evidence for the exact credential
    scope in the payload. The running CROSS bot may initialize or repair an
    unused SIM epoch with the additional transaction guards below. The seed and
    its audit commit together after rechecking local files, claims and cursor.
    """
    import hashlib
    from core.cross_bot import _decode_rebalance_state
    from trading.cross_rebalance_evidence import (
        cross_epoch_local_blockers, read_empty_cross_state_evidence,
        validate_risk_evidence,
    )

    if type(mode_is_sim) is not bool:
        raise ValueError("epoch mode must be explicit")
    if (bootstrap_new_sim_db or expected_initial_sim_slot is not None) and not mode_is_sim:
        raise ValueError("automatic epoch initialization is SIM only")
    payload = _param_value_text_db(payload)
    slot, history, crash_flat = _decode_rebalance_state(payload)
    parsed = json.loads(payload)
    risk = validate_risk_evidence(parsed.get("risk"))
    if (parsed.get("schema") != 3 or slot < 0 or history or crash_flat
            or risk["pending"] is not None or risk["reentry_slot"] is not None
            or not risk["scope"].startswith("SIM:" if mode_is_sim else "LIVE:")):
        raise ValueError("epoch reset requires a new empty risk history")
    if expected_initial_sim_slot is not None and (
        bootstrap_new_sim_db or type(expected_initial_sim_slot) is not int
        or expected_initial_sim_slot != slot + 1
    ):
        raise ValueError("legacy initial slot must advance to its first rebalance")
    if (type(expected_trade_hwm) is not int or expected_trade_hwm < 0
            or expected_trade_hwm > (1 << 63) - 1
            or risk["cursor"] != expected_trade_hwm):
        raise ValueError("epoch cursor is invalid")
    if (not isinstance(expected_old_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", expected_old_sha256) is None):
        raise ValueError("expected old payload hash is invalid")
    if type(expected_state) is not dict or set(expected_state) != {
        "trades.json", "trades.sim.json",
    } or any(value is not None and (
        not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None
    ) for value in expected_state.values()):
        raise ValueError("expected file-state evidence is invalid")
    reason = _required_text_db(reason, "epoch reset reason", max_length=400)

    def require_native_freshness():
        if mode_is_sim:
            if native_evidence is not None:
                raise ValueError("SIM reset must not claim private evidence")
            return
        if (type(native_evidence) is not dict or set(native_evidence) != {
            "scope", "observed_monotonic",
        } or native_evidence["scope"] != risk["scope"]):
            raise ValueError("LIVE credential evidence is missing")
        observed = native_evidence["observed_monotonic"]
        now = _steady_monotonic()
        if (type(observed) not in (int, float) or not math.isfinite(observed)
                or type(now) not in (int, float) or not math.isfinite(now)
                or not 0 <= now - observed <= 5.0):
            raise ValueError("LIVE reset evidence is stale")

    require_native_freshness()
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError("epoch reset requires an independent transaction")
    conn.execute("BEGIN IMMEDIATE")
    try:
        old_row = conn.execute(
            """SELECT LENGTH(param_value) AS n,SUBSTR(param_value,1,65537) AS param_value,reason
               FROM bot_params WHERE bot_name='CROSS' AND param_name='REBALANCE_STATE_V2'""",
        ).fetchone()
        if bootstrap_new_sim_db:
            marker = conn.execute(
                """DELETE FROM bot_params WHERE bot_name='CROSS'
                   AND param_name='SIM_EPOCH_BOOTSTRAP_V1' AND param_value='1'"""
            )
            if old_row is not None or marker.rowcount != 1 or _cross_epoch_has_activity(conn) or conn.execute(
                "SELECT 1 FROM learning_log WHERE action='CROSS_RISK_EPOCH_RESET' LIMIT 1"
            ).fetchone() is not None:
                raise ValueError("automatic CROSS epoch requires unused fresh-database evidence")
        old = "" if old_row is None else old_row["param_value"]
        if (type(old) is not str or len(old) > 65_536
                or (old_row is not None and (type(old_row["n"]) is not int
                                             or old_row["n"] > 65_536))):
            raise ValueError("old risk payload is not bounded text")
        if hashlib.sha256(old.encode("utf-8")).hexdigest() != expected_old_sha256:
            raise ValueError("old risk payload changed")
        if expected_initial_sim_slot is not None and not _cross_sim_genesis_matches(
            conn, old_row, risk["scope"], expected_initial_sim_slot
        ):
            raise ValueError("original CROSS SIM epoch or empty journal changed")
        hwm = conn.execute("SELECT COALESCE(MAX(id),0) FROM trades").fetchone()[0]
        if type(hwm) is not int or hwm != expected_trade_hwm:
            raise ValueError("trade journal changed")
        if expected_initial_sim_slot is not None and json.loads(old)["risk"]["cursor"] > hwm:
            raise ValueError("original CROSS SIM epoch cursor is ahead of the trade journal")
        if cross_epoch_local_blockers(conn, simulation=mode_is_sim):
            raise ValueError("local positions or recovery remain")
        if read_empty_cross_state_evidence() != expected_state:
            raise ValueError("file-state evidence changed")
        now_text = _utcnow_str()
        conn.execute(
            """INSERT INTO bot_params(bot_name,param_name,param_value,updated_at,reason)
               VALUES('CROSS','REBALANCE_STATE_V2',?,?,?)
               ON CONFLICT(bot_name,param_name) DO UPDATE SET
                 param_value=excluded.param_value,updated_at=excluded.updated_at,
                 reason=excluded.reason""",
            (payload, now_text, "automatic CROSS SIM bootstrap" if bootstrap_new_sim_db
             else "explicit administrative CROSS risk epoch reset"),
        )
        conn.execute(
            """INSERT INTO learning_log(timestamp,bot_name,action,param_name,
                      old_value,new_value,reason,trades_analyzed)
               VALUES(?,?,'CROSS_RISK_EPOCH_RESET','REBALANCE_STATE_V2',?,?,?,0)""",
            (now_text, "CROSS (SIM)" if mode_is_sim else "CROSS",
             expected_old_sha256, hashlib.sha256(payload.encode("utf-8")).hexdigest(),
             "New administrative epoch; prior returns unverified. " + reason),
        )
        require_native_freshness()
        if read_empty_cross_state_evidence() != expected_state:
            raise ValueError("file-state evidence changed before commit")
        with _PARAM_CACHE_LOCK:
            key = ("CROSS", "REBALANCE_STATE_V2")
            _PARAM_CACHE_EPOCHS[key] = _PARAM_CACHE_EPOCHS.get(key, 0) + 1
            _PARAM_CACHE.pop(key, None)
            conn.commit()
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, "CROSS risk epoch reset")
        raise


def _cross_terminal_close_matches_db(connection, trade_id, expected_json):
    row = connection.execute(
        "SELECT CASE WHEN length(CAST(cross_terminal_close_json AS BLOB)) > 8192 "
        "THEN char(0) ELSE cross_terminal_close_json END FROM main.trades WHERE id=?",
        (trade_id,),
    ).fetchone()
    return row is not None and row[0] == expected_json


def _attach_cross_terminal_close_db(conn, trade_id, evidence, encoded):
    from trading.cross_close_evidence import FIELD

    claim = conn.execute(
        "SELECT buy_time, position_type, amount, CASE WHEN length(CAST(extra_json AS BLOB)) <= 65536 "
        "THEN extra_json END FROM main.bot_open_positions "
        "WHERE bot_name='CROSS' AND symbol=? AND state='OPEN'",
        (evidence["symbol"],),
    ).fetchone()
    if (claim is None or tuple(claim[:3]) != (evidence["buy_time"], evidence["position_side"], evidence["contracts"])
            or claim[3] is None):
        raise sqlite3.IntegrityError("CROSS terminal close claim subject differs")
    extra = _strict_claim_extra_object(claim[3])
    if extra is None or extra.get("entry_id") != evidence["entry_id"] or extra.get(FIELD) != evidence:
        raise sqlite3.IntegrityError("CROSS terminal close claim evidence differs")
    attached = conn.execute(
        "UPDATE main.trades SET cross_terminal_close_json=? WHERE id=? AND cross_terminal_close_json IS NULL",
        (encoded, trade_id),
    )
    try:
        if attached.rowcount != 1 or not _cross_terminal_close_matches_db(conn, trade_id, encoded):
            raise sqlite3.IntegrityError("CROSS terminal close evidence was not attached")
    finally:
        attached.close()


def _spot_acquisition_record_matches_db(connection,trade_id,expected_json):
    """Strict supplemental duplicate equality; NULL is never backfilled."""
    cursor=connection.execute("SELECT CASE WHEN spot_acquisition_record_json IS NULL "
        "OR length(CAST(spot_acquisition_record_json AS BLOB))<=65536 "
        "THEN spot_acquisition_record_json ELSE char(0) END FROM trades WHERE id=?",(trade_id,))
    try:row=cursor.fetchone()
    finally:cursor.close()
    return row is not None and row[0]==expected_json


def _spot_acquisition_committed_readback_db(connection,trade_id,expected_json):
    """A later successful read is durability data, never a reconstructed ACK."""
    if expected_json is None:return True
    if connection.in_transaction:return False
    try:return _spot_acquisition_record_matches_db(connection,trade_id,expected_json)
    except Exception:return False


def confirm_committed_spot_acquisition_record(payload,*,expected_subject=None):
    """Bounded supported production journal read; no financial mutation."""
    from trading.spot_acquisition_basis import validate_journal_record
    if type(payload)is not dict:return False
    try:
        bot=payload['bot_name'];symbol=payload['symbol'];entry_id=payload['entry_id']
        oid=payload['exchange_order_id'];mode=payload['mode_is_sim']
        if (type(bot)is not str or not 1<=len(bot)<=80 or type(symbol)is not str or not 1<=len(symbol)<=80
                or type(entry_id)is not str or not 1<=len(entry_id)<=64 or type(mode)is not bool
                or(oid is not None and(type(oid)is not str or not 1<=len(oid)<=256))):return False
        subject_sql='';subject_params=()
        if expected_subject is not None:
            if(type(expected_subject)is not dict or set(expected_subject)!={'buy_price','buy_time','sell_time','is_partial'}
                    or type(expected_subject['is_partial'])is not bool
                    or type(expected_subject['buy_price'])not in(int,float)
                    or not math.isfinite(expected_subject['buy_price'])or expected_subject['buy_price']<=0):return False
            from datetime import datetime
            for key in('buy_time','sell_time'):
                value=expected_subject[key]
                if type(value)is not str or len(value)!=19 or datetime.strptime(value,'%Y-%m-%d %H:%M:%S').strftime('%Y-%m-%d %H:%M:%S')!=value:return False
            subject_sql=' AND buy_price IS ? AND buy_time=? AND sell_time=? AND COALESCE(is_partial,0)=?'
            subject_params=(expected_subject['buy_price'],expected_subject['buy_time'],expected_subject['sell_time'],int(expected_subject['is_partial']))
        connection=get_connection()
        if connection.in_transaction:return False
        encoded=json.dumps(payload,sort_keys=True,separators=(',',':'),allow_nan=False)
        if len(encoded.encode('utf-8'))>65536:return False
        cursor=connection.execute("SELECT id,invested_usdt,sell_price,"
            "CASE WHEN length(CAST(spot_acquisition_record_json AS BLOB))<=65536 "
            "THEN spot_acquisition_record_json END FROM trades WHERE bot_name=? "
            "AND symbol=? AND entry_id=? AND COALESCE(exchange_order_id,'')=COALESCE(?,'') "
            "AND is_sim=? AND COALESCE(is_futures,0)=0 AND spot_acquisition_record_json=? "
            +subject_sql+" ORDER BY id DESC LIMIT 2",
            (_metric_bot_for_mode(bot,mode),symbol,entry_id,oid,int(mode),encoded,*subject_params))
        try:rows=cursor.fetchall()
        finally:cursor.close()
        if len(rows)!=1 or rows[0][3]is None:return False
        _,invested,price,stored=rows[0]
        expected=validate_journal_record(payload,bot_name=_metric_bot_for_mode(bot,mode),
            symbol=symbol,entry_id=entry_id,exchange_order_id=oid,mode_is_sim=mode,
            invested_usdt=invested,sell_price=price)
        return stored==expected
    except Exception:return False


_TRADE_HISTORY_PUBLIC_COLUMNS = 'id,bot_name,symbol,buy_price,sell_price,buy_time,sell_time,profit_pct,profit_usdt,invested_usdt,reason,rsi_15m,rsi_1h,rsi_4h,change_pct,hour_of_day,day_of_week,is_win,is_partial,btc_trend,fear_greed,is_futures,position_type,leverage,liquidation_price,funding_paid,funding_evidence_json,fees_usdt,mfe_pct,mae_pct,giveback_pct,is_sim,mode_source,entry_quality_score,entry_quality_label,entry_quality_reasons,entry_id,exchange_order_id'

"""B-only excerpt for core/database.py; one original-normalization validator.

No financial formula is introduced. Matching normalized SQL operands does not
prove that the source-bound producer computed the PnL or fees correctly.
"""


def normalize_futrend_trade_arguments(api):
    """Original save_trade_db API arguments -> 36 immutable plan operands.

    Pure normalization only: no init_db, connection, evidence fabrication or
    financial algebra. Evidence is bound later to the actual SQL prefixes.
    """
    from trading.futrend_cash_batch_plan import OPERAND_FIELDS, canonical
    derived = {'hour_of_day', 'day_of_week', 'is_win', 'is_sim', 'mode_source'}
    allowed = (set(OPERAND_FIELDS) - derived) | {'mode_is_sim'}
    required = {'bot_name', 'symbol', 'buy_price', 'sell_price', 'buy_time', 'sell_time',
        'profit_pct', 'profit_usdt', 'invested_usdt', 'reason', 'mode_is_sim',
        'is_futures', 'position_type', 'entry_id', 'exchange_order_id',
        'is_partial', 'leverage', 'funding_paid', 'fees_usdt'}
    if type(api) is not dict or not required <= set(api) or not set(api) <= allowed:
        raise ValueError('closed original FUTREND trade API arguments required')
    canonical(api, 16384)
    api = dict(api)
    for key in allowed - set(api):
        api[key] = {'is_partial': False, 'funding_paid': 0.0, 'fees_usdt': 0.0}.get(key)
    if (api['bot_name'] != 'FUTREND' or api['mode_is_sim'] is not False
            or api['is_futures'] is not True or api['position_type'] != 'LONG'
            or type(api['is_partial']) is not bool):
        raise ValueError('original explicit FUTREND LIVE LONG API arguments required')
    rejection = trade_db_payload_rejection_reason(api)
    if rejection is not None:
        raise ValueError(rejection)
    payload = {key: value for key, value in api.items() if key != 'mode_is_sim'}
    normalized = dict(payload, is_sim=0, mode_source='runtime',
        is_futures=1, is_partial=int(api['is_partial']))
    normalized['bot_name'] = _required_text_db(payload['bot_name'], 'bot_name', max_length=64)
    normalized['symbol'] = _required_text_db(payload['symbol'], 'symbol', max_length=64)
    normalized['reason'] = _required_text_db(payload['reason'], 'reason', max_length=256)
    for key in ('buy_time', 'sell_time'):
        normalized[key] = _trade_timestamp_db(payload[key], key)[0]
    normalized['entry_id'] = _causal_entry_id_db(payload['entry_id'], required=True)
    normalized['exchange_order_id'] = _trade_exchange_order_id_db(payload['exchange_order_id'])
    if normalized['exchange_order_id'] is None:
        raise ValueError('physical close requires actual order ID')
    critical = ('buy_price', 'sell_price', 'profit_pct', 'profit_usdt', 'invested_usdt', 'funding_paid', 'fees_usdt')
    optional = ('rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct', 'btc_trend', 'leverage', 'liquidation_price')
    for key in critical + optional:
        value = payload[key]
        if key in optional and value is None:
            continue
        normalized[key] = _sanitize_float(value, None if key in optional else 0.0)
    normalized['fear_greed'] = _optional_fear_greed_db(payload['fear_greed'])
    normalized['entry_quality_score'] = _optional_bounded_float_db(
        payload['entry_quality_score'], minimum=0.0, maximum=100.0)
    normalized['entry_quality_label'] = _optional_bounded_text_db(
        payload['entry_quality_label'], max_length=16, uppercase=True,
        allowed={'LOW', 'MID', 'HIGH', 'UNKNOWN'})
    normalized['entry_quality_reasons'] = _optional_bounded_text_db(payload['entry_quality_reasons'], max_length=512)
    normalized['mfe_pct'] = _optional_bounded_float_db(payload['mfe_pct'], minimum=0.0, maximum=float('inf'))
    normalized['mae_pct'] = _optional_bounded_float_db(payload['mae_pct'], minimum=float('-inf'), maximum=0.0)
    normalized['giveback_pct'] = _optional_bounded_float_db(payload['giveback_pct'], minimum=0.0, maximum=float('inf'))
    # This is the original save_trade_db execution-range normalization, not PnL.
    close_move_pct = (normalized['sell_price'] - normalized['buy_price']) / normalized['buy_price'] * 100.0
    if math.isfinite(close_move_pct):
        if normalized['mfe_pct'] is not None and close_move_pct > normalized['mfe_pct']:
            if close_move_pct - normalized['mfe_pct'] > MAX_SLIPPAGE_PCT:
                raise ValueError('close move exceeds MFE')
            normalized['mfe_pct'] = close_move_pct
        if normalized['mae_pct'] is not None and close_move_pct < normalized['mae_pct']:
            if normalized['mae_pct'] - close_move_pct > MAX_SLIPPAGE_PCT:
                raise ValueError('close move is below MAE')
            normalized['mae_pct'] = close_move_pct
    try:
        normalized['hour_of_day'], normalized['day_of_week'] = _local_hour_dow(normalized['buy_time'])
    except Exception:
        normalized['hour_of_day'] = normalized['day_of_week'] = None
    normalized['is_win'] = int(normalized['profit_usdt'] >= 0)
    # Re-check the exact operands that the actual original INSERT would receive.
    rejection = trade_pnl_sanity_reason(profit_pct=normalized['profit_pct'],
        profit_usdt=normalized['profit_usdt'], invested_usdt=normalized['invested_usdt'],
        is_futures=True, leverage=normalized['leverage'], fees_usdt=normalized['fees_usdt'],
        funding_paid=normalized['funding_paid'])
    if rejection is not None:
        raise ValueError(rejection)
    if set(normalized) != set(OPERAND_FIELDS):
        raise ValueError('original normalized operand columns differ')
    canonical(normalized, 16384)
    return normalized


def validate_futrend_normalized_trade_payload(payload):
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, canonical
    from trading.funding_evidence import decode_funding_evidence, serialize_funding_evidence
    if type(payload) is not dict or set(payload) != set(TRADE_FIELDS):
        raise ValueError('exact 37 original normalized trade columns required')
    canonical(payload, 16384)
    for key in ('is_partial', 'is_futures', 'is_sim', 'is_win'):
        if type(payload[key]) is not int or payload[key] not in (0, 1):
            raise ValueError('normalized SQL flags must be exact ints')
    if (payload['bot_name'] != 'FUTREND' or payload['is_sim'] != 0
            or payload['is_futures'] != 1 or payload['position_type'] != 'LONG'
            or payload['mode_source'] != 'runtime'):
        raise ValueError('original explicit FUTREND LIVE LONG SQL payload required')
    evidence = decode_funding_evidence(payload['funding_evidence_json'])
    if evidence is None or type(evidence.get('schema_version')) is not int:
        raise ValueError('actual versioned original funding evidence required')
    if evidence['schema_version'] == 4:
        # Closed DATA only: genuine Publication/Claim/WAL CAS is a separate SQL owner.
        from trading.native_cash_price_evidence_v4 import validate_native_cash_price_evidence
        evidence = validate_native_cash_price_evidence(evidence)
    elif evidence['schema_version'] not in (1, 2, 3):
        raise ValueError('actual versioned original funding evidence required')
    api = {key: value for key, value in payload.items() if key not in {
        'hour_of_day', 'day_of_week', 'is_win', 'is_sim', 'mode_source', 'funding_evidence_json'}}
    api.update(is_partial=bool(payload['is_partial']), is_futures=True, mode_is_sim=False)
    normalized = normalize_futrend_trade_arguments(api)
    normalized['funding_evidence_json'] = serialize_funding_evidence(
        evidence, bot_name='FUTREND', mode_is_sim=False, symbol=normalized['symbol'],
        entry_id=normalized['entry_id'], buy_time=normalized['buy_time'], sell_time=normalized['sell_time'],
        is_futures=True, is_partial=bool(normalized['is_partial']),
        exchange_order_id=normalized['exchange_order_id'], funding_paid=normalized['funding_paid'])
    if canonical(normalized, 16384) != canonical(payload, 16384):
        raise ValueError('payload is not the exact original normalized SQL tuple')
    return normalized

"""UNINTEGRATED source excerpt proposed for core/database.py, not standalone.

No imports/tests run. No financial INSERT, receipt, anchor, cleanup, claim UPDATE
or JSON write. Existing original database helpers remain the only DB access.
Call migration explicitly from the existing original schema transaction.
Root must freeze the new carrier-validator/hash/reference ABI before wiring.
"""


def _create_futrend_cash_batch_plan_schema_db(conn):
    # Never executescript(): that can commit an existing caller transaction.
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_batch_plans_v1 (
        plan_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(plan_sha256)=64),
        header_json TEXT NOT NULL CHECK(length(CAST(header_json AS BLOB))<=16384),
        source_facts_json TEXT NOT NULL CHECK(length(CAST(source_facts_json AS BLOB))<=8388608),
        fragment_count INTEGER NOT NULL CHECK(fragment_count BETWEEN 1 AND 128),
        payment_count INTEGER NOT NULL CHECK(payment_count BETWEEN 0 AND 500),
        plan_bytes INTEGER NOT NULL CHECK(plan_bytes BETWEEN 1 AND 8388608))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_batch_fragments_v1 (
        plan_sha256 TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 127),
        consumer_id TEXT NOT NULL, fragment_json TEXT NOT NULL
            CHECK(length(CAST(fragment_json AS BLOB))<=16384),
        PRIMARY KEY(plan_sha256,ordinal), UNIQUE(plan_sha256,consumer_id),
        FOREIGN KEY(plan_sha256) REFERENCES futrend_cash_batch_plans_v1(plan_sha256))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_batch_payments_v1 (
        plan_sha256 TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 499),
        event_id TEXT NOT NULL, payment_json TEXT NOT NULL
            CHECK(length(CAST(payment_json AS BLOB))<=2048),
        PRIMARY KEY(plan_sha256,ordinal), UNIQUE(plan_sha256,event_id),
        FOREIGN KEY(plan_sha256) REFERENCES futrend_cash_batch_plans_v1(plan_sha256))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_batch_selection_v1 (
        scope_sha256 TEXT NOT NULL, entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        physical_revision INTEGER NOT NULL CHECK(physical_revision>0),
        base_carrier_revision INTEGER NOT NULL CHECK(base_carrier_revision>=physical_revision),
        physical_set_sha256 TEXT NOT NULL, plan_sha256 TEXT NOT NULL,
        PRIMARY KEY(scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision),
        FOREIGN KEY(plan_sha256) REFERENCES futrend_cash_batch_plans_v1(plan_sha256))''')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_batch_descriptors_v1 (
        batch_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(batch_sha256)=64),
        plan_sha256 TEXT NOT NULL UNIQUE CHECK(length(plan_sha256)=64),
        descriptor_json TEXT NOT NULL CHECK(length(CAST(descriptor_json AS BLOB))<=16384),
        FOREIGN KEY(plan_sha256) REFERENCES futrend_cash_batch_plans_v1(plan_sha256))''')
    # Rows are append-only. No REPLACE, UPSERT update, retention or DELETE API.
    for table in ('futrend_cash_batch_plans_v1', 'futrend_cash_batch_fragments_v1',
            'futrend_cash_batch_payments_v1', 'futrend_cash_batch_selection_v1',
            'futrend_cash_batch_descriptors_v1'):
        for operation in ('UPDATE', 'DELETE'):
            name = table + '_no_' + operation.lower()
            conn.execute(f'''CREATE TRIGGER IF NOT EXISTS {name} BEFORE {operation}
                ON {table} BEGIN SELECT RAISE(ABORT,'immutable cash batch plan'); END''')


def _batch_plan_json_db(raw, limit):
    from trading.futrend_cash_batch_plan import canonical
    if type(raw) is not str or len(raw.encode('utf8')) > limit:
        raise ValueError('bounded stored batch JSON required')
    def pairs(values):
        result = {}
        for key, value in values:
            if key in result:
                raise ValueError('duplicate stored batch key')
            result[key] = value
        return result
    def invalid_constant(value):
        raise ValueError('invalid stored batch constant')
    value = json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid_constant)
    if canonical(value, limit).decode('utf8') != raw:
        raise ValueError('stored batch payload is not exact canonical DATA')
    return value


def _futrend_cash_plan_raw_transfer_size_db(conn,key):
    """Metadata-only preflight before genuine old JSON readers transfer payload."""
    from trading.futrend_cash_batch_plan import hash_text
    hash_text(key)
    rows=conn.execute("""SELECT typeof(header_json),length(CAST(header_json AS BLOB)),
        typeof(source_facts_json),length(CAST(source_facts_json AS BLOB)),fragment_count,payment_count,plan_bytes
        FROM futrend_cash_batch_plans_v1 WHERE plan_sha256=? LIMIT 2""",(key,)).fetchall()
    if len(rows)!=1:raise ValueError('one actual legacy source plan required')
    ht,hn,st,sn,nf,np,size=tuple(rows[0])
    if (ht!='text' or st!='text' or type(hn) is not int or not 0<hn<=16384
            or type(sn) is not int or not 0<sn<=8388608
            or type(nf) is not int or not 0<=nf<=128 or type(np) is not int or not 0<=np<=500
            or type(size) is not int or not 0<size<=8388608):
        raise ValueError('actual legacy source metadata exceeds closed transfer bounds')
    total=hn+sn+1024
    for table,field,name,limit,count,item_cap,key_cap in (
            ('futrend_cash_batch_fragments_v1','fragment_json','consumer_id',129,nf,16384,256),
            ('futrend_cash_batch_payments_v1','payment_json','event_id',501,np,2048,20)):
        row=conn.execute(f"""SELECT COUNT(*),COALESCE(SUM(n),0),COALESCE(SUM(k),0),
            COALESCE(MAX(n),0),COALESCE(MAX(k),0),COALESCE(SUM(valid),0) FROM
            (SELECT length(CAST({field} AS BLOB)) n,length(CAST({name} AS BLOB)) k,
            CASE WHEN typeof({field})='text' AND typeof({name})='text' THEN 1 ELSE 0 END valid
            FROM {table} WHERE plan_sha256=? ORDER BY ordinal LIMIT {limit})""",(key,)).fetchone()
        n,ns,ks,nmax,kmax,valid=tuple(row)
        if n!=count or valid!=n or nmax>item_cap or kmax>key_cap:
            raise ValueError('actual legacy rows exceed complete preflight budget')
        total+=ns+ks+n*32
    return total



def _read_futrend_cash_batch_plan_raw_db(conn, plan_sha256, *, budget=None):
    from trading.futrend_cash_batch_plan import hash_text
    hash_text(plan_sha256)
    if not conn.in_transaction:
        raise ValueError('one bounded actual SQL snapshot required')
    if budget is not None:
        if (type(budget) is not dict or set(budget) != {'bytes','maximum'}
                or type(budget['bytes']) is not int or type(budget['maximum']) is not int
                or not 0 <= budget['bytes'] <= budget['maximum'] <= 16777216):
            raise ValueError('bounded actual SQL transfer budget required')
        size = _futrend_cash_plan_raw_transfer_size_db(conn, plan_sha256)
        if size > budget['maximum'] - budget['bytes']:
            raise ValueError('combined immutable SQL payload exceeds snapshot budget')
        budget['bytes'] += size
    # CASE protects even against an older/foreign table without CHECK constraints.
    rows = conn.execute('''SELECT
        CASE WHEN length(CAST(header_json AS BLOB))<=16384 THEN header_json END,
        CASE WHEN length(CAST(source_facts_json AS BLOB))<=8388608 THEN source_facts_json END,
        fragment_count,payment_count,plan_bytes
        FROM futrend_cash_batch_plans_v1 WHERE plan_sha256=? LIMIT 2''',
        (plan_sha256,)).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous batch identity')
    header_raw, sources_raw, fragment_count, payment_count, plan_bytes = tuple(rows[0])
    fragments = conn.execute('''SELECT ordinal,consumer_id,
        CASE WHEN length(CAST(fragment_json AS BLOB))<=16384 THEN fragment_json END
        FROM futrend_cash_batch_fragments_v1 WHERE plan_sha256=? ORDER BY ordinal LIMIT 129''',
        (plan_sha256,)).fetchall()
    payments = conn.execute('''SELECT ordinal,event_id,
        CASE WHEN length(CAST(payment_json AS BLOB))<=2048 THEN payment_json END
        FROM futrend_cash_batch_payments_v1 WHERE plan_sha256=? ORDER BY ordinal LIMIT 501''',
        (plan_sha256,)).fetchall()
    return dict(header=tuple(rows[0]), fragments=[tuple(x) for x in fragments],
        payments=[tuple(x) for x in payments])


def _validate_futrend_cash_batch_plan_raw_db(plan_sha256, snapshot):
    """Validate the exact bounded rows read by the original actual SQL reader."""
    from trading.futrend_cash_batch_plan import (hash_text, canonical, digest,
        validate_plan, MAX_HEADER_BYTES, MAX_FRAGMENT_BYTES, MAX_PAYMENT_BYTES)
    hash_text(plan_sha256)
    if snapshot is None:
        return None
    if type(snapshot) is not dict or set(snapshot) != {'header','fragments','payments'}:
        raise ValueError('closed original batch snapshot required')
    header_raw, sources_raw, fragment_count, payment_count, plan_bytes = snapshot['header']
    fragments, payments = snapshot['fragments'], snapshot['payments']
    if (type(fragment_count) is not int or type(payment_count) is not int
            or len(fragments) != fragment_count or len(payments) != payment_count):
        raise ValueError('stored batch row counts differ')
    def items(rows, identity, limit):
        result = []
        for expected, row in enumerate(rows):
            ordinal, key, raw = tuple(row)
            item = _batch_plan_json_db(raw, limit)
            if type(ordinal) is not int or ordinal != expected or item.get(identity) != key:
                raise ValueError('stored batch order/identity differs')
            result.append(item)
        return result
    plan = validate_plan(dict(header=_batch_plan_json_db(header_raw, MAX_HEADER_BYTES),
        fragments=items(fragments, 'consumer_id', MAX_FRAGMENT_BYTES),
        payments=items(payments, 'event_id', MAX_PAYMENT_BYTES),
        source_facts=_batch_plan_json_db(sources_raw, 8 * 1024 * 1024)))
    if (digest(plan) != plan_sha256 or type(plan_bytes) is not int
            or len(canonical(plan)) != plan_bytes):
        raise ValueError('stored batch content digest/bytes differ')
    return plan



def _read_futrend_cash_batch_plan_rows_db(conn, plan_sha256):
    return _validate_futrend_cash_batch_plan_raw_db(plan_sha256,
        _read_futrend_cash_batch_plan_raw_db(conn, plan_sha256))


def _read_futrend_batch_prefixes_raw_db(conn, header):
    """Read the actual bounded trade and event prefixes in one SQL snapshot."""
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, digest
    if not conn.in_transaction:
        raise ValueError('actual prefix transaction required')
    columns = ('id',) + TRADE_FIELDS
    # Keep evidence and scalar payloads bounded before transferring them to Python.
    lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in columns)
    projections = ','.join(f'CASE WHEN ({lengths})<=16384 THEN {key} END' for key in columns)
    rows = conn.execute(f'''SELECT {projections} FROM trades
        WHERE entry_id=? ORDER BY id LIMIT 129''', (header['entry_id'],)).fetchall()
    booking_rows = [tuple(x) for x in rows]
    event_columns = ('committed_record_id', 'scope_sha256', 'venue', 'position_id', 'event_id',
        'entry_id', 'symbol', 'position_type', 'settle_time_ms', 'signed_cost_decimal',
        'native_payment_sha256', 'canonical_payload_sha256', 'policy_id', 'disposition',
        'allocation_consumer_id', 'trade_id', 'batch_sha256', 'source_facts_sha256',
        'activity_facts_sha256', 'observation_lower_ms', 'observation_upper_ms')
    lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in event_columns)
    projections = ','.join(f'CASE WHEN ({lengths})<=4096 THEN {key} END' for key in event_columns)
    scope_sha256 = digest(header['scope'])
    rows = conn.execute(f'''SELECT {projections} FROM futrend_position_cash_events_v1
        WHERE (scope_sha256=? AND venue=? AND position_id=?) OR entry_id=?
        ORDER BY committed_record_id LIMIT 501''',
        (scope_sha256, header['scope']['venue'], header['position_id'], header['entry_id'])).fetchall()
    return dict(bookings=booking_rows, events=[tuple(x) for x in rows])


def _validate_futrend_batch_prefixes_raw_db(header, snapshot):
    """Validate original prefixes from the exact bounded actual SQL rows."""
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, canonical, digest
    if type(snapshot) is not dict or set(snapshot) != {'bookings','events'}:
        raise ValueError('closed actual prefix snapshot required')
    if len(snapshot['events']) > 500:
        raise ValueError('actual payment prefix exceeds current native collector cap')
    return _validate_futrend_batch_prefix_pages_data(header, snapshot['bookings'],
        (snapshot['events'][start:start+128] for start in range(0,len(snapshot['events']),128)))


def _validate_futrend_batch_prefix_pages_data(header, booking_rows, event_pages, *, expected_events=None):
    """Original row invariants with exact incremental canonical-array hashing.

    A page bounds transport only. Every actual row is validated, in SQL order;
    an expected inventory is compared item by item and must end at the same
    ordinal. This DATA helper neither selects a Source nor grants authority.
    """
    from hashlib import sha256
    from trading.futrend_cash_batch_plan import TRADE_FIELDS, canonical, digest
    from trading.futrend_cash_event_schema import validate_event_record
    if expected_events is not None and type(expected_events) is not list:
        raise ValueError('actual ordered original event inventory required')
    columns = ('id',) + TRADE_FIELDS
    rows = booking_rows
    if len(rows) > 128:
        raise ValueError('actual booking prefix exceeds physical fragment cap')
    bookings = []
    for row in rows:
        item = dict(zip(columns, tuple(row)))
        if (type(item['id']) is not int or item['id'] <= 0
                or item['bot_name'] != 'FUTREND' or item['symbol'] != header['symbol']
                or item['entry_id'] != header['entry_id'] or item['buy_time'] != header['buy_time']
                or item['position_type'] != 'LONG' or type(item['is_sim']) is not int or item['is_sim'] != 0
                or type(item['is_futures']) is not int or item['is_futures'] != 1):
            raise ValueError('actual booking prefix scope/size differs')
        # The assigned SQL id is already validated separately above.
        # Preserve the original producer cap on its exact 37 payload fields.
        canonical({key: item[key] for key in TRADE_FIELDS}, 16384)
        bookings.append(item)
    event_columns = ('committed_record_id', 'scope_sha256', 'venue', 'position_id', 'event_id',
        'entry_id', 'symbol', 'position_type', 'settle_time_ms', 'signed_cost_decimal',
        'native_payment_sha256', 'canonical_payload_sha256', 'policy_id', 'disposition',
        'allocation_consumer_id', 'trade_id', 'batch_sha256', 'source_facts_sha256',
        'activity_facts_sha256', 'observation_lower_ms', 'observation_upper_ms')
    scope_sha256 = digest(header['scope'])
    events = [] if expected_events is None else expected_events
    event_digest=sha256();event_digest.update(b'[');ordinal=0;previous=0
    for page in event_pages:
        if type(page) not in (list,tuple) or len(page)>128:
            raise ValueError('bounded actual event prefix page required')
        for row in page:
            if type(row) not in (tuple,list) or len(row)!=len(event_columns):
                raise ValueError('actual event prefix row shape differs')
            item = dict(zip(event_columns, row))
            if (type(item['committed_record_id']) is not int or item['committed_record_id'] <= previous
                    or item['scope_sha256'] != scope_sha256 or item['venue'] != header['scope']['venue']
                    or item['position_id'] != header['position_id'] or item['entry_id'] != header['entry_id']
                    or item['symbol'] != header['symbol'] or item['position_type'] != 'LONG'):
                raise ValueError('actual event prefix scope/order differs')
            validate_event_record(item)
            encoded=canonical(item,4096)
            if expected_events is not None:
                if ordinal>=len(expected_events) or encoded!=canonical(expected_events[ordinal],4096):
                    raise ValueError('actual complete ordered legacy event prefix changed')
            else:events.append(item)
            if ordinal:event_digest.update(b',')
            event_digest.update(encoded);ordinal+=1;previous=item['committed_record_id']
    if expected_events is not None and ordinal!=len(expected_events):
        raise ValueError('actual complete ordered legacy event prefix shortened')
    event_digest.update(b']')
    return dict(bookings=bookings, events=events,
        bookings_sha256=digest(bookings), events_sha256=event_digest.hexdigest())



def _read_futrend_batch_prefixes_db(conn, header):
    return _validate_futrend_batch_prefixes_raw_db(header,
        _read_futrend_batch_prefixes_raw_db(conn, header))


def _read_futrend_cash_descriptor_raw_db(conn, batch_sha256, *, budget=None, plan_cache=None):
    """Read actual bounded descriptor, membership and immutable plan rows in one transaction."""
    from trading.futrend_cash_batch_plan import hash_text, digest
    hash_text(batch_sha256)
    if not conn.in_transaction:
        raise ValueError('actual descriptor and plan require one SQL snapshot')
    if plan_cache is not None and type(plan_cache) is not dict:
        raise ValueError('snapshot-local original plan cache required')
    def actual_plan(key):
        hash_text(key)
        if plan_cache is None:
            return _read_futrend_cash_batch_plan_raw_db(conn,key,budget=budget)
        if key not in plan_cache:
            plan_cache[key] = _read_futrend_cash_batch_plan_raw_db(conn,key,budget=budget)
        return plan_cache[key]
    if budget is not None:
        if (type(budget) is not dict or set(budget) != {'bytes','maximum'}
                or type(budget['bytes']) is not int or type(budget['maximum']) is not int
                or not 0 <= budget['bytes'] <= budget['maximum'] <= 16777216):
            raise ValueError('bounded actual SQL transfer budget required')
        meta = conn.execute("""SELECT typeof(descriptor_json),length(CAST(descriptor_json AS BLOB))
            FROM futrend_cash_batch_descriptors_v1 WHERE batch_sha256=? LIMIT 2""", (batch_sha256,)).fetchall()
        if len(meta) != 1 or meta[0][0] != 'text' or type(meta[0][1]) is not int or not 0 < meta[0][1] <= 16384:
            raise ValueError('one bounded original descriptor required')
        amount = meta[0][1] + 256
        if amount > budget['maximum'] - budget['bytes']:
            raise ValueError('combined immutable SQL payload exceeds snapshot budget')
        budget['bytes'] += amount
    rows = conn.execute("""SELECT CASE WHEN typeof(plan_sha256)='text' AND length(CAST(plan_sha256 AS BLOB))=64 THEN plan_sha256 END,
        CASE WHEN length(CAST(descriptor_json AS BLOB))<=16384 THEN descriptor_json END
        FROM futrend_cash_batch_descriptors_v1 WHERE batch_sha256=? LIMIT 2""", (batch_sha256,)).fetchall()
    if len(rows) != 1:
        raise ValueError('actual original batch descriptor absent/ambiguous')
    plan_key, raw = tuple(rows[0])
    hash_text(plan_key)
    snapshot = actual_plan(plan_key)
    if snapshot is None:
        raise ValueError('actual original source plan absent')
    # This bounded parse only selects exact source rows; it grants no validity.
    h = _batch_plan_json_db(snapshot['header'][0], 16384)
    slot = (digest(h['scope']), h['entry_id'], h['position_id'], h['physical_revision'], h['base_carrier_revision'])
    selection = conn.execute("""SELECT CASE WHEN typeof(physical_set_sha256)='text' AND length(CAST(physical_set_sha256 AS BLOB))=64 THEN physical_set_sha256 END,
        CASE WHEN typeof(plan_sha256)='text' AND length(CAST(plan_sha256 AS BLOB))=64 THEN plan_sha256 END FROM futrend_cash_batch_selection_v1
        WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=?
        AND base_carrier_revision=? LIMIT 2""",slot).fetchall()
    replacements = []
    selected_raw = replacement_raw = None
    if len(selection) == 1:
        selected_key = selection[0][1]
        hash_text(selection[0][0]); hash_text(selected_key)
        replacements = conn.execute("""SELECT CASE WHEN typeof(new_plan_sha256)='text' AND length(CAST(new_plan_sha256 AS BLOB))=64 THEN new_plan_sha256 END,
            CASE WHEN typeof(scope_sha256)='text' AND length(CAST(scope_sha256 AS BLOB))=64 THEN scope_sha256 END,
            CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB))<=256 THEN entry_id END,
            CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB))<=20 THEN position_id END,
            CASE WHEN typeof(physical_revision)='integer' THEN physical_revision END,
            CASE WHEN typeof(base_carrier_revision)='integer' THEN base_carrier_revision END,
            CASE WHEN typeof(physical_set_sha256)='text' AND length(CAST(physical_set_sha256 AS BLOB))=64 THEN physical_set_sha256 END
            FROM futrend_cash_orphan_replacements_v1 WHERE old_plan_sha256=? LIMIT 2""", (selected_key,)).fetchall()
        if len(replacements) == 1:
            hash_text(replacements[0][0])
            selected_raw = actual_plan(selected_key)
            replacement_raw = actual_plan(replacements[0][0])
    return dict(plan_key=plan_key, descriptor=raw, plan=snapshot, selection=[tuple(x) for x in selection],
        replacements=[tuple(x) for x in replacements], selected=selected_raw, replacement=replacement_raw)


def _validate_futrend_cash_descriptor_raw_db(batch_sha256, snapshot, *, plan_cache=None):
    """Original descriptor and orphan-membership validation over actual retained DATA."""
    from trading.futrend_cash_batch_plan import hash_text, batch_descriptor
    hash_text(batch_sha256)
    if type(snapshot) is not dict or set(snapshot) != {'plan_key','descriptor','plan','selection','replacements','selected','replacement'}:
        raise ValueError('closed actual descriptor snapshot required')
    if plan_cache is not None and type(plan_cache) is not dict:
        raise ValueError('snapshot-local validated plan cache required')
    def validated_plan(key, raw):
        if plan_cache is None:
            return _validate_futrend_cash_batch_plan_raw_db(key, raw)
        if key in plan_cache:
            if plan_cache[key][0] is not raw:
                raise ValueError('same-snapshot original plan DATA identity differs')
            return plan_cache[key][1]
        result = _validate_futrend_cash_batch_plan_raw_db(key, raw)
        plan_cache[key] = (raw, result)
        return result
    key = snapshot['plan_key']
    plan = validated_plan(key, snapshot['plan'])
    selection = snapshot['selection']
    replacements = snapshot['replacements']
    old = new = None
    if replacements:
        if len(selection) != 1:
            raise ValueError('actual original selection slot is missing or conflicting')
        if len(replacements) > 1:
            raise ValueError('ambiguous orphan replacement')
        selected_key = selection[0][1]
        replacement_key = hash_text(replacements[0][0])
        old = validated_plan(selected_key, snapshot['selected'])
        new = validated_plan(replacement_key, snapshot['replacement'])
    elif snapshot['selected'] is not None or snapshot['replacement'] is not None:
        raise ValueError('unexpected orphan snapshots without replacement')
    descriptor = _validate_futrend_cash_descriptor_parts_data(
        batch_sha256, key, snapshot['descriptor'], batch_descriptor(plan), plan['header'], selection, replacements,
        None if old is None else old['header'], None if new is None else new['header'])
    return descriptor, plan


def _validate_futrend_cash_descriptor_parts_data(batch_sha256, key, descriptor_raw, original_descriptor, header,
        selection, replacements, old_header, new_header):
    """Original descriptor/slot DATA validator shared with paged validation.

    Validated plan DATA here grants no source or cash authority. A caller must
    bind these parts to actual SQL pages and the original plan validator.
    """
    from trading.futrend_cash_batch_plan import hash_text, canonical, digest
    hash_text(batch_sha256); hash_text(key)
    descriptor = _batch_plan_json_db(descriptor_raw, 16384)
    if descriptor.get('batch_sha256') != batch_sha256 or canonical(descriptor) != canonical(original_descriptor):
        raise ValueError('persisted original descriptor differs from its complete plan')
    h = header
    if len(selection) != 1 or selection[0][0] != h['physical_set_sha256']:
        raise ValueError('actual original selection slot is missing or conflicting')
    selected_key = selection[0][1]
    if len(replacements) > 1:
        raise ValueError('ambiguous orphan replacement')
    active_key = selected_key
    if replacements:
        replacement = replacements[0]
        slot = (digest(h['scope']), h['entry_id'], h['position_id'], h['physical_revision'], h['base_carrier_revision'])
        if tuple(replacement[1:]) != (*slot, h['physical_set_sha256']):
            raise ValueError('orphan replacement does not bind its exact original slot')
        active_key = hash_text(replacement[0])
        def source_slot(header):
            return (digest(header['scope']), header['entry_id'], header['position_id'],
                header['physical_revision'], header['base_carrier_revision'])
        if (old_header is None or new_header is None or old_header['schema'] != 1 or new_header['schema'] != 2
                or source_slot(old_header) != source_slot(new_header)
                or old_header['physical_set_sha256'] != new_header['physical_set_sha256']):
            raise ValueError('replacement must retain one exact schema1/schema2 physical slot')
    elif old_header is not None or new_header is not None:
        raise ValueError('unexpected orphan snapshots without replacement')
    if key not in (selected_key, active_key):
        raise ValueError('plan is not an immutable member of the selected slot')
    return descriptor


def _read_futrend_cash_descriptor_plan_db(conn, batch_sha256):
    return _validate_futrend_cash_descriptor_raw_db(batch_sha256,
        _read_futrend_cash_descriptor_raw_db(conn, batch_sha256))


def _guard_futrend_batch_plan_db(conn, plan, *, runtime_scope, expected_claim_revision,
        expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256,
        expected_events_sha256):
    from trading.futrend_cash_batch_plan import (FIELD, canonical, digest,
        hash_text, integer, physical_set_sha256)
    # This concrete import intentionally fails until the separately reviewed
    # physical carrier validator is integrated. No fallback/shadow validator.
    from trading.futures_physical_close_pending import validate_physical_pending
    from trading.original_position_identity import normalize_entry_position_identity
    from datetime import datetime, timezone
    if not conn.in_transaction:
        raise ValueError('claim and both prefix predicates require one transaction')
    integer(expected_claim_revision, 1)
    for expected in (expected_claim_sha256, expected_carrier_sha256,
            expected_bookings_sha256, expected_events_sha256):
        hash_text(expected)
    h = plan['header']
    # Actual fresh worker/host runtime scope is a separate argument. Source
    # closure must bind this operand; SQL/header cannot manufacture it.
    if runtime_scope != h['scope']:
        raise ValueError('actual runtime scope differs from persisted plan')
    columns = ('bot_name', 'symbol', 'buy_price', 'buy_time', 'amount', 'invested_usdt',
        'position_type', 'leverage', 'state', 'rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct',
        'btc_trend', 'fear_greed', 'extra_json', 'opened_at')
    # Include other active futures owners/aliases: exactly one physical claim.
    rows = conn.execute('''SELECT bot_name,symbol,buy_price,buy_time,amount,invested_usdt,
        position_type,leverage,state,rsi_15m,rsi_1h,rsi_4h,change_pct,btc_trend,fear_greed,
        CASE WHEN length(CAST(extra_json AS BLOB))<=65536 THEN extra_json END,opened_at
        FROM bot_open_positions WHERE UPPER(TRIM(COALESCE(state,''))) NOT IN ('CLOSED','FLAT')
        AND UPPER(TRIM(COALESCE(position_type,'SPOT'))) <> 'SPOT'
        AND (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!'
            OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') LIMIT 2''',
        _literal_symbol_match_params(_base_symbol(h['symbol']))).fetchall()
    if len(rows) != 1:
        raise ValueError('missing/conflicting actual claim')
    claim = dict(zip(columns, tuple(rows[0])))
    extra = _strict_claim_extra_object(claim['extra_json'])
    if (claim['bot_name'] != 'FUTREND' or claim['symbol'] != h['symbol']
            or claim['state'] != 'OPEN'
            or claim['position_type'] != 'LONG' or claim['buy_time'] != h['buy_time']
            or extra is None or extra.get('entry_id') != h['entry_id']
            or extra.get('claim_registry_pending', False) is not False
            or extra.get('claim_conflict', False) is not False
            or extra.get('claim_release_pending', False) is not False):
        raise ValueError('claim generation/scope/pending differs')
    claim['extra_json'] = extra
    canonical(claim, 128 * 1024)
    if digest(claim) != expected_claim_sha256:
        raise ValueError('claim CAS predicate failed')
    row = dict(extra, buy=claim['buy_price'], buy_price=claim['buy_price'],
        buy_time=claim['buy_time'], position_type=claim['position_type'],
        amount=claim['amount'], invested_usdt=claim['invested_usdt'], leverage=claim['leverage'])
    carrier = validate_physical_pending(extra.get(FIELD), row=row,
        bot_name='FUTREND', mode_is_sim=False, symbol=h['symbol'], runtime_scope=runtime_scope)
    if (carrier['revision'] != expected_claim_revision or digest(carrier) != expected_carrier_sha256
            or carrier['physical_revision'] != h['physical_revision']
            or physical_set_sha256(carrier) != h['physical_set_sha256']
            or carrier['scope'] != h['scope']):
        raise ValueError('carrier CAS/physical predicate failed')
    actual_fragments = {f['consumer_id']: f for f in carrier['fragments']}
    if set(actual_fragments) != {f['consumer_id'] for f in plan['fragments']}:
        raise ValueError('batch must bind every actual physical fragment')
    for fragment in plan['fragments']:
        actual = actual_fragments[fragment['consumer_id']]
        for key in ('kind', 'client_id', 'order_id', 'requested_contracts', 'cumulative_filled_contracts',
                'closed_contracts', 'observed_remaining_contracts', 'reporting_snapshot', 'reporting_origin', 'native_fill_ms',
                'execution_price', 'execution_fee_usdt', 'execution_evidence_sha256', 'accounting_basis'):
            if canonical(fragment[key]) != canonical(actual[key]):
                raise ValueError('frozen batch operand differs from actual physical checkpoint')
        if fragment['trade_operands']['sell_time'] != actual['observed_close_time']:
            raise ValueError('frozen original close observation differs')
    identity = normalize_entry_position_identity(extra.get('entry_position_identity_v1'),
        entry_id=h['entry_id'], symbol=h['symbol'] + '/USDT:USDT', contract_size=h['contract_size'])
    if identity['identity_sha256'] != h['entry_identity_sha256'] or identity['position_id'] != h['position_id']:
        raise ValueError('original PID binding differs')
    for fragment in plan['fragments']:
        if utc_to_local_date_str(fragment['trade_operands']['sell_time']) != fragment['economic_day']:
            raise ValueError('fragment economic-day policy differs')
    for event in plan['payments']:
        stamp = datetime.fromtimestamp(event['settle_time_ms'] / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
        if utc_to_local_date_str(stamp) != event['economic_day']:
            raise ValueError('settlement economic-day policy differs')
    prefixes = _read_futrend_batch_prefixes_db(conn, h)
    if (prefixes['bookings_sha256'] != expected_bookings_sha256
            or prefixes['events_sha256'] != expected_events_sha256):
        raise ValueError('actual trade/event prefix CAS predicate failed')
    from trading.futrend_cash_batch_plan import durable_ref, batch_descriptor
    batch = carrier.get('batch')
    if batch is not None and batch.get('durable_ref') != durable_ref(plan):
        raise ValueError('actual carrier selected another immutable plan')
    if batch is None:
        if h['base_carrier_revision'] != carrier['revision']:
            raise ValueError('new/orphan plan must use the unchanged actual cash revision slot')
    elif (h['base_carrier_revision'] > carrier['revision']
            or canonical(dict(batch, commit_ready=None)) != canonical(batch_descriptor(plan))):
        raise ValueError('actual batch differs from the immutable selected source plan')
    for fragment in plan['fragments']:
        if fragment['committed_at_plan_start'] and actual_fragments[fragment['consumer_id']]['cash_state'] != 'BOOKED':
            raise ValueError('new plan requires real previously acknowledged physical bookings')
    _validate_futrend_batch_actual_prefix_db(conn, plan, prefixes, batch=batch)
    return prefixes


def _validate_futrend_batch_actual_prefix_db(conn, plan, prefixes, *, batch):
    """Every retained prefix row must be an actual immutable member of this plan.

    Mixed historical schema2 conversion is deliberately unsupported. No event
    allocation is inferred from a cumulative historical funding amount.
    """
    from trading.futrend_cash_batch_plan import canonical, digest, hash_text, integer, TRADE_FIELDS
    from trading.position_cash_evidence import bind_position_cash_batch_evidence
    initial_trades = [row for row in prefixes['bookings'] if any(
        f['order_id'] == row['exchange_order_id'] and f['committed_at_plan_start'] for f in plan['fragments'])]
    initial_events = [row for row in prefixes['events'] if any(
        p['event_id'] == row['event_id'] and p['committed_at_plan_start'] for p in plan['payments'])]
    if (len(initial_trades) != sum(f['committed_at_plan_start'] for f in plan['fragments'])
            or len(initial_events) != sum(p['committed_at_plan_start'] for p in plan['payments'])
            or digest(initial_trades) != plan['header']['initial_bookings_sha256']
            or digest(initial_events) != plan['header']['initial_events_sha256']):
        raise ValueError('initial membership flags are not the exact actual committed SQL prefix')
    if batch is None and (len(initial_trades) != len(prefixes['bookings'])
            or len(initial_events) != len(prefixes['events'])):
        raise ValueError('unselected new plan cannot invent later committed prefix members')
    fragments = {f['order_id']: f for f in plan['fragments']}
    trades_by_consumer, seen_orders = {}, set()
    for trade in prefixes['bookings']:
        order = trade['exchange_order_id']
        if order not in fragments or order in seen_orders:
            raise ValueError('foreign/duplicate actual trade in batch prefix')
        seen_orders.add(order)
        fragment = fragments[order]
        operands = fragment['trade_operands']
        if canonical({key: trade[key] for key in operands}) != canonical(operands):
            raise ValueError('actual trade payload differs from immutable planned operands')
        evidence = _batch_plan_json_db(trade['funding_evidence_json'], 8192)
        if type(evidence.get('schema_version')) is not int or evidence['schema_version'] != 3:
            raise ValueError('historical schema2 prefix requires separate evidenced bridge')
        # Closed schema3 meaning remains the separately reviewed real validator,
        # never schema_version-only qualification or an injected callback.
        from trading.position_cash_evidence import validate_position_cash_batch_evidence
        validate_position_cash_batch_evidence(evidence)
        validate_futrend_normalized_trade_payload({key: trade[key] for key in TRADE_FIELDS})
        original_descriptor, original_plan = _read_futrend_cash_descriptor_plan_db(
            conn, evidence['batch']['batch_sha256'])
        for key in ('scope', 'entry_id', 'position_id', 'entry_identity_sha256', 'symbol',
                'position_type', 'buy_time', 'original_contracts', 'contract_size'):
            if original_plan['header'][key] != plan['header'][key]:
                raise ValueError('original booked source plan belongs to another generation')
        if (not fragment['committed_at_plan_start'] and digest(original_plan) != digest(plan)):
            raise ValueError('later booking cannot be borrowed from another plan')
        bind_position_cash_batch_evidence(evidence, plan=original_plan,
            batch_sha256=original_descriptor['batch_sha256'],
            actual_bookings=prefixes['bookings'], actual_events=prefixes['events'])
        trades_by_consumer[fragment['consumer_id']] = trade['id']
    payments = {p['event_id']: p for p in plan['payments']}
    seen_events = set()
    for event in prefixes['events']:
        identity = event['event_id']
        if identity not in payments or identity in seen_events:
            raise ValueError('actual event is absent/duplicated in full immutable inventory')
        seen_events.add(identity)
        payment = payments[identity]
        for key in ('settle_time_ms', 'signed_cost_decimal', 'native_payment_sha256',
                'disposition', 'allocation_consumer_id'):
            if event[key] != payment[key]:
                raise ValueError('actual event differs from immutable payment disposition')
        if payment['disposition'] == 'trade_allocation':
            consumer = payment['allocation_consumer_id']
            if consumer not in trades_by_consumer or event['trade_id'] != trades_by_consumer[consumer]:
                raise ValueError('actual allocation lacks its real linked trade')
        elif event['trade_id'] is not None:
            raise ValueError('standalone settlement cannot have a fictional trade')
        original_descriptor, original_plan = _read_futrend_cash_descriptor_plan_db(conn, event['batch_sha256'])
        for key in ('scope', 'entry_id', 'position_id', 'entry_identity_sha256', 'symbol',
                'position_type', 'buy_time', 'original_contracts', 'contract_size'):
            if original_plan['header'][key] != plan['header'][key]:
                raise ValueError('original event source plan belongs to another generation')
        if not payment['committed_at_plan_start'] and digest(original_plan) != digest(plan):
            raise ValueError('later event cannot be borrowed from another plan')
        old_payments = [p for p in original_plan['payments'] if p['event_id'] == identity]
        if len(old_payments) != 1 or any(old_payments[0][key] != payment[key] for key in (
                'settle_time_ms', 'signed_cost_decimal', 'native_payment_sha256',
                'disposition', 'allocation_consumer_id', 'economic_day')):
            raise ValueError('committed event changed its original immutable payment disposition')
        # Exact economic body from the agreed V3 contract. No receipt/witness
        # or availability field is inferred from retained SQL.
        payload_fields = ('scope_sha256', 'venue', 'position_id', 'event_id', 'entry_id',
            'symbol', 'position_type', 'settle_time_ms', 'signed_cost_decimal',
            'native_payment_sha256', 'policy_id', 'disposition', 'allocation_consumer_id',
            'batch_sha256', 'source_facts_sha256', 'activity_facts_sha256',
            'observation_lower_ms', 'observation_upper_ms')
        payload = {key: event[key] for key in payload_fields}
        if digest(payload) != hash_text(event['canonical_payload_sha256']):
            raise ValueError('actual immutable event economic payload digest differs')
        h = original_plan['header']
        w = h['source_windows']
        if (event['policy_id'] != h['policy_id'] or event['batch_sha256'] != original_descriptor['batch_sha256']
                or event['source_facts_sha256'] != h['funding_facts_sha256']
                or event['activity_facts_sha256'] != h['activity_facts_sha256']
                or event['observation_lower_ms'] != w['observation_lower_ms']
                or event['observation_upper_ms'] != w['observation_upper_ms']):
            raise ValueError('actual event policy/source/observation/batch differs')
        integer(event['committed_record_id'], 1)
    # A real committed trade requires all its payment reservations, atomically.
    for payment in payments.values():
        if (payment['allocation_consumer_id'] in trades_by_consumer
                and payment['event_id'] not in seen_events):
            raise ValueError('real booked trade is missing a required allocation event')


def _select_futrend_cash_batch_plan_db(conn, plan, *, inserting):
    """First selection wins for the actual physical/cash base revision slot."""
    from trading.futrend_cash_batch_plan import digest
    h, key = plan['header'], digest(plan)
    subject = (digest(h['scope']), h['entry_id'], h['position_id'], h['physical_revision'],
        h['base_carrier_revision'])
    if inserting:
        conn.execute('''INSERT OR IGNORE INTO futrend_cash_batch_selection_v1
            (scope_sha256,entry_id,position_id,physical_revision,base_carrier_revision,physical_set_sha256,plan_sha256)
            VALUES (?,?,?,?,?,?,?)''', (*subject, h['physical_set_sha256'], key))
    rows = conn.execute('''SELECT physical_set_sha256,plan_sha256
        FROM futrend_cash_batch_selection_v1
        WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=?
        AND base_carrier_revision=? LIMIT 2''',
        subject).fetchall()
    from core.futrend_cash_orphan_sql import assert_open_selection_membership
    assert_open_selection_membership(conn, plan, rows)


def _persist_futrend_cash_plan_rows_db(conn, plan):
    """Single original bounded row writer shared by selection and orphan CAS."""
    from trading.futrend_cash_batch_plan import validate_plan, digest, canonical, batch_descriptor
    if not conn.in_transaction:
        raise ValueError('actual plan row writer transaction required')
    plan = validate_plan(plan)
    key = digest(plan)
    prefixes = _read_futrend_batch_prefixes_db(conn, plan['header'])
    existing = _read_futrend_cash_batch_plan_rows_db(conn, key)
    inserted = existing is None
    if inserted:
        if (plan['header']['initial_bookings_sha256'] != prefixes['bookings_sha256']
                or plan['header']['initial_events_sha256'] != prefixes['events_sha256']):
            raise ValueError('new plan must bind the real initial SQL prefix')
        conn.execute('''INSERT INTO futrend_cash_batch_plans_v1
            (plan_sha256,header_json,source_facts_json,fragment_count,payment_count,plan_bytes)
            VALUES (?,?,?,?,?,?)''',
            (key, canonical(plan['header']).decode('utf8'), canonical(plan['source_facts']).decode('utf8'), len(plan['fragments']),
                len(plan['payments']), len(canonical(plan))))
        for ordinal, fragment in enumerate(plan['fragments']):
            conn.execute('''INSERT INTO futrend_cash_batch_fragments_v1
                (plan_sha256,ordinal,consumer_id,fragment_json) VALUES (?,?,?,?)''',
                (key, ordinal, fragment['consumer_id'], canonical(fragment).decode('utf8')))
        for ordinal, payment in enumerate(plan['payments']):
            conn.execute('''INSERT INTO futrend_cash_batch_payments_v1
                (plan_sha256,ordinal,event_id,payment_json) VALUES (?,?,?,?)''',
                (key, ordinal, payment['event_id'], canonical(payment).decode('utf8')))
    descriptor = batch_descriptor(plan)
    conn.execute('''INSERT OR IGNORE INTO futrend_cash_batch_descriptors_v1
        (batch_sha256,plan_sha256,descriptor_json) VALUES (?,?,?)''',
        (descriptor['batch_sha256'], key, canonical(descriptor, 16384).decode('utf8')))
    return descriptor, inserted


def insert_futrend_cash_batch_plan_db(plan, *, runtime_scope, expected_claim_revision,
        expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256,
        expected_events_sha256):
    """Persist DATA atomically before A. No commit-availability is returned.

    Claim predicates are actual reads under BEGIN IMMEDIATE, not a caller's
    boolean. We do NOT rewrite the claim mirror separately from TradeState.
    The live worker must separately prove its actual runtime/source ownership.
    """
    from trading.futrend_cash_batch_plan import validate_plan, digest, canonical, batch_descriptor
    plan = validate_plan(plan)
    if plan['header']['schema'] != 2:
        raise ValueError('new immutable plan insertion requires explicit ActivityV2')
    key = digest(plan)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('batch plan writer refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN IMMEDIATE')
        prefixes = _guard_futrend_batch_plan_db(conn, plan,
            runtime_scope=runtime_scope,
            expected_claim_revision=expected_claim_revision,
            expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256)
        descriptor, inserted = _persist_futrend_cash_plan_rows_db(conn, plan)
        _select_futrend_cash_batch_plan_db(conn, plan, inserting=True)
        actual_descriptor, actual_plan = _read_futrend_cash_descriptor_plan_db(conn, descriptor['batch_sha256'])
        if canonical(actual_descriptor) != canonical(descriptor) or canonical(actual_plan) != canonical(plan):
            raise ValueError('original descriptor/plan readback differs')
        if canonical(_read_futrend_cash_batch_plan_rows_db(conn, key)) != canonical(plan):
            raise ValueError('exact persisted batch replay/readback differs')
        if not conn.in_transaction:
            raise ValueError('batch plan transaction disappeared')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('batch-plan transaction remains active after commit')
        return dict(plan_sha256=key, inserted=inserted, plan=plan, batch_descriptor=descriptor, **prefixes)
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'immutable FUTREND cash batch plan')
        raise


def read_futrend_cash_batch_plan_db(plan_sha256, *, runtime_scope, expected_claim_revision,
        expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256,
        expected_events_sha256):
    """One current retained SQL snapshot, never a reminted old ACK or authority."""
    from trading.futrend_cash_batch_plan import batch_descriptor
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('batch plan reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        plan = _read_futrend_cash_batch_plan_rows_db(conn, plan_sha256)
        if plan is None:
            raise ValueError('required durable batch plan absent')
        prefixes = _guard_futrend_batch_plan_db(conn, plan,
            runtime_scope=runtime_scope,
            expected_claim_revision=expected_claim_revision,
            expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256)
        _select_futrend_cash_batch_plan_db(conn, plan, inserting=False)
        descriptor, _ = _read_futrend_cash_descriptor_plan_db(conn, batch_descriptor(plan)['batch_sha256'])
        conn.commit()
        if conn.in_transaction:
            raise ValueError('batch-plan snapshot remains active after commit')
        return dict(plan_sha256=plan_sha256, plan=plan, batch_descriptor=descriptor, **prefixes)
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'retained FUTREND cash batch plan read')
        raise


def read_selected_futrend_cash_batch_plan_db(*, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256):
    """Recover a real orphan plan selection before any new exchange collection.

    None means this exact actual claim/physical/cash slot has no selection.
    Conflicts and missing/corrupt selected records raise instead. No old ACK is
    inferred from an immutable plan INSERT or from this later snapshot read.
    """
    from trading.futrend_cash_batch_plan import (digest, hash_text, canonical,
        physical_set_sha256, batch_descriptor)
    from trading.original_position_identity import normalize_entry_position_identity
    for expected in (expected_claim_sha256, expected_carrier_sha256,
            expected_bookings_sha256, expected_events_sha256):
        hash_text(expected)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('selected-plan reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        row, carrier = actual['row'], actual['carrier']
        if (actual['claim_sha256'] != expected_claim_sha256
                or digest(carrier) != expected_carrier_sha256):
            raise ValueError('selected-plan actual claim/carrier CAS differs')
        if carrier['batch'] is not None:
            raise ValueError('selected-plan orphan reader requires an unadopted cash slot')
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
        prefix_header = dict(scope=runtime_scope, entry_id=carrier['entry_id'], symbol=symbol,
            position_id=identity['position_id'], buy_time=carrier['buy_time'])
        prefixes = _read_futrend_batch_prefixes_db(conn, prefix_header)
        if (prefixes['bookings_sha256'] != expected_bookings_sha256
                or prefixes['events_sha256'] != expected_events_sha256):
            raise ValueError('selected-plan actual trade/event prefix CAS differs')
        reference = row.get('futrend_cash_abort_fence_v1')
        if reference is not None:
            _verify_futrend_cash_abort_fence_reference_db(conn, reference,
                runtime_scope=runtime_scope, entry_id=carrier['entry_id'])
        selected = conn.execute('''SELECT physical_set_sha256,plan_sha256
            FROM futrend_cash_batch_selection_v1
            WHERE scope_sha256=? AND entry_id=? AND position_id=? AND physical_revision=?
            AND base_carrier_revision=? LIMIT 2''',
            (digest(runtime_scope), carrier['entry_id'], identity['position_id'],
                carrier['physical_revision'], carrier['revision'])).fetchall()
        result = None
        if selected:
            if len(selected) != 1 or selected[0][0] != physical_set_sha256(carrier):
                raise ValueError('selected physical/cash slot differs from actual carrier')
            key = hash_text(selected[0][1])
            original = _read_futrend_cash_batch_plan_rows_db(conn, key)
            if original is None:
                raise ValueError('selected original plan is absent')
            from core.futrend_cash_orphan_sql import active_open_plan_key
            key = active_open_plan_key(conn, original['header'], key)
            plan = _read_futrend_cash_batch_plan_rows_db(conn, key)
            if plan is None:
                raise ValueError('selected immutable plan record is absent')
            verified = _guard_futrend_batch_plan_db(conn, plan, runtime_scope=runtime_scope,
                expected_claim_revision=carrier['revision'], expected_claim_sha256=expected_claim_sha256,
                expected_carrier_sha256=expected_carrier_sha256,
                expected_bookings_sha256=expected_bookings_sha256,
                expected_events_sha256=expected_events_sha256)
            _select_futrend_cash_batch_plan_db(conn, plan, inserting=False)
            descriptor, retained = _read_futrend_cash_descriptor_plan_db(conn,
                batch_descriptor(plan)['batch_sha256'])
            if canonical(retained) != canonical(plan):
                raise ValueError('selected plan and actual descriptor differ')
            result = dict(plan_sha256=key, plan=plan, batch_descriptor=descriptor, **verified)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('selected-plan snapshot remains active after commit')
        return result
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual selected FUTREND cash plan snapshot')
        raise

"""B-only original database excerpt: actual atomic fence and retained readers.

No original trade/event writer or receipt authority is granted. Every future
cash writer must call the same fence guard in its own original write transaction.
Private plan source closure remains an independent caller obligation.
"""


def _create_futrend_cash_abort_fence_schema_db(conn):
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_cash_abort_fences_v1 (
        fence_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64
            AND scope_sha256 NOT GLOB '*[^0-9a-f]*'),
        entry_id TEXT NOT NULL CHECK(length(CAST(entry_id AS BLOB)) BETWEEN 1 AND 256),
        plan_sha256 TEXT NOT NULL CHECK(length(plan_sha256)=64
            AND plan_sha256 NOT GLOB '*[^0-9a-f]*'),
        consumer_id TEXT NOT NULL CHECK(length(CAST(consumer_id AS BLOB)) BETWEEN 1 AND 2048),
        payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64
            AND payload_sha256 NOT GLOB '*[^0-9a-f]*'),
        UNIQUE(scope_sha256,entry_id,plan_sha256,consumer_id,payload_sha256),
        FOREIGN KEY(plan_sha256) REFERENCES futrend_cash_batch_plans_v1(plan_sha256))''')
    for operation in ('UPDATE', 'DELETE'):
        conn.execute(f'''CREATE TRIGGER IF NOT EXISTS futrend_cash_abort_fence_no_{operation.lower()}
            BEFORE {operation} ON futrend_cash_abort_fences_v1
            BEGIN SELECT RAISE(ABORT,'immutable original cash abort fence'); END''')


def _verify_futrend_cash_abort_fence_reference_db(conn, reference, *, runtime_scope, entry_id):
    """Compare the seven-field DATA reference with the actual immutable SQL row.

    Call inside the original claim/write transaction; an absent schema or row
    fails closed. This proves only retained fence identity, never a trade ACK.
    """
    if type(reference) is dict and reference.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import verify_native_cash_abort_reference_db
        return verify_native_cash_abort_reference_db(conn,reference,runtime_scope=runtime_scope,entry_id=entry_id)
    from trading.futures_physical_close_pending import validate_abort_fence_reference
    from trading.futrend_cash_batch_plan import canonical, digest
    if not conn.in_transaction:
        raise ValueError('actual fence and claim require one SQL transaction')
    ref = validate_abort_fence_reference(reference, row={'entry_id': entry_id},
        bot_name='FUTREND', mode_is_sim=False, runtime_scope=runtime_scope)
    columns = ('fence_id', 'scope_sha256', 'entry_id', 'plan_sha256', 'consumer_id', 'payload_sha256')
    rows = conn.execute('''SELECT fence_id,scope_sha256,
        CASE WHEN length(CAST(entry_id AS BLOB))<=256 THEN entry_id END,
        plan_sha256,CASE WHEN length(CAST(consumer_id AS BLOB))<=2048 THEN consumer_id END,
        payload_sha256 FROM futrend_cash_abort_fences_v1 WHERE fence_id=? LIMIT 2''',
        (ref['fence_id'],)).fetchall()
    if len(rows) != 1:
        raise ValueError('actual immutable abort fence absent/ambiguous')
    actual = dict(zip(columns, tuple(rows[0])))
    actual['fence_record_sha256'] = digest(actual)
    validate_abort_fence_reference(actual, row={'entry_id': entry_id},
        bot_name='FUTREND', mode_is_sim=False, runtime_scope=runtime_scope)
    if canonical(actual, 4096) != canonical(ref, 4096):
        raise ValueError('retained abort reference differs from actual immutable fence')
    return actual


def _select_futrend_owned_claim_rows_db(conn, *, symbol):
    """Bound every actual SQL column before transfer, retaining native NULL.

    Invalid values project only bounded NULL plus an explicit false validity
    bit; that row is rejected before metadata parsing. Oversize is not absence.
    """
    if not conn.in_transaction or type(symbol) is not str or not 1 <= len(symbol) <= 64 or _base_symbol(symbol) != symbol:
        raise ValueError('owned claim selector requires one actual symbol snapshot')
    columns = ('bot_name', 'symbol', 'buy_price', 'buy_time', 'amount', 'invested_usdt',
        'position_type', 'leverage', 'state', 'rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct',
        'btc_trend', 'fear_greed', 'extra_json', 'opened_at')
    text_bounds = {'bot_name':64, 'symbol':128, 'buy_time':64,
        'position_type':16, 'state':32, 'extra_json':65536, 'opened_at':64}
    nullable = {'leverage', 'rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct',
        'btc_trend', 'fear_greed', 'extra_json'}
    guards = {}
    for name in columns:
        if name in text_bounds:
            check = f"typeof({name})='text' AND length(CAST({name} AS BLOB))<={text_bounds[name]}"
        elif name == 'fear_greed':
            check = f"typeof({name})='integer'"
        else:
            check = (f"typeof({name}) IN ('integer','real') AND "
                f"{name}>=-1.7976931348623157e308 AND {name}<=1.7976931348623157e308")
        guards[name] = f"({name} IS NULL OR ({check}))" if name in nullable else f"({check})"
    projection = ','.join(f"CASE WHEN {guards[name]} THEN {name} END" for name in columns)
    valid = ' AND '.join(guards[name] for name in columns)
    rows = conn.execute(f"""SELECT {projection},CASE WHEN {valid} THEN 1 ELSE 0 END
        FROM bot_open_positions WHERE UPPER(TRIM(COALESCE(state,''))) NOT IN ('CLOSED','FLAT')
        AND UPPER(TRIM(COALESCE(position_type,'SPOT'))) <> 'SPOT'
        AND (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!'
            OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') LIMIT 2""",
        _literal_symbol_match_params(_base_symbol(symbol))).fetchall()
    if any(len(row) != len(columns) + 1 or row[-1] != 1 for row in rows):
        raise ValueError('owned claim SQL type/byte bound violated; not absent metadata')
    return [dict(zip(columns, tuple(row[:-1]))) for row in rows]


def _validate_futrend_owned_claim_rows_db(rows, *, runtime_scope, symbol, physical_only=False):
    """Original owned-claim semantics over actual bounded selector DATA."""
    from trading.futrend_cash_batch_plan import canonical, digest
    venues = ('mexc', 'bitget') if physical_only else ('mexc',)
    if (type(runtime_scope) is not dict or set(runtime_scope) != {'bot', 'mode', 'venue', 'account_scope'}
            or runtime_scope['bot'] != 'FUTREND' or runtime_scope['mode'] != 'LIVE'
            or runtime_scope['venue'] not in venues or type(runtime_scope['account_scope']) is not str
            or len(runtime_scope['account_scope']) != 64
            or any(ch not in '0123456789abcdef' for ch in runtime_scope['account_scope'])):
        raise ValueError('exact FUTREND LIVE runtime scope required')
    if len(rows) != 1:
        raise ValueError('actual cash claim absent/conflicting')
    claim = rows[0]
    raw_claim = dict(claim)
    extra = _strict_claim_extra_object(claim['extra_json'])
    if (claim['bot_name'] != 'FUTREND' or claim['symbol'] != symbol or claim['state'] != 'OPEN'
            or extra is None
            or any(extra.get(k, False) is not False for k in (
                'claim_registry_pending', 'claim_conflict', 'claim_release_pending'))):
        raise ValueError('actual claim differs from complete expected registry projection')
    claim['extra_json'] = extra
    row = dict(extra, buy=claim['buy_price'], buy_price=claim['buy_price'],
        buy_time=claim['buy_time'], amount=claim['amount'], invested_usdt=claim['invested_usdt'],
        leverage=claim['leverage'], position_type=claim['position_type'])
    canonical(claim, 128 * 1024)
    return dict(claim=claim, raw_claim=raw_claim, row=row, claim_sha256=digest(claim))



def _read_futrend_owned_claim_row_db(conn, *, runtime_scope, symbol):
    if not conn.in_transaction:
        raise ValueError('owned claim selector requires an actual SQL snapshot')
    rows = _select_futrend_owned_claim_rows_db(conn, symbol=symbol)
    return _validate_futrend_owned_claim_rows_db(rows, runtime_scope=runtime_scope, symbol=symbol)


def read_futrend_owned_claim_snapshot_db(*, runtime_scope, symbol):
    """One scoped original owned-row snapshot; raw metadata is exact SQL DATA."""
    from copy import deepcopy
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('scoped owned claim snapshot refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        actual = _read_futrend_owned_claim_row_db(conn, runtime_scope=runtime_scope, symbol=symbol)
        result = deepcopy(actual['raw_claim'])
        conn.commit()
        if conn.in_transaction:
            raise ValueError('owned claim snapshot transaction remains active')
        return result
    except BaseException as error:
        _rollback_transaction_preserving(conn, error, 'scoped actual owned claim snapshot')
        raise


def _validate_futrend_actual_cash_claim_raw_db(raw, *, runtime_scope, symbol, expected_row=None,
                                               expected_claim_extra=None, physical_only=False):
    """H10 claim/CAS validation over exactly the genuine scoped SQL row."""
    from trading.futrend_cash_batch_plan import canonical, digest, FIELD
    from trading.futures_physical_close_pending import validate_physical_pending
    expected_present = expected_row is not None or expected_claim_extra is not None
    if expected_present:
        if type(expected_row) is not dict or type(expected_claim_extra) is not dict:
            raise ValueError('both exact original expected claim projections required')
        canonical(expected_row, 128 * 1024); canonical(expected_claim_extra, 65536)
    owned = _validate_futrend_owned_claim_rows_db([raw], runtime_scope=runtime_scope, symbol=symbol,
                                                 physical_only=physical_only)
    claim, extra = owned['claim'], owned['claim']['extra_json']
    if expected_present:
        # These two original quote marks intentionally piggyback on later
        # registry updates. They do not prove money, intent or generation.
        quote_marks = {'highest', 'last_price'}
        if (canonical({k: v for k, v in extra.items() if k not in quote_marks}, 65536)
                != canonical({k: v for k, v in expected_claim_extra.items() if k not in quote_marks}, 65536)
                or extra.get('entry_id') != expected_row.get('entry_id')):
            raise ValueError('actual complete registry projection CAS differs')
        expected_values = dict(buy_price=expected_row.get('buy_price')
            if expected_row.get('buy_price') is not None else expected_row.get('buy'),
            buy_time=expected_row.get('buy_time'), amount=expected_row.get('amount'),
            invested_usdt=expected_row.get('invested_usdt'), leverage=expected_row.get('leverage'),
            position_type=expected_row.get('position_type'))
        if any(claim[k] != value for k, value in expected_values.items()):
            raise ValueError('actual SQL scalar preimage differs from locked position')
    row = dict(extra, buy=claim['buy_price'], buy_price=claim['buy_price'],
        buy_time=claim['buy_time'], amount=claim['amount'], invested_usdt=claim['invested_usdt'],
        leverage=claim['leverage'], position_type=claim['position_type'])
    carrier = validate_physical_pending(row.get(FIELD), row=row, bot_name='FUTREND',
        mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
    if expected_present:
        expected_carrier = validate_physical_pending(expected_row.get(FIELD), row=expected_row,
            bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
        if canonical(carrier) != canonical(expected_carrier):
            raise ValueError('actual carrier/WAL differs from locked position')
    claim['extra_json'] = extra
    return dict(claim=claim, row=row, carrier=carrier, claim_sha256=digest(claim))



def _read_futrend_actual_cash_claim_db(conn, *, runtime_scope, symbol, expected_row=None,
                                      expected_claim_extra=None, physical_only=False):
    rows = _select_futrend_owned_claim_rows_db(conn, symbol=symbol)
    if len(rows) != 1:
        raise ValueError('actual cash claim absent/conflicting')
    return _validate_futrend_actual_cash_claim_raw_db(rows[0], runtime_scope=runtime_scope,
        symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra,
        physical_only=physical_only)


def read_futrend_physical_claim_snapshot_db(*, runtime_scope, symbol, expected_row, expected_claim_extra):
    """Actual physical claim CAS without inventing a private PID or cash plan.

    An original terminal-zero caller still must supply genuine order/side facts;
    this read proves only the current local claim and physical carrier snapshot.
    """
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import digest
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('actual physical claim reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra,
            physical_only=True)
        reference = actual['row'].get('futrend_cash_abort_fence_v1')
        if reference is not None:
            _verify_futrend_cash_abort_fence_reference_db(conn, reference,
                runtime_scope=runtime_scope, entry_id=actual['carrier']['entry_id'])
        result = dict(schema=1, kind='original_futrend_physical_claim_snapshot_v1',
            scope=deepcopy(runtime_scope), claim=actual['claim'], row=actual['row'],
            carrier=actual['carrier'], claim_sha256=actual['claim_sha256'],
            carrier_sha256=digest(actual['carrier']))
        conn.commit()
        if conn.in_transaction:
            raise ValueError('physical claim snapshot transaction remains active')
        return result
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual physical claim snapshot')
        raise


def read_selected_futrend_cash_batch_plan_v2_db(*,host,snapshot,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    """Actual legacy orphan selection with OPEN-v2 or terminal-v3 prefix evidence."""
    from core.futrend_allocation_native_batches_v2 import _read_actual_versioned_orphan_db
    return _read_actual_versioned_orphan_db(host=host,snapshot=snapshot,runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
        expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
        expected_events_sha256=expected_events_sha256)


def read_futrend_cash_source_snapshot_v2_db(*,host,runtime_scope,symbol,expected_row,expected_claim_extra):
    """Actual OPEN-only bounded PrefixSequence snapshot before collection."""
    from core.futrend_allocation_native_batches_v2 import _read_actual_open_source_snapshot_v2_db
    return _read_actual_open_source_snapshot_v2_db(host=host,runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra)


def read_futrend_cash_source_snapshot_db(*, runtime_scope, symbol, expected_row, expected_claim_extra):
    """Bounded actual pre-collector SQL snapshot; transaction ends before SDK I/O.

    This inventories retained rows, without granting their financial/source or
    FirstACK qualification. Genuine private PID identity is mandatory here;
    an original legacy source requires its separate genuine legacy adapter.
    """
    from trading.futrend_cash_batch_plan import canonical, digest
    from trading.original_position_identity import normalize_entry_position_identity
    if type(expected_row) is not dict or type(expected_claim_extra) is not dict:
        raise ValueError('locked original position and exact registry projection required')
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('source snapshot refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        row, carrier = actual['row'], actual['carrier']
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
        header = dict(scope=runtime_scope, entry_id=carrier['entry_id'], symbol=symbol,
            position_id=identity['position_id'], buy_time=carrier['buy_time'])
        prefixes = _read_futrend_batch_prefixes_db(conn, header)
        marker = 'futrend_cash_abort_fence_v1'
        if marker in row:
            _verify_futrend_cash_abort_fence_reference_db(conn, row[marker],
                runtime_scope=runtime_scope, entry_id=carrier['entry_id'])
        result = dict(schema=1, kind='original_futrend_cash_sql_snapshot_v1',
            scope=runtime_scope, entry_identity=identity, claim=actual['claim'], row=row,
            carrier=carrier, claim_sha256=actual['claim_sha256'], carrier_sha256=digest(carrier),
            **prefixes)
        canonical(result, 8 * 1024 * 1024)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('source snapshot remains in a transaction')
        return result
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual pre-collector cash SQL snapshot')
        raise


def _futrend_cash_held_fence_subject_db(carrier):
    from trading.futrend_cash_batch_plan import digest
    batch = carrier['batch']
    ready = None if batch is None else batch['commit_ready']
    if ready is None:
        raise ValueError('actual unresolved cash WAL required')
    if ready['kind'] == 'cash_event' and ready['consumer_id'] != 'funding:' + ready['payload']['event_id']:
        raise ValueError('cash event fence consumer must bind its exact native event ID')
    return dict(scope_sha256=digest(carrier['scope']), entry_id=carrier['entry_id'],
        plan_sha256=batch['durable_ref']['plan_sha256'], consumer_id=ready['consumer_id'],
        payload_sha256=ready['payload_sha256'])


def _read_futrend_held_cash_fence_reference_db(conn, *, carrier):
    """Actual immutable fence lookup for crash recovery before state mirroring."""
    from trading.futrend_cash_batch_plan import digest
    if not conn.in_transaction:
        raise ValueError('actual original writer transaction required')
    subject = _futrend_cash_held_fence_subject_db(carrier)
    rows = conn.execute('''SELECT fence_id FROM futrend_cash_abort_fences_v1
        WHERE scope_sha256=? AND entry_id=? AND plan_sha256=? AND consumer_id=?
        AND payload_sha256=? LIMIT 2''', tuple(subject.values())).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous actual cash abort fence')
    reference = dict(subject, fence_id=rows[0][0])
    reference['fence_record_sha256'] = digest(reference)
    return _verify_futrend_cash_abort_fence_reference_db(conn, reference,
        runtime_scope=carrier['scope'], entry_id=carrier['entry_id'])


def _assert_futrend_cash_payload_not_fenced_db(conn, *, carrier):
    """Mandatory inside every original cash write transaction, before INSERT."""
    if _read_futrend_held_cash_fence_reference_db(conn, carrier=carrier) is not None:
        raise ValueError('exact immutable cash payload is fenced; no later writer may insert it')


def _is_futrend_locally_unsent_claim_mirror(previous, incoming, *, runtime_scope, symbol):

    """Reconstruct the non-submit undo from the actual claim preimage."""

    from trading.futrend_cash_batch_plan import canonical

    from trading.futures_physical_close_pending import (

        FIELD, UNSENT_FIELD, clear_locally_unsent_intent, validate_locally_unsent_checkpoint,

    )



    prior = previous.get(UNSENT_FIELD)

    checkpoint = incoming.get(UNSENT_FIELD)

    if prior is not None:

        validate_locally_unsent_checkpoint(prior, row=previous, runtime_scope=runtime_scope)

        if checkpoint is None:

            raise ValueError('generic claim mirror cannot remove local non-submit checkpoint')

    if checkpoint is None:

        return False

    validate_locally_unsent_checkpoint(checkpoint, row=incoming, runtime_scope=runtime_scope)

    if canonical(checkpoint) == canonical(prior):

        return False

    patch = clear_locally_unsent_intent(

        previous, kind=checkpoint.get('kind', 'full'), expected_revision=previous[FIELD]['revision'],

        client_order_id=checkpoint['client_id'],

        bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope,

    )

    if any(canonical(incoming.get(key)) != canonical(value) for key, value in patch.items()):

        raise ValueError('local non-submit claim differs from the exact actual-preimage postimage')

    excluded = set(patch) | {'highest', 'last_price'}

    if canonical({k: v for k, v in previous.items() if k not in excluded}, 128 * 1024) != canonical(

            {k: v for k, v in incoming.items() if k not in excluded}, 128 * 1024):

        raise ValueError('local non-submit claim changed another position field')

    return True





def _is_futrend_zero_terminal_mirror_db(conn, previous, incoming, *, runtime_scope, symbol):
    """Exact actual-claim zero-clear postimage; native caller proof is separate.

    This is a local CAS/restore guard, not authority derived from the DATA
    checkpoint hashes. Original runtime must prove terminal zero/side reads.
    """
    from trading.futures_physical_close_pending import (
        FIELD, ZERO_FIELD, ZERO_EVIDENCE_FIELDS, clear_zero_terminal_reporting_intent,
        validate_zero_terminal_checkpoint)
    from trading.futrend_cash_batch_plan import canonical
    if not conn.in_transaction:
        raise ValueError('zero mirror requires actual claim write transaction')
    checkpoint = incoming.get(ZERO_FIELD)
    if checkpoint is None or canonical(checkpoint) == canonical(previous.get(ZERO_FIELD)):
        return False
    if FIELD not in previous or FIELD not in incoming:
        raise ValueError('zero clear cannot reconstruct an absent original claim')
    checkpoint = validate_zero_terminal_checkpoint(checkpoint, row=incoming, runtime_scope=runtime_scope)
    patch = clear_zero_terminal_reporting_intent(previous,
        expected_revision=previous[FIELD]['revision'],
        zero_evidence={key: checkpoint[key] for key in ZERO_EVIDENCE_FIELDS},
        bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
    if any(canonical(incoming.get(key)) != canonical(value) for key, value in patch.items()):
        raise ValueError('zero SQL mirror differs from exact actual-preimage postimage')
    excluded = set(patch) | {'highest', 'last_price'}
    if canonical({k: v for k, v in previous.items() if k not in excluded}, 128 * 1024) != canonical(
            {k: v for k, v in incoming.items() if k not in excluded}, 128 * 1024):
        raise ValueError('zero clear mirror changed another original position field')
    return True


def _is_futrend_fenced_reset_mirror_db(conn, previous, incoming, *, runtime_scope, symbol):
    """Allow only the actual immutable-fence-backed exact pure reset postimage.

    An unchanged reference is not a reset grant. It remains independently
    checked on ordinary later mirrors. No absent-claim recreation is authorized.
    """
    native_marker=incoming.get('futrend_cash_abort_fence_v1')
    if type(native_marker) is dict and native_marker.get('schema')==2:
        if native_marker==previous.get('futrend_cash_abort_fence_v1'):return False
        from core.futrend_cash_publication_sql_v1 import is_native_marker_mirror_db
        return is_native_marker_mirror_db(conn,previous,incoming,runtime_scope=runtime_scope,symbol=symbol,kind='fence2')
    from trading.futures_physical_close_pending import FIELD, ABORT_FIELD, discard_uncommitted_cash_commit
    from trading.futrend_cash_batch_plan import canonical
    if ABORT_FIELD not in incoming or incoming.get(ABORT_FIELD) == previous.get(ABORT_FIELD):
        return False
    if FIELD not in previous or FIELD not in incoming:
        raise ValueError('fenced reset mirror requires the actual previous carrier')
    ref = _verify_futrend_cash_abort_fence_reference_db(conn, incoming[ABORT_FIELD],
        runtime_scope=runtime_scope, entry_id=previous.get('entry_id'))
    patch = discard_uncommitted_cash_commit(previous,
        expected_revision=previous[FIELD]['revision'], abort_fence_record_key=ref,
        bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
    if canonical(incoming[FIELD]) != canonical(patch[FIELD]) or incoming[ABORT_FIELD] != patch[ABORT_FIELD]:
        raise ValueError('fenced SQL mirror is not the exact pure reset carrier/ref')
    # Original high-frequency price marks may piggyback on registry sync; no
    # execution, basis, intent, ownership or booking field may change here.
    excluded = {FIELD, ABORT_FIELD, 'highest', 'last_price'}
    if canonical({k: v for k, v in previous.items() if k not in excluded}, 128 * 1024) != canonical(
            {k: v for k, v in incoming.items() if k not in excluded}, 128 * 1024):
        raise ValueError('fenced reset mirror changed another original position field')
    return True


def read_futrend_cash_abort_fence_db(reference, *, runtime_scope, symbol,
        expected_row, expected_claim_extra):
    """Retained fence/claim/WAL snapshot for the separately locked State reset.

    A completed read is not a trade ACK. Immutability keeps this fence effective
    across the later JSON persist and registry mirror transactions.
    """
    if type(reference) is dict and reference.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import read_native_cash_abort_fence_db
        return read_native_cash_abort_fence_db(reference,runtime_scope=runtime_scope,symbol=symbol,
            expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    from trading.futrend_cash_batch_plan import canonical
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('fence reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        ref = _verify_futrend_cash_abort_fence_reference_db(conn, reference,
            runtime_scope=runtime_scope, entry_id=actual['carrier']['entry_id'])
        subject = _futrend_cash_held_fence_subject_db(actual['carrier'])
        if canonical(subject) != canonical({k: ref[k] for k in subject}):
            raise ValueError('actual immutable fence does not match exact retained WAL')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('fence read transaction remains active')
        return ref
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual cash abort fence snapshot')
        raise


def insert_futrend_cash_abort_fence_db(*, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256, expected_wal_sha256):
    """Fence one actual absent trade/event atomically; never returns an ACK.

    Genuine legacy source-plan persistence is a separate required adapter;
    this initial actual-plan reader accepts only the genuine private v3 plan.
    """
    native_carrier=expected_row.get('futures_physical_close_pending_v1') if type(expected_row) is dict else None
    native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
    if type(native_batch) is dict and native_batch.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import insert_native_cash_abort_fence_db
        return insert_native_cash_abort_fence_db(runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,
            expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256)
    from trading.futrend_cash_batch_plan import canonical, digest, hash_text
    for value in (expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256,
            expected_events_sha256, expected_wal_sha256):
        hash_text(value)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('fence writer refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN IMMEDIATE')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        carrier = actual['carrier']
        if actual['claim_sha256'] != expected_claim_sha256 or digest(carrier) != expected_carrier_sha256:
            raise ValueError('actual claim/carrier CAS differs')
        subject = _futrend_cash_held_fence_subject_db(carrier)
        ready = carrier['batch']['commit_ready']
        if digest(ready) != expected_wal_sha256:
            raise ValueError('held WAL CAS differs')
        descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, carrier['batch']['batch_sha256'])
        if canonical(dict(carrier['batch'], commit_ready=None)) != canonical(descriptor):
            raise ValueError('actual held batch differs from persisted original descriptor')
        prefixes = _read_futrend_batch_prefixes_db(conn, plan['header'])
        if (prefixes['bookings_sha256'] != expected_bookings_sha256
                or prefixes['events_sha256'] != expected_events_sha256):
            raise ValueError('actual both-prefix CAS differs')
        _validate_futrend_batch_actual_prefix_db(conn, plan, prefixes, batch=descriptor)
        payload = ready['payload']
        if ready['kind'] == 'trade':
            matches = [r for r in prefixes['bookings'] if r['exchange_order_id'] == payload['exchange_order_id']]
            if matches:
                if len(matches) != 1 or canonical({k: matches[0][k] for k in payload}) != canonical(payload):
                    raise ValueError('actual conflicting SQL trade exists; keep WAL pending')
                raise ValueError('actual matching SQL trade already exists; only original ACK recovery is allowed')
        else:
            matches = [r for r in prefixes['events'] if r['event_id'] == payload['event_id']]
            if matches:
                if len(matches) != 1 or canonical({k: matches[0][k] for k in payload}) != canonical(payload):
                    raise ValueError('actual conflicting SQL event exists; keep WAL pending')
                raise ValueError('actual matching SQL event already exists; only original ACK recovery is allowed')
        if (ready['bookings_sha256'] != prefixes['bookings_sha256']
                or ready['events_sha256'] != prefixes['events_sha256']):
            raise ValueError('held WAL prefix is not the exact actual absent-record prefix')
        conn.execute('''INSERT OR IGNORE INTO futrend_cash_abort_fences_v1
            (scope_sha256,entry_id,plan_sha256,consumer_id,payload_sha256) VALUES (?,?,?,?,?)''',
            tuple(subject.values()))
        rows = conn.execute('''SELECT fence_id FROM futrend_cash_abort_fences_v1
            WHERE scope_sha256=? AND entry_id=? AND plan_sha256=? AND consumer_id=?
            AND payload_sha256=? LIMIT 2''', tuple(subject.values())).fetchall()
        if len(rows) != 1 or type(rows[0][0]) is not int or rows[0][0] <= 0:
            raise ValueError('actual immutable fence insert/readback failed')
        ref = dict(fence_id=rows[0][0], **subject)
        ref['fence_record_sha256'] = digest(ref)
        _verify_futrend_cash_abort_fence_reference_db(conn, ref,
            runtime_scope=runtime_scope, entry_id=carrier['entry_id'])
        conn.commit()
        if conn.in_transaction:
            raise ValueError('fence write transaction remains active')
        return ref
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual immutable cash abort fence insert')
        raise

"""B-only core.database excerpt: original normalized cash SQL writer candidate.

No new PnL algebra: all 37 trade operands pass the single original normalizer;
source-bound production of those operands remains mandatory. Optional research
receipt capture never changes the original economic SQLite success contract.
"""


class CashRecordAbsent(ValueError):
    """Actual complete claim/WAL/prefix read found no target SQL record."""


class CashRecordFenced(ValueError):
    """Actual absent target is fenced; state reset must reverify this SQL row."""

    def __init__(self, reference):
        from copy import deepcopy
        super().__init__('actual held cash WAL has an immutable abort fence')
        self.abort_fence_record_key = deepcopy(reference)


class CashWriteSlotStale(ValueError):
    """Actual unchanged WAL no longer occupies its original new-write slot."""


def _futrend_cash_commit_context_db(conn, *, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256, expected_wal_sha256):
    from trading.futrend_cash_batch_plan import canonical, digest, hash_text
    for value in (expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256,
            expected_events_sha256, expected_wal_sha256):
        hash_text(value)
    actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope,
        symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
    carrier = actual['carrier']
    if actual['claim_sha256'] != expected_claim_sha256 or digest(carrier) != expected_carrier_sha256:
        raise ValueError('actual claim/carrier write CAS differs')
    subject = _futrend_cash_held_fence_subject_db(carrier)
    ready = carrier['batch']['commit_ready']
    if digest(ready) != expected_wal_sha256:
        raise ValueError('actual held WAL write CAS differs')
    descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, carrier['batch']['batch_sha256'])
    if canonical(dict(carrier['batch'], commit_ready=None)) != canonical(descriptor):
        raise ValueError('held WAL descriptor differs from actual original stored plan')
    prefixes = _read_futrend_batch_prefixes_db(conn, plan['header'])
    if (prefixes['bookings_sha256'] != expected_bookings_sha256
            or prefixes['events_sha256'] != expected_events_sha256):
        raise ValueError('actual both-prefix write CAS differs')
    _validate_futrend_batch_actual_prefix_db(conn, plan, prefixes, batch=descriptor)
    return dict(actual=actual, carrier=carrier, ready=ready, descriptor=descriptor,
        plan=plan, prefixes=prefixes, fence_subject=subject)


def _futrend_cash_event_payload_db(plan, descriptor, payment):
    from trading.futrend_cash_batch_plan import digest
    from trading.futrend_cash_event_schema import validate_event_payload
    h, window = plan['header'], plan['header']['source_windows']
    return validate_event_payload(dict(scope_sha256=digest(h['scope']), venue=h['scope']['venue'],
        position_id=h['position_id'], event_id=payment['event_id'], entry_id=h['entry_id'],
        symbol=h['symbol'], position_type=h['position_type'], settle_time_ms=payment['settle_time_ms'],
        signed_cost_decimal=payment['signed_cost_decimal'], native_payment_sha256=payment['native_payment_sha256'],
        policy_id=h['policy_id'], disposition=payment['disposition'],
        allocation_consumer_id=payment['allocation_consumer_id'], batch_sha256=descriptor['batch_sha256'],
        source_facts_sha256=h['funding_facts_sha256'], activity_facts_sha256=h['activity_facts_sha256'],
        observation_lower_ms=window['observation_lower_ms'], observation_upper_ms=window['observation_upper_ms']))


def _assert_futrend_cash_new_write_slot_db(conn, context):
    """Check new-write CAS grammar, never infer an actual ACK from row counts.

    Retained-record recovery intentionally never calls this predicate: a real
    SQL commit may exist while the original PREPARED revision still waits.
    """
    from trading.futrend_cash_batch_plan import digest, TRADE_FIELDS
    plan, carrier, ready = context['plan'], context['carrier'], context['ready']
    from core.futrend_cash_orphan_sql import assert_new_open_write_db
    assert_new_open_write_db(conn, context)
    fragments = {f['order_id']: f for f in plan['fragments']}
    physical = {f['consumer_id']: f for f in carrier['fragments']}
    completed = 0
    for trade in context['prefixes']['bookings']:
        fragment = fragments[trade['exchange_order_id']]
        held = physical[fragment['consumer_id']]
        if held['cash_state'] != 'BOOKED' or held['trade_key'] != dict(trade_id=trade['id'],
                payload_sha256=digest({k: trade[k] for k in TRADE_FIELDS})):
            raise ValueError('new write requires matching earlier physical booked DATA')
        if not fragment['committed_at_plan_start']:
            completed += 1
    payments = {p['event_id']: p for p in plan['payments']}
    completed += sum(event['disposition'] == 'settlement_adjustment'
        and not payments[event['event_id']]['committed_at_plan_start']
        for event in context['prefixes']['events'])
    expected = plan['header']['base_carrier_revision'] + 2 * completed + 1
    if ready['prepared_revision'] != expected or carrier['revision'] != expected:
        raise CashWriteSlotStale('new write cannot reuse an aborted/stale cash selection slot')


def _insert_futrend_cash_event_db(conn, payload, trade_id):
    from trading.futrend_cash_batch_plan import digest
    from trading.futrend_cash_event_schema import validate_event_payload, validate_event_record
    if not conn.in_transaction:
        raise ValueError('original cash event write transaction required')
    payload = validate_event_payload(payload)
    row = dict(payload, trade_id=trade_id, canonical_payload_sha256=digest(payload))
    columns = tuple(row)
    cursor = conn.execute('INSERT INTO futrend_position_cash_events_v1 (' + ','.join(columns)
        + ') VALUES (' + ','.join('?' for _ in columns) + ')', tuple(row[c] for c in columns))
    record_id = cursor.lastrowid
    cursor.close()
    return validate_event_record(dict(row, committed_record_id=record_id))


def commit_futrend_cash_record_db(*, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256, expected_wal_sha256):
    """Commit one actual held WAL and its payment reservations atomically.

    The actual maintenance caller may confirm economic BOOKED state from this
    genuine commit and exact retained records/allocations. Serialized keys alone
    grant no authority. Qualified labels/PIT availability independently require
    genuine receipt/witness records; missing research capture cannot strand cash.
    """
    native_carrier=expected_row.get('futures_physical_close_pending_v1') if type(expected_row) is dict else None
    native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
    if type(native_batch) is dict and native_batch.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import commit_native_cash_trade_db
        return commit_native_cash_trade_db(runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,
            expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256)
    from datetime import datetime, timezone
    from trading.futrend_cash_batch_plan import canonical, digest, physical_set_sha256, TRADE_FIELDS, decimal_text
    from trading.position_cash_evidence import bind_position_cash_batch_evidence
    from trading.funding_evidence import decode_funding_evidence
    prepare_futrend_cash_trade_commit = prepare_cash_event_commits = None
    acknowledge_futrend_cash_trade_commit = acknowledge_cash_event_commit = None
    try:
        from trading.original_persistence_receipts import (prepare_futrend_cash_trade_commit,
            prepare_cash_event_commits, acknowledge_futrend_cash_trade_commit, acknowledge_cash_event_commit)
    except Exception:
        # As in the original save_trade_db path, missing optional capture does
        # not invent availability and cannot stop otherwise valid accounting.
        pass
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('original cash writer refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN IMMEDIATE')
        context = _futrend_cash_commit_context_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra,
            expected_claim_sha256=expected_claim_sha256, expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256, expected_events_sha256=expected_events_sha256,
            expected_wal_sha256=expected_wal_sha256)
        carrier, ready, plan = context['carrier'], context['ready'], context['plan']
        prefixes, descriptor = context['prefixes'], context['descriptor']
        # Fence and financial drift are checked under the same writer lock.
        _assert_futrend_cash_payload_not_fenced_db(conn, carrier=carrier)
        if (carrier['physical_revision'] != plan['header']['physical_revision']
                or physical_set_sha256(carrier) != plan['header']['physical_set_sha256']):
            raise ValueError('new physical facts require WAL resolution; old plan cannot write')
        if (ready['bookings_sha256'] != prefixes['bookings_sha256']
                or ready['events_sha256'] != prefixes['events_sha256']):
            raise ValueError('held WAL actual prefix changed; use exact recovery or remain pending')
        for fragment in plan['fragments']:
            if utc_to_local_date_str(fragment['trade_operands']['sell_time']) != fragment['economic_day']:
                raise ValueError('actual original trade-day policy changed since plan preparation')
        for payment in plan['payments']:
            payment_time = datetime.fromtimestamp(payment['settle_time_ms'] / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            if utc_to_local_date_str(payment_time) != payment['economic_day']:
                raise ValueError('actual original settlement-day policy changed since plan preparation')
        _assert_futrend_cash_new_write_slot_db(conn, context)
        trade_id, trade_receipt, event_rows = None, None, []
        trade_intent = None
        if ready['kind'] == 'trade':
            payload = validate_futrend_normalized_trade_payload(ready['payload'])
            if any(r['exchange_order_id'] == payload['exchange_order_id'] for r in prefixes['bookings']):
                raise ValueError('trade already retained; no new insert ACK may be manufactured')
            matches = [f for f in plan['fragments'] if f['consumer_id'] == ready['consumer_id']]
            if len(matches) != 1 or matches[0]['committed_at_plan_start']:
                raise ValueError('actual unbooked planned physical consumer required')
            fragment = matches[0]
            if canonical({k: payload[k] for k in fragment['trade_operands']}) != canonical(fragment['trade_operands']):
                raise ValueError('held original normalized operands differ from the durable plan')
            from trading.futrend_cash_trade_operands import build_futrend_fragment_trade_arguments
            original_arguments = build_futrend_fragment_trade_arguments(context['actual']['row'],
                consumer_id=ready['consumer_id'], funding_cost_decimal=fragment['funding_cost_decimal'],
                bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
            original_operands = normalize_futrend_trade_arguments(original_arguments)
            if canonical(original_operands) != canonical(fragment['trade_operands']):
                raise ValueError('planned money/reporting operands differ from the original physical producer')
            evidence = decode_funding_evidence(payload['funding_evidence_json'])
            bind_position_cash_batch_evidence(evidence, plan=plan, batch_sha256=descriptor['batch_sha256'],
                actual_bookings=prefixes['bookings'], actual_events=prefixes['events'])
            assigned = [p for p in plan['payments'] if p['allocation_consumer_id'] == ready['consumer_id']]
            if any(p['committed_at_plan_start'] for p in assigned):
                raise ValueError('new trade cannot consume already committed payments')
            cursor = conn.execute('INSERT INTO trades (' + ','.join(TRADE_FIELDS) + ') VALUES ('
                + ','.join('?' for _ in TRADE_FIELDS) + ')', tuple(payload[k] for k in TRADE_FIELDS))
            trade_id = cursor.lastrowid
            cursor.close()
            # Preserve original daily trade behavior: economic sell-day, net PnL,
            # and exactly one trade count. No new PnL calculation occurs here.
            trade_date = utc_to_local_date_str(payload['sell_time']) or payload['sell_time'][:10]
            conn.execute('''INSERT INTO daily_pnl (bot_name,trade_date,total_profit,trade_count)
                VALUES (?,?,?,1) ON CONFLICT(bot_name,trade_date) DO UPDATE SET
                total_profit=total_profit+excluded.total_profit,trade_count=trade_count+1''',
                ('FUTREND', trade_date, payload['profit_usdt']))
            for payment in assigned:
                event_rows.append(_insert_futrend_cash_event_db(conn,
                    _futrend_cash_event_payload_db(plan, descriptor, payment), trade_id))
            if prepare_futrend_cash_trade_commit is not None:
                try:
                    trade_receipt = prepare_futrend_cash_trade_commit(conn, trade_id)
                except Exception:
                    trade_receipt = None
        elif ready['kind'] == 'cash_event':
            payload = ready['payload']
            matches = [p for p in plan['payments'] if p['event_id'] == payload['event_id']]
            if (len(matches) != 1 or matches[0]['committed_at_plan_start']
                    or matches[0]['disposition'] != 'settlement_adjustment'
                    or canonical(_futrend_cash_event_payload_db(plan, descriptor, matches[0])) != canonical(payload)):
                raise ValueError('held adjustment differs from its exact immutable payment')
            if any(r['event_id'] == payload['event_id'] for r in prefixes['events']):
                raise ValueError('event already retained; no new insert ACK may be manufactured')
            event_rows.append(_insert_futrend_cash_event_db(conn, payload, None))
            stamp = datetime.fromtimestamp(payload['settle_time_ms'] / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
            settlement_day = utc_to_local_date_str(stamp) or stamp[:10]
            if settlement_day != matches[0]['economic_day']:
                raise ValueError('actual local settlement-day policy differs')
            # Positive native cost reduces cash. This row creates no trade.
            conn.execute('''INSERT INTO daily_pnl (bot_name,trade_date,total_profit,trade_count)
                VALUES (?,?,?,0) ON CONFLICT(bot_name,trade_date) DO UPDATE SET
                total_profit=total_profit+excluded.total_profit''',
                ('FUTREND', settlement_day, -float(decimal_text(payload['signed_cost_decimal']))))
        else:
            raise ValueError('unsupported original cash WAL kind')
        event_receipts = ()
        if event_rows and prepare_cash_event_commits is not None:
            try:
                observed = prepare_cash_event_commits(conn, [row['committed_record_id'] for row in event_rows])
                if type(observed) is tuple and len(observed) == len(event_rows):
                    event_receipts = observed
            except Exception:
                pass
        actual_after = _read_futrend_batch_prefixes_db(conn, plan['header'])
        _validate_futrend_batch_actual_prefix_db(conn, plan, actual_after, batch=descriptor)
        if trade_id is not None:
            try:
                from core.futrend_trade_receipt_sql_v1 import prepare_actual_trade_intent, retain_actual_trade_intent
                trade_intent = prepare_actual_trade_intent(conn, trade_id, runtime_scope)
                retain_actual_trade_intent(conn, trade_intent)
            except Exception:
                # A missing availability witness never changes financial truth.
                trade_intent = None
        conn.commit()
        if conn.in_transaction:
            raise ValueError('cash transaction remains active after COMMIT')
        if trade_intent is not None:
            try:
                from core.futrend_trade_receipt_sql_v1 import acknowledge_actual_trade_commit
                acknowledge_actual_trade_commit(trade_intent)
            except Exception:
                pass  # COMMIT succeeded; unknown availability cannot undo it.
        receipt_ids = []
        if trade_receipt is not None:
            try:
                acknowledge_futrend_cash_trade_commit(trade_receipt)
                receipt_ids.append(trade_receipt.record_id)
            except Exception:
                pass
        for prepared in event_receipts:
            try:
                acknowledge_cash_event_commit(prepared)
                receipt_ids.append(prepared.token.record_id)
            except Exception:
                pass
        return dict(status='committed', trade_id=trade_id,
            trade_key=(dict(trade_id=trade_id, payload_sha256=ready['payload_sha256'])
                if trade_id is not None else None), event_records=event_rows,
            receipt_record_ids=receipt_ids,
            receipt_status='lookup_required' if receipt_ids else 'not_captured', **actual_after)
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'original FUTREND cash record write')
        raise


def read_futrend_committed_cash_record_db(*, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256, expected_wal_sha256):
    """Read an exactly committed held WAL even after later physical progress.

    Actual source-bound record/allocations confirm economic bookkeeping without
    reconstructing the old ACK. Qualified maturity still needs a genuine later
    recovery receipt/witness; its availability is never backdated to the insert.
    """
    native_carrier=expected_row.get('futures_physical_close_pending_v1') if type(expected_row) is dict else None
    native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
    if type(native_batch) is dict and native_batch.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import read_native_cash_trade_record_db
        return read_native_cash_trade_record_db(runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,
            expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
            expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
            expected_events_sha256=expected_events_sha256,expected_wal_sha256=expected_wal_sha256)
    from trading.futrend_cash_batch_plan import canonical, digest
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('actual cash recovery reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        context = _futrend_cash_commit_context_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra,
            expected_claim_sha256=expected_claim_sha256, expected_carrier_sha256=expected_carrier_sha256,
            expected_bookings_sha256=expected_bookings_sha256, expected_events_sha256=expected_events_sha256,
            expected_wal_sha256=expected_wal_sha256)
        ready, prefixes = context['ready'], context['prefixes']
        payload = ready['payload']
        # A correctly inserted abort fence and an actual committed payload are
        # mutually exclusive under the original same-transaction writer rule.
        actual_fence = _read_futrend_held_cash_fence_reference_db(conn, carrier=context['carrier'])
        trade, event = None, None
        if ready['kind'] == 'trade':
            matches = [row for row in prefixes['bookings'] if row['exchange_order_id'] == payload['exchange_order_id']]
            if actual_fence is not None:
                if matches:
                    raise ValueError('actual trade and abort fence conflict')
                raise CashRecordFenced(actual_fence)
            if not matches:
                raise CashRecordAbsent('actual original committed trade absent')
            if len(matches) != 1 or canonical({k: matches[0][k] for k in payload}) != canonical(payload):
                raise ValueError('actual original committed trade conflicts with held WAL')
            trade = matches[0]
            associated = [row for row in prefixes['events'] if row['trade_id'] == trade['id']]
        else:
            matches = [row for row in prefixes['events'] if row['event_id'] == payload['event_id']]
            if actual_fence is not None:
                if matches:
                    raise ValueError('actual event and abort fence conflict')
                raise CashRecordFenced(actual_fence)
            if not matches:
                raise CashRecordAbsent('actual original committed event absent')
            if len(matches) != 1 or canonical({k: matches[0][k] for k in payload}) != canonical(payload):
                raise ValueError('actual original committed event conflicts with held WAL')
            event = matches[0]
            associated = [event]
        recovery_trade_intent = None
        if trade is not None:
            try:
                from core.futrend_trade_receipt_sql_v1 import prepare_actual_trade_recovery
                recovery_trade_intent = prepare_actual_trade_recovery(conn, runtime_scope)
            except Exception:
                pass  # Retained economic truth remains valid without a receipt.
        prepared_reads = ()
        acknowledge_futrend_cash_recovery_read = None
        try:
            from trading.original_persistence_receipts import (
                prepare_futrend_cash_recovery_reads, acknowledge_futrend_cash_recovery_read)
            observed_reads = prepare_futrend_cash_recovery_reads(conn)
            if type(observed_reads) is tuple:
                prepared_reads = observed_reads
        except Exception:
            # Optional later observation must not undo genuine retained SQL truth.
            pass
        result = dict(status='retained_record_confirmed', receipt_status='not_captured', receipt_record_ids=[],
            trade=trade, event=event, associated_events=associated,
            trade_key=(dict(trade_id=trade['id'], payload_sha256=ready['payload_sha256'])
                if trade is not None else None),
            event_key=(dict(committed_record_id=event['committed_record_id'],
                payload_sha256=event['canonical_payload_sha256']) if event is not None else None),
            wal_sha256=digest(ready), **prefixes)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('cash recovery snapshot remains active')
        if recovery_trade_intent is not None:
            try:
                from core.futrend_trade_receipt_sql_v1 import acknowledge_actual_trade_recovery
                acknowledge_actual_trade_recovery(recovery_trade_intent)
            except Exception:
                pass  # A missing read receipt never invents an earlier ACK.
        for prepared in prepared_reads:
            try:
                acknowledge_futrend_cash_recovery_read(prepared)
                result['receipt_record_ids'].append(prepared.token.record_id)
            except Exception:
                pass
        if result['receipt_record_ids']:
            result['receipt_status'] = 'lookup_required'
        return result
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual retained cash WAL record read')
        raise

"""B-only actual completed-batch proof, never original ACK availability."""


def _futrend_completed_batch_reference_db(conn, *, runtime_scope, symbol, actual):
    from trading.futrend_cash_batch_plan import canonical, digest, TRADE_FIELDS, batch_descriptor, physical_set_sha256
    from trading.original_position_identity import normalize_entry_position_identity
    if not conn.in_transaction:
        raise ValueError('batch completion requires one actual SQL snapshot')
    carrier = actual['carrier']
    held = carrier['batch']
    if held is None or held['commit_ready'] is not None:
        raise ValueError('completed batch requires an adopted plan without held WAL')
    descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, held['batch_sha256'])
    if canonical(held) != canonical(descriptor) or canonical(held) != canonical(batch_descriptor(plan)):
        raise ValueError('completed batch differs from its actual immutable descriptor')
    header = plan['header']
    if (canonical(runtime_scope) != canonical(header['scope'])
            or carrier['entry_id'] != header['entry_id'] or symbol != header['symbol']
            or carrier['buy_time'] != header['buy_time']
            or carrier['physical_revision'] < header['physical_revision']):
        raise ValueError('completed batch leaves the actual physical generation')
    identity = normalize_entry_position_identity(actual['row'].get('entry_position_identity_v1'),
        entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
    if (identity['identity_sha256'] != header['entry_identity_sha256']
            or identity['position_id'] != header['position_id']
            or canonical(carrier['original_contracts']) != canonical(header['original_contracts'])
            or canonical(carrier['contract_size']) != canonical(header['contract_size'])
            or carrier['physical_revision'] == header['physical_revision']
            and physical_set_sha256(carrier) != header['physical_set_sha256']):
        raise ValueError('completed batch actual original identity/physical basis differs')
    _select_futrend_cash_batch_plan_db(conn, plan, inserting=False)
    prefixes = _read_futrend_batch_prefixes_db(conn, header)
    _validate_futrend_batch_actual_prefix_db(conn, plan, prefixes, batch=descriptor)
    if ({row['exchange_order_id'] for row in prefixes['bookings']}
            != {fragment['order_id'] for fragment in plan['fragments']}
            or {row['event_id'] for row in prefixes['events']}
            != {payment['event_id'] for payment in plan['payments']}):
        raise ValueError('batch still lacks an actual planned trade or cash event')
    physical = {fragment['consumer_id']: fragment for fragment in carrier['fragments']}
    planned = {fragment['consumer_id'] for fragment in plan['fragments']}
    if any(fragment['cash_state'] != 'UNKNOWN' for consumer, fragment in physical.items()
            if consumer not in planned):
        raise ValueError('later physical fragments cannot borrow completed batch money')
    trades = {row['exchange_order_id']: row for row in prefixes['bookings']}
    for fragment in plan['fragments']:
        actual_fragment = physical.get(fragment['consumer_id'])
        if actual_fragment is None or actual_fragment['cash_state'] != 'BOOKED':
            raise ValueError('planned physical fragment lacks economic BOOKED confirmation')
        for key in ('kind', 'client_id', 'order_id', 'requested_contracts', 'cumulative_filled_contracts',
                'closed_contracts', 'observed_remaining_contracts', 'reporting_snapshot', 'reporting_origin',
                'native_fill_ms', 'execution_price', 'execution_fee_usdt', 'execution_evidence_sha256',
                'accounting_basis'):
            if canonical(actual_fragment[key]) != canonical(fragment[key]):
                raise ValueError('completed original physical fragment changed')
        trade = trades[fragment['order_id']]
        key = dict(trade_id=trade['id'], payload_sha256=digest({k: trade[k] for k in TRADE_FIELDS}))
        if (canonical(actual_fragment['trade_key']) != canonical(key)
                or actual_fragment['cash_cost'] != fragment['funding_cost_decimal']
                or actual_fragment['cash_policy'] != header['policy_id']
                or actual_fragment['observed_close_time'] != trade['sell_time']):
            raise ValueError('completed BOOKED data differs from actual retained SQL record')
    reference = dict(schema=1, scope=runtime_scope, entry_id=carrier['entry_id'],
        batch_sha256=descriptor['batch_sha256'], plan_sha256=descriptor['durable_ref']['plan_sha256'],
        prior_carrier_revision=carrier['revision'], actual_bookings_sha256=prefixes['bookings_sha256'],
        actual_events_sha256=prefixes['events_sha256'], held_carrier_sha256=digest(carrier))
    canonical(reference, 4096)
    return reference


def read_futrend_completed_batch_db(*, runtime_scope, symbol, expected_row, expected_claim_extra):
    """Read complete actual economics before State retires this immutable batch.

    It proves complete retained records and their physical BOOKED keys, not an
    original insert ACK, receipt delivery, source qualification or availability.
    """
    native_carrier=expected_row.get('futures_physical_close_pending_v1') if type(expected_row) is dict else None
    native_batch=native_carrier.get('batch') if type(native_carrier) is dict else None
    if type(native_batch) is dict and native_batch.get('schema')==2:
        from core.futrend_cash_publication_sql_v1 import read_native_completed_batch_db
        return read_native_completed_batch_db(runtime_scope=runtime_scope,symbol=symbol,
            expected_row=expected_row,expected_claim_extra=expected_claim_extra)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('completed-batch reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        fence = actual['row'].get('futrend_cash_abort_fence_v1')
        if fence is not None:
            _verify_futrend_cash_abort_fence_reference_db(conn, fence,
                runtime_scope=runtime_scope, entry_id=actual['carrier']['entry_id'])
        result = _futrend_completed_batch_reference_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, actual=actual)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('completed-batch snapshot remains active after commit')
        return result
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual completed FUTREND cash batch read')
        raise


def _is_futrend_completed_batch_mirror_db(conn, previous, incoming, *, runtime_scope, symbol):
    """Verify a retire postimage against actual held SQL claim and full economics."""
    native_marker=incoming.get('futrend_cash_retired_batch_v1')
    if type(native_marker) is dict and native_marker.get('schema')==2:
        if native_marker==previous.get('futrend_cash_retired_batch_v1'):return False
        from core.futrend_cash_publication_sql_v1 import is_native_marker_mirror_db
        return is_native_marker_mirror_db(conn,previous,incoming,runtime_scope=runtime_scope,symbol=symbol,kind='completion2')
    from trading.futures_physical_close_pending import FIELD, RETIRED_FIELD, retire_completed_cash_batch
    from trading.futrend_cash_batch_plan import canonical
    if not conn.in_transaction:
        raise ValueError('completed-batch mirror requires actual claim write transaction')
    checkpoint = incoming.get(RETIRED_FIELD)
    if checkpoint is None or canonical(checkpoint) == canonical(previous.get(RETIRED_FIELD)):
        return False
    if FIELD not in previous or FIELD not in incoming:
        raise ValueError('retired-batch DATA cannot recreate an absent original claim')
    actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol)
    if canonical(actual['row']) != canonical(previous):
        raise ValueError('completed-batch mirror preimage is not the actual SQL claim')
    proven = _futrend_completed_batch_reference_db(conn, runtime_scope=runtime_scope,
        symbol=symbol, actual=actual)
    if canonical(checkpoint) != canonical(proven):
        raise ValueError('retire checkpoint differs from actual complete financial prefix')
    patch = retire_completed_cash_batch(previous,
        expected_revision=previous[FIELD]['revision'], completion_checkpoint=proven,
        bot_name='FUTREND', mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
    if any(canonical(incoming.get(key)) != canonical(value) for key, value in patch.items()):
        raise ValueError('retired-batch SQL mirror differs from exact pure postimage')
    excluded = set(patch) | {'highest', 'last_price'}
    if canonical({k: v for k, v in previous.items() if k not in excluded}, 128 * 1024) != canonical(
            {k: v for k, v in incoming.items() if k not in excluded}, 128 * 1024):
        raise ValueError('retire mirror changed another original position field')
    return True

"""B-only immutable private-PID closed generation and atomic claim finalizer.

Economic SQL facts never imply optional receipt delivery or historical label
availability. This table is not an OPEN-claim snapshot or a replacement source.
"""

_FUTREND_ANCHOR_FIELDS = frozenset(('schema', 'scope_sha256', 'venue', 'entry_id',
    'position_id', 'symbol', 'position_type', 'entry_identity', 'entry_identity_sha256',
    'source_policy_sha256', 'physical_set_sha256', 'terminal_physical_revision',
    'final_close_time', 'final_native_fill_ms', 'final_observation_interval_ms',
    'bookings_sha256', 'cash_events_sha256_at_cleanup', 'carrier_sha256_at_cleanup',
    'closing_plan_sha256', 'closing_batch_sha256', 'anchor_payload_sha256'))


def _validate_futrend_closed_cash_anchor_payload_db(value):
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import shape, canonical, digest, integer, hash_text, token, stamp
    from trading.original_position_identity import normalize_entry_position_identity
    shape(value, _FUTREND_ANCHOR_FIELDS)
    canonical(value, 32768)
    integer(value['schema'], 1, 1)
    if value['venue'] != 'mexc' or value['position_type'] != 'LONG':
        raise ValueError('original private FUTREND closed position scope required')
    token(value['entry_id'], 64); token(value['position_id'], 128); token(value['symbol'], 24)
    if _base_symbol(value['symbol']) != value['symbol']:
        raise ValueError('canonical closed anchor base symbol required')
    for key in ('scope_sha256', 'entry_identity_sha256', 'source_policy_sha256',
            'physical_set_sha256', 'bookings_sha256', 'cash_events_sha256_at_cleanup',
            'carrier_sha256_at_cleanup', 'closing_plan_sha256', 'closing_batch_sha256', 'anchor_payload_sha256'):
        hash_text(value[key])
    integer(value['terminal_physical_revision'], 1)
    integer(value['final_native_fill_ms'], 1)
    stamp(value['final_close_time'])
    interval = value['final_observation_interval_ms']
    if type(interval) is not list or len(interval) != 2:
        raise ValueError('actual final observation interval required')
    integer(interval[0], 1); integer(interval[1], interval[0])
    if value['final_native_fill_ms'] > interval[1]:
        raise ValueError('native final fill exceeds actual observation upper bound')
    identity = value['entry_identity']
    if type(identity) is not dict:
        raise ValueError('complete original private identity required')
    normalized = normalize_entry_position_identity(identity, entry_id=value['entry_id'],
        symbol=value['symbol'] + '/USDT:USDT', contract_size=identity.get('contract_size'))
    if (canonical(normalized) != canonical(identity)
            or identity['identity_sha256'] != value['entry_identity_sha256']
            or identity['position_id'] != value['position_id']):
        raise ValueError('closed anchor original identity differs')
    if digest({k: v for k, v in value.items() if k != 'anchor_payload_sha256'}) != value['anchor_payload_sha256']:
        raise ValueError('closed anchor immutable payload hash differs')
    return deepcopy(value)


def _create_futrend_closed_cash_anchor_schema_db(conn):
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_closed_cash_anchors_v1 (
        anchor_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL, position_id TEXT NOT NULL, symbol TEXT NOT NULL,
        anchor_payload_sha256 TEXT NOT NULL UNIQUE CHECK(length(anchor_payload_sha256)=64),
        anchor_payload_json TEXT NOT NULL CHECK(length(CAST(anchor_payload_json AS BLOB))<=32768),
        UNIQUE(scope_sha256,entry_id))''')
    for operation in ('UPDATE', 'DELETE'):
        conn.execute(f'''CREATE TRIGGER IF NOT EXISTS futrend_closed_cash_anchors_v1_no_{operation.lower()}
            BEFORE {operation} ON futrend_closed_cash_anchors_v1
            BEGIN SELECT RAISE(ABORT,'immutable closed FUTREND cash anchor'); END''')


def _read_futrend_closed_cash_anchor_row_db(conn, *, runtime_scope, symbol, entry_id):
    from trading.futrend_cash_batch_plan import digest, integer, canonical
    if not conn.in_transaction:
        raise ValueError('actual closed anchor snapshot required')
    rows = conn.execute('''SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,
        anchor_payload_sha256,CASE WHEN length(CAST(anchor_payload_json AS BLOB))<=32768
        THEN anchor_payload_json END FROM futrend_closed_cash_anchors_v1
        WHERE scope_sha256=? AND entry_id=? LIMIT 2''', (digest(runtime_scope), entry_id)).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous actual closed anchor generation')
    row = tuple(rows[0])
    body = _validate_futrend_closed_cash_anchor_payload_db(_batch_plan_json_db(row[6], 32768))
    if (tuple(body[key] for key in ('scope_sha256', 'entry_id', 'position_id', 'symbol', 'anchor_payload_sha256'))
            != row[1:6] or body['symbol'] != symbol or body['scope_sha256'] != digest(runtime_scope)
            or runtime_scope.get('bot') != 'FUTREND' or runtime_scope.get('mode') != 'LIVE'
            or body['venue'] != runtime_scope.get('venue')):
        raise ValueError('actual closed anchor index/context differs from immutable body')
    integer(row[0], 1)
    canonical(body, 32768)
    return dict(body, anchor_id=row[0])


def _verify_futrend_anchor_closing_records_db(conn, anchor, *, runtime_scope):
    from trading.futrend_cash_batch_plan import digest, canonical
    descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, anchor['closing_batch_sha256'])
    header = plan['header']
    if (digest(plan) != anchor['closing_plan_sha256']
            or canonical(header['scope']) != canonical(runtime_scope)
            or any(header[k] != anchor[k] for k in ('entry_id', 'position_id', 'symbol',
                'position_type', 'entry_identity_sha256', 'physical_set_sha256', 'source_policy_sha256'))
            or header['physical_revision'] != anchor['terminal_physical_revision']
            or canonical(plan['source_facts']['entry_identity']) != canonical(anchor['entry_identity'])):
        raise ValueError('actual closing plan differs from immutable anchor')
    _select_futrend_cash_batch_plan_db(conn, plan, inserting=False)
    prefixes = _read_futrend_batch_prefixes_db(conn, header)
    ids = {payment['event_id'] for payment in plan['payments']}
    closing_events = [event for event in prefixes['events'] if event['event_id'] in ids]
    closing = dict(bookings=prefixes['bookings'], events=closing_events,
        bookings_sha256=digest(prefixes['bookings']), events_sha256=digest(closing_events))
    if (closing['bookings_sha256'] != anchor['bookings_sha256']
            or closing['events_sha256'] != anchor['cash_events_sha256_at_cleanup']
            or {event['event_id'] for event in closing_events} != ids
            or {trade['exchange_order_id'] for trade in closing['bookings']}
                != {fragment['order_id'] for fragment in plan['fragments']}):
        raise ValueError('actual original closing financial prefix differs')
    _validate_futrend_batch_actual_prefix_db(conn, plan, closing, batch=descriptor)
    return plan, prefixes


def finalize_futrend_closed_cash_anchor_db(*, runtime_scope, symbol, expected_row,
        expected_claim_extra, expected_claim_sha256, expected_carrier_sha256,
        expected_bookings_sha256, expected_events_sha256):
    """Atomic actual anchor INSERT, original reservation release and claim DELETE."""
    from trading.futrend_cash_batch_plan import digest, canonical, hash_text, physical_set_sha256
    from trading.original_position_identity import normalize_entry_position_identity
    for value in (expected_claim_sha256, expected_carrier_sha256, expected_bookings_sha256, expected_events_sha256):
        hash_text(value)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed anchor finalizer refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN IMMEDIATE')
        actual = _read_futrend_actual_cash_claim_db(conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        row, carrier = actual['row'], actual['carrier']
        if actual['claim_sha256'] != expected_claim_sha256 or digest(carrier) != expected_carrier_sha256:
            raise ValueError('actual terminal claim/carrier CAS differs')
        if row.get('futrend_cash_abort_fence_v1') is not None:
            _verify_futrend_cash_abort_fence_reference_db(conn, row['futrend_cash_abort_fence_v1'],
                runtime_scope=runtime_scope, entry_id=carrier['entry_id'])
        if (carrier['remaining_contracts'] != 0 or not carrier['fragments']
                or row.get('verified_flat_pending_accounting') is not True
                or any(fragment['cash_state'] != 'BOOKED' for fragment in carrier['fragments'])
                or any(row.get(key) is not None for key in ('futrend_exit_reporting_v1',
                    'partial_exit_client_order_id', 'full_exit_client_order_id'))
                or row.get('accounting_pending_partials')):
            raise ValueError('terminal generation still has physical/financial/intent work')
        completed = _futrend_completed_batch_reference_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, actual=actual)
        if (completed['actual_bookings_sha256'] != expected_bookings_sha256
                or completed['actual_events_sha256'] != expected_events_sha256):
            raise ValueError('actual terminal trade/event prefix CAS differs')
        descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, completed['batch_sha256'])
        if (plan['header']['physical_revision'] != carrier['physical_revision']
                or plan['header']['physical_set_sha256'] != physical_set_sha256(carrier)
                or len(plan['fragments']) != len(carrier['fragments'])):
            raise ValueError('terminal anchor needs the complete final physical plan')
        identity = normalize_entry_position_identity(row.get('entry_position_identity_v1'),
            entry_id=carrier['entry_id'], symbol=carrier['symbol'], contract_size=carrier['contract_size'])
        last = carrier['fragments'][-1]
        anchor = dict(schema=1, scope_sha256=digest(runtime_scope), venue=runtime_scope['venue'],
            entry_id=carrier['entry_id'], position_id=identity['position_id'], symbol=symbol,
            position_type=carrier['position_type'], entry_identity=identity,
            entry_identity_sha256=identity['identity_sha256'], source_policy_sha256=plan['header']['source_policy_sha256'],
            physical_set_sha256=physical_set_sha256(carrier), terminal_physical_revision=carrier['physical_revision'],
            final_close_time=last['observed_close_time'], final_native_fill_ms=last['native_fill_ms'],
            final_observation_interval_ms=last['execution_observed_interval_ms'],
            bookings_sha256=completed['actual_bookings_sha256'], cash_events_sha256_at_cleanup=completed['actual_events_sha256'],
            carrier_sha256_at_cleanup=digest(carrier), closing_plan_sha256=completed['plan_sha256'],
            closing_batch_sha256=completed['batch_sha256'])
        anchor['anchor_payload_sha256'] = digest(anchor)
        anchor = _validate_futrend_closed_cash_anchor_payload_db(anchor)
        if _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
                symbol=symbol, entry_id=carrier['entry_id']) is not None:
            raise ValueError('closed anchor conflicts with a recreated active generation')
        if conn.execute('SELECT anchor_id FROM main.futrend_native_terminal_anchors_v1 WHERE scope_sha256=? AND entry_id=?',
                (anchor['scope_sha256'],anchor['entry_id'])).fetchone() is not None:
            raise ValueError('native terminal anchor already owns this actual generation')
        conn.execute('''INSERT INTO futrend_closed_cash_anchors_v1
            (scope_sha256,entry_id,position_id,symbol,anchor_payload_sha256,anchor_payload_json)
            VALUES (?,?,?,?,?,?)''', (anchor['scope_sha256'], anchor['entry_id'], anchor['position_id'], symbol,
                anchor['anchor_payload_sha256'], canonical(anchor, 32768).decode('utf8')))
        persisted = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, entry_id=carrier['entry_id'])
        _verify_futrend_anchor_closing_records_db(conn, persisted, runtime_scope=runtime_scope)
        if not _release_active_reservation_for_claim_db(conn, bot_name='FUTREND', symbol=symbol, entry_id=carrier['entry_id']):
            raise ValueError('original matching reservation release failed')
        removed = conn.execute("DELETE FROM bot_open_positions WHERE bot_name='FUTREND' AND symbol=? AND state='OPEN'", (symbol,))
        if removed.rowcount != 1:
            raise ValueError('actual matching terminal claim deletion failed')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed anchor finalizer transaction remains active')
        return persisted
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'original closed FUTREND cash anchor finalizer')
        raise



def _assert_native_terminal_guard_indexes_db(conn):
    """Exact small metadata only inside existing guards; no runtime DDL."""
    expected=(
        ('idx_futrend_native_terminal_anchor_entry_v1','futrend_native_terminal_anchors_v1',
         'CREATE INDEX idx_futrend_native_terminal_anchor_entry_v1 ON futrend_native_terminal_anchors_v1(entry_id,anchor_id)'),
        ('idx_futrend_native_terminal_anchor_symbol_v1','futrend_native_terminal_anchors_v1',
         'CREATE INDEX idx_futrend_native_terminal_anchor_symbol_v1 ON futrend_native_terminal_anchors_v1(symbol,anchor_id)'),
        ('idx_futrend_native_anchor_trade_order_v1','trades',
         'CREATE INDEX idx_futrend_native_anchor_trade_order_v1 ON trades(exchange_order_id,bot_name,COALESCE(is_sim,0),COALESCE(is_futures,0),entry_id,id)'))
    if not conn.in_transaction:raise ValueError('actual terminal guard transaction required')
    for name,table,ddl in expected:
        row=conn.execute("SELECT type,tbl_name,CASE WHEN length(CAST(sql AS BLOB))<=1024 THEN sql END "
            'FROM main.sqlite_master WHERE name=?',(name,)).fetchone()
        if row is None or tuple(row)!=('index',table,ddl):
            raise ValueError('actual native terminal guard index differs')


def _assert_no_native_terminal_generation_db(conn,*,symbol,entry_id=None,exchange_order_id=None):
    _assert_native_terminal_guard_indexes_db(conn)
    query=('SELECT anchor_id FROM main.futrend_native_terminal_anchors_v1 '
        'INDEXED BY idx_futrend_native_terminal_anchor_entry_v1 WHERE entry_id=? LIMIT 1')
    if not entry_id:
        found=conn.execute('SELECT anchor_id FROM main.futrend_native_terminal_anchors_v1 '
            'INDEXED BY idx_futrend_native_terminal_anchor_symbol_v1 WHERE symbol=? LIMIT 1',(_base_symbol(symbol),)).fetchone()
    else:found=conn.execute(query,(entry_id,)).fetchone()
    if found is not None:raise ValueError('native terminal generation requires its original late-settlement path')
    if exchange_order_id is not None:
        rows=conn.execute('SELECT CASE WHEN length(CAST(entry_id AS BLOB))<=256 THEN entry_id END '
            'FROM main.trades INDEXED BY idx_futrend_native_anchor_trade_order_v1 '
            "WHERE exchange_order_id=? AND bot_name='FUTREND' AND COALESCE(is_sim,0)=0 "
            'AND COALESCE(is_futures,0)=1 ORDER BY entry_id,id LIMIT 129',(exchange_order_id,)).fetchall()
        if len(rows)>128:raise ValueError('actual native order generation inventory exceeds physical bound')
        for row in rows:
            if type(row[0]) is not str:raise ValueError('actual bounded native order entry required')
            if conn.execute(query,(row[0],)).fetchone() is not None:
                raise ValueError('actual native terminal order belongs to a finalized generation')


def finalize_futrend_native_terminal_anchor_db(*,runtime_scope,symbol,expected_row,expected_claim_extra,
        expected_claim_sha256,expected_carrier_sha256,expected_bookings_sha256,expected_events_sha256):
    from core.futrend_native_terminal_v1 import finalize_actual_native_terminal_anchor_db
    return finalize_actual_native_terminal_anchor_db(runtime_scope=runtime_scope,symbol=symbol,
        expected_row=expected_row,expected_claim_extra=expected_claim_extra,expected_claim_sha256=expected_claim_sha256,
        expected_carrier_sha256=expected_carrier_sha256,expected_bookings_sha256=expected_bookings_sha256,
        expected_events_sha256=expected_events_sha256)


def read_futrend_native_closed_cash_source_snapshot_db(*,runtime_scope,symbol,entry_id,expected_anchor_sha256):
    from core.futrend_native_terminal_v1 import read_actual_native_closed_cash_source_snapshot_db
    return read_actual_native_closed_cash_source_snapshot_db(runtime_scope=runtime_scope,symbol=symbol,
        entry_id=entry_id,expected_anchor_sha256=expected_anchor_sha256)


def read_next_futrend_native_terminal_anchor_db(*,runtime_scope,after_anchor_id=0):
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_terminal_v1 as terminal
    from trading.native_training_qualification import _origin
    specs=(('core.futrend_cash_publication_sql_v1','verify_schema23'),
        ('core.futrend_native_terminal_v1','read_next_actual_native_terminal_anchor_db'),
        ('core.futrend_native_terminal_v1','read_actual_native_terminal_anchor_db'),
        ('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data'),
        ('core.futrend_cash_publication_sql_v1','_read_transaction'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'))
    proofs=tuple(_origin(module,name) for module,name in specs)
    conn=get_connection();primary=None
    try:
        def read():
            if publication.verify_schema23(conn) is not True:raise ValueError('actual native terminal schema unavailable')
            return terminal.read_next_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,after_anchor_id=after_anchor_id)
        return publication._read_transaction(conn,read)
    except BaseException as error:primary=error;raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):raise RuntimeError('native selector cleanup unconfirmed')
            if any(not proof.matches(fn) for fn,proof in proofs):raise ValueError('actual native terminal selector source changed')
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'Native terminal selector POST: '+type(cleanup).__name__)
            except BaseException:pass


def _read_finalized_native_cash_anchor_db(*,runtime_scope,symbol,expected_row,carrier):
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_native_terminal_v1 as terminal
    from trading.futrend_cash_batch_plan import digest
    from trading.futures_physical_close_pending import validate_retired_batch_checkpoint
    from trading.native_training_qualification import _origin
    marker=expected_row.get('futrend_cash_retired_batch_v1')
    if type(marker) is not dict or marker.get('schema')!=2:return None
    validate_retired_batch_checkpoint(marker,row=expected_row,runtime_scope=runtime_scope)
    specs=(('core.futrend_cash_publication_sql_v1','verify_schema23'),
        ('core.futrend_native_terminal_v1','read_actual_native_terminal_anchor_db'),
        ('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data'),
        ('core.futrend_cash_publication_sql_v1','_read_transaction'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'))
    proofs=tuple(_origin(module,name) for module,name in specs)
    conn=get_connection();primary=None
    try:
        def read():
            if publication.verify_schema23(conn) is not True:raise ValueError('actual native finalized schema unavailable')
            anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=runtime_scope,symbol=symbol,entry_id=carrier['entry_id'])
            if anchor is None:return None
            if (carrier['remaining_contracts']!=0 or carrier['batch'] is not None
                    or digest(carrier)!=anchor['carrier_sha256'] or marker['publication_sha256']!=anchor['publication_sha256']
                    or digest(marker)!=anchor['checkpoint_sha256']):
                raise ValueError('actual native finalized carrier/completion differs')
            legacy=conn.execute('SELECT anchor_id FROM main.futrend_closed_cash_anchors_v1 '
                'WHERE scope_sha256=? AND entry_id=? LIMIT 1',(digest(runtime_scope),carrier['entry_id'])).fetchone()
            if legacy is not None:raise ValueError('native and legacy terminal generation conflict')
            rows=_select_futrend_owned_claim_rows_db(conn,symbol=symbol)
            if len(rows)>1:raise ValueError('ambiguous claim after native finalization')
            for row in rows:
                extra=_strict_claim_extra_object(row['extra_json'])
                if extra is None or extra.get('entry_id')==carrier['entry_id']:
                    raise ValueError('native finalized generation was not actually released')
            return anchor
        return publication._read_transaction(conn,read)
    except BaseException as error:primary=error;raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):raise RuntimeError('native finalized read cleanup unconfirmed')
            if any(not proof.matches(fn) for fn,proof in proofs):raise ValueError('actual native finalized reader source changed')
        except BaseException as cleanup:
            if primary is None:raise
            try:BaseException.add_note(primary,'Native finalized reader POST: '+type(cleanup).__name__)
            except BaseException:pass

def _assert_no_closed_futrend_generic_trade_db(conn, *, symbol, entry_id, exchange_order_id):
    """Closed generations stay protected after their active claim is deleted."""
    if not conn.in_transaction:
        raise ValueError('closed generation guard requires actual write transaction')
    _assert_no_native_terminal_generation_db(conn,symbol=symbol,entry_id=entry_id,exchange_order_id=exchange_order_id)
    base = _base_symbol(symbol)
    if not entry_id:
        found = conn.execute('''SELECT anchor_id FROM futrend_closed_cash_anchors_v1
            WHERE symbol=? LIMIT 1''', (base,)).fetchone()
    else:
        found = conn.execute('''SELECT anchor_id FROM futrend_closed_cash_anchors_v1
            WHERE entry_id=? OR (? IS NOT NULL AND entry_id IN
                (SELECT entry_id FROM trades WHERE bot_name='FUTREND'
                 AND exchange_order_id=? AND COALESCE(is_sim,0)=0 AND COALESCE(is_futures,0)=1))
            LIMIT 1''', (entry_id, exchange_order_id, exchange_order_id)).fetchone()
    if found is not None:
        raise ValueError('closed FUTREND generation requires the original typed late-settlement writer')


def _assert_no_closed_futrend_claim_recreation_db(conn, *, bot_name, symbol, incoming_row):
    if bot_name != 'FUTREND' or incoming_row.get('entry_id') is None:
        return
    if not conn.in_transaction:
        raise ValueError('closed generation claim guard requires actual write transaction')
    _assert_no_native_terminal_generation_db(conn,symbol=symbol,entry_id=incoming_row['entry_id'])
    found = conn.execute('''SELECT anchor_id FROM futrend_closed_cash_anchors_v1
        WHERE entry_id=? LIMIT 1''', (incoming_row['entry_id'],)).fetchone()
    if found is not None:
        raise ValueError('finalized original cash generation cannot recreate an active claim')


def read_futrend_finalized_cash_anchor_db(*, runtime_scope, symbol, expected_row):
    """Actual finalized generation lookup for exact JSON cleanup and restart.

    A missing anchor returns None; a conflicting anchor/claim/body raises. This
    is explicitly a closed-generation proof, never an invented OPEN snapshot.
    """
    from trading.futrend_cash_batch_plan import digest
    from trading.futures_physical_close_pending import FIELD, validate_physical_pending
    carrier = validate_physical_pending(expected_row[FIELD], row=expected_row, bot_name='FUTREND',
        mode_is_sim=False, symbol=symbol, runtime_scope=runtime_scope)
    native=_read_finalized_native_cash_anchor_db(runtime_scope=runtime_scope,symbol=symbol,expected_row=expected_row,carrier=carrier)
    if native is not None:return native
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('finalized anchor reader refuses borrowed transaction')
    started = False
    try:
        started = True
        conn.execute('BEGIN')
        anchor = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, entry_id=carrier['entry_id'])
        if anchor is not None:
            if carrier['remaining_contracts'] != 0 or digest(carrier) != anchor['carrier_sha256_at_cleanup']:
                raise ValueError('stale JSON is not the exact finalized physical carrier')
            _verify_futrend_anchor_closing_records_db(conn, anchor, runtime_scope=runtime_scope)
            rows = conn.execute('''SELECT CASE WHEN length(CAST(extra_json AS BLOB))<=65536
                THEN extra_json ELSE '' END FROM bot_open_positions WHERE bot_name='FUTREND'
                AND (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!'
                    OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') LIMIT 2''',
                _literal_symbol_match_params(_base_symbol(symbol))).fetchall()
            if len(rows) > 1:
                raise ValueError('ambiguous claim after actual anchor finalization')
            for record in rows:
                extra = _strict_claim_extra_object(record[0])
                if extra is None or extra.get('entry_id') == carrier['entry_id']:
                    raise ValueError('finalized generation was not actually released')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('finalized anchor snapshot remains active')
        return anchor
    except BaseException as exc:
        if started:
            _rollback_transaction_preserving(conn, exc, 'actual finalized FUTREND anchor read')
        raise

"""Actual immutable ClosedAnchor plans and atomic late settlement; B-only.

Closed generations deliberately do not acquire an OPEN claim, carrier revision,
invented WAL, trade or historical availability. Source capture is independent.
"""


def _create_futrend_closed_cash_plan_schema_db(conn):
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_closed_cash_plans_v1 (
        plan_sha256 TEXT PRIMARY KEY CHECK(length(plan_sha256)=64),
        anchor_id INTEGER NOT NULL REFERENCES futrend_closed_cash_anchors_v1(anchor_id),
        anchor_payload_sha256 TEXT NOT NULL CHECK(length(anchor_payload_sha256)=64),
        initial_events_sha256 TEXT NOT NULL CHECK(length(initial_events_sha256)=64),
        batch_sha256 TEXT NOT NULL UNIQUE CHECK(length(batch_sha256)=64),
        plan_json TEXT NOT NULL CHECK(length(CAST(plan_json AS BLOB))<=8388608),
        descriptor_json TEXT NOT NULL CHECK(length(CAST(descriptor_json AS BLOB))<=16384),
        UNIQUE(anchor_id,initial_events_sha256))''')
    for operation in ('UPDATE', 'DELETE'):
        conn.execute(f'''CREATE TRIGGER IF NOT EXISTS futrend_closed_cash_plans_v1_no_{operation.lower()}
            BEFORE {operation} ON futrend_closed_cash_plans_v1
            BEGIN SELECT RAISE(ABORT,'immutable closed FUTREND payment plan'); END''')


def _read_futrend_closed_cash_plan_rows_db(conn, *, anchor, initial_events_sha256=None, batch_sha256=None):
    from trading.futrend_cash_batch_plan import digest, canonical, hash_text
    from trading.futrend_closed_cash_plan import closed_cash_batch_descriptor
    if not conn.in_transaction or (initial_events_sha256 is None) == (batch_sha256 is None):
        raise ValueError('one actual closed plan selection key required')
    field, key = ('initial_events_sha256', initial_events_sha256) if batch_sha256 is None else ('batch_sha256', batch_sha256)
    hash_text(key)
    rows = conn.execute(f'''SELECT plan_sha256,anchor_payload_sha256,initial_events_sha256,batch_sha256,
        CASE WHEN length(CAST(plan_json AS BLOB))<=8388608 THEN plan_json END,
        CASE WHEN length(CAST(descriptor_json AS BLOB))<=16384 THEN descriptor_json END
        FROM futrend_closed_cash_plans_v1 WHERE anchor_id=? AND {field}=? LIMIT 2''',
        (anchor['anchor_id'], key)).fetchall()
    from core.futrend_cash_orphan_sql import resolve_closed_rows
    rows = resolve_closed_rows(conn, anchor=anchor, initial_events_sha256=initial_events_sha256,
        batch_sha256=batch_sha256, original_rows=rows)
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous actual closed plan selection')
    row = tuple(rows[0])
    plan = _batch_plan_json_db(row[4], 8388608)
    descriptor = _batch_plan_json_db(row[5], 16384)
    expected = closed_cash_batch_descriptor(plan)
    if (digest(plan) != row[0] or plan['header']['anchor_payload_sha256'] != row[1]
            or row[1] != anchor['anchor_payload_sha256']
            or plan['header']['initial_events_sha256'] != row[2]
            or expected['batch_sha256'] != row[3] or canonical(expected) != canonical(descriptor)):
        raise ValueError('actual closed plan index/body/descriptor differs')
    return dict(plan=plan, descriptor=descriptor)


def _read_futrend_closed_cash_context_db(conn, *, runtime_scope, symbol, entry_id):
    from trading.futrend_cash_batch_plan import canonical
    from trading.original_position_identity import normalize_entry_position_identity
    anchor = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
        symbol=_base_symbol(symbol), entry_id=entry_id)
    if anchor is None:
        raise ValueError('actual finalized anchor required for late settlement')
    # A newer generation may coexist, but cannot be treated as this old PID.
    claims = conn.execute('''SELECT CASE WHEN length(CAST(position_type AS BLOB))<=5 THEN position_type END,
        CASE WHEN length(CAST(extra_json AS BLOB))<=65536
        THEN extra_json ELSE '' END FROM bot_open_positions WHERE bot_name='FUTREND'
        AND (UPPER(TRIM(symbol))=? OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!'
        OR UPPER(TRIM(symbol)) LIKE ? ESCAPE '!') LIMIT 2''',
        _literal_symbol_match_params(_base_symbol(symbol))).fetchall()
    if len(claims) > 1:
        raise ValueError('ambiguous current symbol claims during closed settlement')
    for row in claims:
        side, extra = row[0], _strict_claim_extra_object(row[1])
        if side not in ('LONG', 'SHORT'):
            raise ValueError('actual current claim position side is invalid')
        if extra is None or extra.get('entry_id') == anchor['entry_id']:
            raise ValueError('closed generation has an invalid or recreated active claim')
        identity_expected = dict(entry_id=extra.get('entry_id'),
            symbol=anchor['symbol'] + '/USDT:USDT', position_side=side)
        if 'entry_contract_size' in extra:
            identity_expected['contract_size'] = extra['entry_contract_size']
        elif 'contract_size' in extra:
            identity_expected['contract_size'] = extra['contract_size']
        identity = normalize_entry_position_identity(extra.get('entry_position_identity_v1'), **identity_expected)
        if 'entry_contract_size' in extra and 'contract_size' in extra:
            normalize_entry_position_identity(identity, contract_size=extra['contract_size'])
        if canonical(identity) != canonical(extra.get('entry_position_identity_v1')):
            raise ValueError('current claim private identity is not its original normalized generation')
        if identity['position_id'] == anchor['position_id']:
            raise ValueError('current claim reuses the finalized private PID')
    return _verify_futrend_closed_cash_history_db(conn, anchor, runtime_scope=runtime_scope)


def _verify_futrend_closed_cash_history_db(conn, anchor, *, runtime_scope):
    """Prove immutable recorded economics independently of a newer live claim."""
    from trading.futrend_cash_batch_plan import canonical, digest
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan
    closing_plan, prefixes = _verify_futrend_anchor_closing_records_db(conn, anchor, runtime_scope=runtime_scope)
    original_ids = {p['event_id'] for p in closing_plan['payments']}
    initial = [r for r in prefixes['events'] if r['event_id'] in original_ids]
    if prefixes['events'][:len(initial)] != initial:
        raise ValueError('actual closing event prefix is no longer an ordered prefix')
    retained = {p['event_id']: p for p in closing_plan['payments']}
    cursor = len(initial)
    seen_batches = set()
    while cursor < len(prefixes['events']):
        first = prefixes['events'][cursor]
        batch_key = first['batch_sha256']
        if batch_key in seen_batches:
            raise ValueError('closed atomic settlement batch was interleaved')
        seen_batches.add(batch_key)
        stored = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, batch_sha256=batch_key)
        if stored is None:
            raise ValueError('actual late event has no immutable closed source plan')
        plan, descriptor = stored['plan'], stored['descriptor']
        validate_closed_cash_plan(plan, anchor=anchor, closing_plan=closing_plan,
            actual_bookings=prefixes['bookings'], actual_events=initial, retained_payments=retained)
        fresh = [p for p in plan['payments'] if not p['committed_at_plan_start']]
        if not fresh:
            raise ValueError('actual closed batch cannot manufacture an empty commit')
        expected = [_futrend_cash_event_payload_db(plan, descriptor, p) for p in fresh]
        actual = prefixes['events'][cursor:cursor + len(expected)]
        if len(actual) != len(expected):
            raise ValueError('actual closed settlement batch is incomplete')
        for payload, record in zip(expected, actual):
            if (record['trade_id'] is not None or record['batch_sha256'] != batch_key
                    or record['canonical_payload_sha256'] != digest(payload)
                    or canonical({key: record[key] for key in payload}) != canonical(payload)):
                raise ValueError('actual closed settlement differs from immutable source plan')
        initial.extend(actual)
        retained = {p['event_id']: p for p in plan['payments']}
        cursor += len(actual)
    return dict(anchor=anchor, closing_plan=closing_plan, prefixes=prefixes, retained_payments=retained)


def _futrend_closed_snapshot_data_db(context, runtime_scope):
    from copy import deepcopy
    return deepcopy(dict(schema=1, kind='actual_futrend_closed_cash_source_snapshot_v1',
        scope=runtime_scope, anchor=context['anchor'], entry_identity=context['anchor']['entry_identity'],
        closing_plan=context['closing_plan'], retained_payments=context['retained_payments'], **context['prefixes']))


def read_futrend_closed_cash_source_snapshot_db(*, runtime_scope, symbol, entry_id):
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed source snapshot refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        context = _read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        result = _futrend_closed_snapshot_data_db(context, runtime_scope)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed source snapshot remains active')
        return result
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND source snapshot')
        raise


def read_next_futrend_closed_cash_anchor_db(*, runtime_scope, after_anchor_id=0):
    """One actual scoped generation for fair polling, including after JSON removal.

    This bounded inventory read is not the subsequent complete source snapshot.
    The caller keeps its cursor; wraparound never fabricates an active claim.
    """
    from trading.futrend_cash_batch_plan import digest, integer, shape, hash_text
    integer(after_anchor_id, 0)
    shape(runtime_scope, ('bot', 'mode', 'venue', 'account_scope'))
    hash_text(runtime_scope['account_scope'])
    if any(runtime_scope[k] != value for k, value in (('bot', 'FUTREND'), ('mode', 'LIVE'), ('venue', 'mexc'))):
        raise ValueError('actual original closed FUTREND runtime scope required')
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed anchor inventory refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        query = '''SELECT anchor_id,
            CASE WHEN length(CAST(entry_id AS BLOB))<=64 THEN entry_id END,
            CASE WHEN length(CAST(symbol AS BLOB))<=24 THEN symbol END
            FROM futrend_closed_cash_anchors_v1 WHERE scope_sha256=? AND anchor_id>?
            ORDER BY anchor_id LIMIT 1'''
        row = conn.execute(query, (digest(runtime_scope), after_anchor_id)).fetchone()
        if row is None and after_anchor_id:
            row = conn.execute(query, (digest(runtime_scope), 0)).fetchone()
        anchor = None
        if row is not None:
            integer(row[0], 1)
            if type(row[1]) is not str or type(row[2]) is not str:
                raise ValueError('actual closed anchor inventory exceeds scalar bounds')
            anchor = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
                symbol=row[2], entry_id=row[1])
            if anchor is None or anchor['anchor_id'] != row[0]:
                raise ValueError('actual closed anchor inventory index changed')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed inventory snapshot remains active')
        return anchor
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND anchor inventory')
        raise


def read_selected_futrend_closed_cash_plan_db(*, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, expected_events_sha256):
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed selection reader refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        context = _read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        if (context['anchor']['anchor_payload_sha256'] != expected_anchor_sha256
                or context['prefixes']['events_sha256'] != expected_events_sha256):
            raise ValueError('actual closed selection context changed')
        selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=context['anchor'],
            initial_events_sha256=context['prefixes']['events_sha256'])
        if selected is not None:
            validate_closed_cash_plan(selected['plan'], anchor=context['anchor'], closing_plan=context['closing_plan'],
                actual_bookings=context['prefixes']['bookings'], actual_events=context['prefixes']['events'],
                retained_payments=context['retained_payments'])
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed selection snapshot remains active')
        return selected
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND selection read')
        raise


def insert_futrend_closed_cash_plan_db(plan, *, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, expected_events_sha256):
    from trading.futrend_cash_batch_plan import digest, canonical
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan, closed_cash_batch_descriptor
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed plan writer refuses borrowed transaction')
    try:
        conn.execute('BEGIN IMMEDIATE')
        context = _read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        anchor, prefixes = context['anchor'], context['prefixes']
        if (anchor['anchor_payload_sha256'] != expected_anchor_sha256
                or prefixes['events_sha256'] != expected_events_sha256):
            raise ValueError('actual closed plan insertion context changed')
        plan = validate_closed_cash_plan(plan, anchor=anchor, closing_plan=context['closing_plan'],
            actual_bookings=prefixes['bookings'], actual_events=prefixes['events'],
            retained_payments=context['retained_payments'])
        if plan['header']['schema'] != 2:
            raise ValueError('new closed immutable plan insertion requires ActivityV2')
        if all(p['committed_at_plan_start'] for p in plan['payments']):
            raise ValueError('no new cash; do not occupy the next actual closed selection slot')
        descriptor = closed_cash_batch_descriptor(plan)
        selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, initial_events_sha256=expected_events_sha256)
        if selected is None:
            conn.execute('''INSERT INTO futrend_closed_cash_plans_v1
                (plan_sha256,anchor_id,anchor_payload_sha256,initial_events_sha256,batch_sha256,plan_json,descriptor_json)
                VALUES (?,?,?,?,?,?,?)''', (digest(plan), anchor['anchor_id'], expected_anchor_sha256,
                expected_events_sha256, descriptor['batch_sha256'], canonical(plan).decode('utf8'),
                canonical(descriptor).decode('utf8')))
            selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, initial_events_sha256=expected_events_sha256)
        if selected is None or canonical(selected['plan']) != canonical(plan):
            raise ValueError('immutable closed selection already holds another actual source plan')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed plan transaction remains active')
        return selected
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND plan insertion')
        raise


def commit_futrend_closed_cash_events_db(*, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, plan_sha256, batch_sha256):
    """Commit the complete selected late batch; recovery never remints an ACK."""
    from datetime import datetime, timezone
    import math
    from trading.futrend_cash_batch_plan import digest, decimal_text
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed settlement writer refuses borrowed transaction')
    try:
        conn.execute('BEGIN IMMEDIATE')
        context = _read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        anchor, prefixes = context['anchor'], context['prefixes']
        if anchor['anchor_payload_sha256'] != expected_anchor_sha256:
            raise ValueError('actual closed settlement anchor changed')
        selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, batch_sha256=batch_sha256)
        if selected is None or digest(selected['plan']) != plan_sha256:
            raise ValueError('actual selected immutable closed payment plan required')
        plan, descriptor = selected['plan'], selected['descriptor']
        existing = [r for r in prefixes['events'] if r['batch_sha256'] == batch_sha256]
        if existing:
            # The actual context has already proved complete atomic batches and
            # every retained payload against its original source/initial prefix.
            status, records = 'retained', existing
        else:
            from core.futrend_cash_orphan_sql import assert_new_closed_write_db
            assert_new_closed_write_db(conn, plan=plan, anchor=anchor, prefixes=prefixes)
            validate_closed_cash_plan(plan, anchor=anchor, closing_plan=context['closing_plan'],
                actual_bookings=prefixes['bookings'], actual_events=prefixes['events'],
                retained_payments=context['retained_payments'])
            fresh = [p for p in plan['payments'] if not p['committed_at_plan_start']]
            if not fresh:
                raise ValueError('new closed settlement requires an actual native payment')
            records = []
            for payment in fresh:
                stamp = datetime.fromtimestamp(payment['settle_time_ms'] / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
                day = utc_to_local_date_str(stamp)
                if not day or day != payment['economic_day']:
                    raise ValueError('actual original settlement economic day differs')
                exact_cost = decimal_text(payment['signed_cost_decimal'])
                sql_cost = float(exact_cost)
                if not math.isfinite(sql_cost) or (exact_cost != 0 and sql_cost == 0):
                    raise ValueError('native signed cost is not representable in original daily REAL')
                payload = _futrend_cash_event_payload_db(plan, descriptor, payment)
                records.append(_insert_futrend_cash_event_db(conn, payload, None))
                conn.execute('''INSERT INTO daily_pnl (bot_name,trade_date,total_profit,trade_count)
                    VALUES (?,?,?,0) ON CONFLICT(bot_name,trade_date) DO UPDATE SET
                    total_profit=total_profit+excluded.total_profit''', ('FUTREND', day, -sql_cost))
            status = 'committed'
            context = _read_futrend_closed_cash_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        prepared_events = ()
        acknowledge_futrend_closed_cash_event_observation = None
        if status == 'committed':
            try:
                from trading.original_persistence_receipts import (
                    prepare_futrend_closed_cash_event_observations, acknowledge_futrend_closed_cash_event_observation)
                observed = prepare_futrend_closed_cash_event_observations(conn, recovery_read=False)
                if type(observed) is tuple:
                    prepared_events = observed
            except Exception:
                pass
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed settlement transaction remains active')
        receipt_ids = []
        for prepared in prepared_events:
            try:
                acknowledge_futrend_closed_cash_event_observation(prepared)
                receipt_ids.append(prepared.token.record_id)
            except Exception:
                pass
        return dict(status=status, event_records=records,
            receipt_status='lookup_required' if receipt_ids else 'not_captured',
            receipt_record_ids=receipt_ids, **context['prefixes'])
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND settlement write')
        raise


def read_futrend_committed_closed_cash_events_db(*, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, plan_sha256, batch_sha256):
    """Genuine later complete batch read; never certifies its former insert ACK."""
    from trading.futrend_cash_batch_plan import digest
    from trading.futrend_closed_cash_plan import validate_closed_cash_plan
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed retained reader refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        context = _read_futrend_closed_cash_history_context_db(conn, runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        anchor = context['anchor']
        if anchor['anchor_payload_sha256'] != expected_anchor_sha256:
            raise ValueError('actual closed retained anchor differs')
        selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, batch_sha256=batch_sha256)
        if selected is None or digest(selected['plan']) != plan_sha256:
            raise ValueError('actual closed retained selection differs')
        records = [event for event in context['prefixes']['events'] if event['batch_sha256'] == batch_sha256]
        if not records:
            validate_closed_cash_plan(selected['plan'], anchor=anchor, closing_plan=context['closing_plan'],
                actual_bookings=context['prefixes']['bookings'], actual_events=context['prefixes']['events'],
                retained_payments=context['retained_payments'])
            if all(payment['committed_at_plan_start'] for payment in selected['plan']['payments']):
                raise ValueError('actual closed selection has no new payment operation')
            raise CashRecordAbsent('actual selected closed event batch absent')
        # The complete context proved each batch's full actual record set and
        # exact immutable source payload, including its real initial prefix.
        prepared_events = ()
        acknowledge_futrend_closed_cash_event_observation = None
        try:
            from trading.original_persistence_receipts import (
                prepare_futrend_closed_cash_event_observations, acknowledge_futrend_closed_cash_event_observation)
            observed = prepare_futrend_closed_cash_event_observations(conn, recovery_read=True)
            if type(observed) is tuple:
                prepared_events = observed
        except Exception:
            pass
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed retained read transaction remains active')
        receipt_ids = []
        for prepared in prepared_events:
            try:
                acknowledge_futrend_closed_cash_event_observation(prepared)
                receipt_ids.append(prepared.token.record_id)
            except Exception:
                pass
        return dict(status='retained_record_confirmed', event_records=records,
            receipt_status='lookup_required' if receipt_ids else 'not_captured',
            receipt_record_ids=receipt_ids, **context['prefixes'])
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed FUTREND retained batch read')
        raise

"""Bounded standalone settlement projection inside the caller's actual snapshot.

No synthetic trades, availability or account authority. Missing schema/source is
unavailable, never an empty successful financial history.
"""


def read_futrend_settlement_cash_rows_db(conn, *, after_record_id=0, since_ms=None,
        until_ms=None, limit=500):
    from copy import deepcopy
    import sqlite3
    from trading.futrend_cash_batch_plan import canonical, digest, integer
    from trading.futrend_cash_event_schema import RECORD_FIELDS, validate_event_record
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('settlement projection requires the caller actual shared read snapshot')
    integer(after_record_id, 0); integer(limit, 1, 500)
    for value in (since_ms, until_ms):
        if value is not None:
            integer(value, 1)
    if since_ms is not None and until_ms is not None and since_ms > until_ms:
        raise ValueError('settlement native time window is reversed')
    # SELECT errors intentionally propagate: an old/missing schema is not zero.
    columns = tuple(sorted(RECORD_FIELDS))
    lengths = '+'.join(f'COALESCE(length(CAST({key} AS BLOB)),0)' for key in columns)
    projected = ','.join(f'CASE WHEN ({lengths})<=4096 THEN {key} END' for key in columns)
    where = ["disposition='settlement_adjustment'", 'committed_record_id>?']
    args = [after_record_id]
    if since_ms is not None:
        where.append('settle_time_ms>=?'); args.append(since_ms)
    if until_ms is not None:
        where.append('settle_time_ms<=?'); args.append(until_ms)
    args.append(limit + 1)
    raw = conn.execute('SELECT ' + projected + ' FROM futrend_position_cash_events_v1 WHERE '
        + ' AND '.join(where) + ' ORDER BY committed_record_id LIMIT ?', args).fetchall()
    records = [validate_event_record(dict(zip(columns, tuple(row)))) for row in raw]
    has_more = len(records) > limit
    records = records[:limit]
    requested = {}
    for record in records:
        requested.setdefault(record['batch_sha256'], set()).add(record['event_id'])
    result, ordinary, closed = [], {}, {}
    for event in records:
        if event['disposition'] != 'settlement_adjustment' or event['trade_id'] is not None:
            raise ValueError('standalone settlement cannot also be a trade allocation')
        batch_key = event['batch_sha256']
        if batch_key not in ordinary and batch_key not in closed:
            old = conn.execute('SELECT plan_sha256 FROM futrend_cash_batch_descriptors_v1 '
                'WHERE batch_sha256=? LIMIT 2', (batch_key,)).fetchall()
            newer = conn.execute('''SELECT a.anchor_id,
                CASE WHEN length(CAST(a.anchor_payload_json AS BLOB))<=32768 THEN a.anchor_payload_json END
                FROM futrend_closed_cash_plans_v1 p JOIN futrend_closed_cash_anchors_v1 a ON p.anchor_id=a.anchor_id
                WHERE p.batch_sha256=? LIMIT 2''', (batch_key,)).fetchall()
            if len(old) + len(newer) != 1:
                raise ValueError('actual settlement source batch absent or ambiguous')
            if old:
                descriptor, plan = _read_futrend_cash_descriptor_plan_db(conn, batch_key)
                ordinary[batch_key] = (deepcopy(plan['header']['scope']), {
                    p['event_id']: (p['economic_day'], _futrend_cash_event_payload_db(plan, descriptor, p))
                    for p in plan['payments'] if p['disposition'] == 'settlement_adjustment'
                    and p['event_id'] in requested[batch_key]})
            else:
                anchor_id, raw_anchor = tuple(newer[0])
                anchor = _validate_futrend_closed_cash_anchor_payload_db(_batch_plan_json_db(raw_anchor, 32768))
                descriptor, closing_plan = _read_futrend_cash_descriptor_plan_db(conn, anchor['closing_batch_sha256'])
                scope = closing_plan['header']['scope']
                actual_anchor = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=scope,
                    symbol=anchor['symbol'], entry_id=anchor['entry_id'])
                if actual_anchor is None or actual_anchor['anchor_id'] != anchor_id:
                    raise ValueError('actual closed settlement anchor index differs')
                history = _verify_futrend_closed_cash_history_db(conn, actual_anchor, runtime_scope=scope)
                # Cache only this page's batch, not all full source plans.
                closed[batch_key] = (deepcopy(scope), {r['committed_record_id']:
                    (history['retained_payments'][r['event_id']]['economic_day'], r)
                    for r in history['prefixes']['events'] if r['batch_sha256'] == batch_key
                    and r['event_id'] in requested[batch_key]})
        if batch_key in ordinary:
            scope, payments = ordinary[batch_key]
            found = payments.get(event['event_id'])
            if found is None:
                raise ValueError('actual settlement is not in its immutable original payment plan')
            day, payload = found
            if (event['canonical_payload_sha256'] != digest(payload)
                    or canonical({key: event[key] for key in payload}) != canonical(payload)):
                raise ValueError('actual settlement payload differs from its original source')
        else:
            scope, retained = closed[batch_key]
            found = retained.get(event['committed_record_id'])
            if found is None or canonical(found[1]) != canonical(event):
                raise ValueError('actual closed settlement projection differs from retained original rows')
            day = found[0]
        if (scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['venue'] != 'mexc'
                or digest(scope) != event['scope_sha256']):
            raise ValueError('actual settlement source scope differs')
        result.append(dict(event=deepcopy(event), scope=deepcopy(scope), economic_day=day))
    if not conn.in_transaction:
        raise ValueError('settlement projection lost the caller shared snapshot')
    return dict(schema=1, kind='actual_futrend_settlement_cash_page_v1', rows=result,
        has_more=has_more, next_record_id=(records[-1]['committed_record_id'] if has_more else None))

"""Bounded actual committed ClosedAnchor batch selection for later read witnesses."""


def read_next_futrend_committed_closed_cash_batch_db(*, runtime_scope, symbol,
        entry_id, expected_anchor_sha256, expected_events_sha256, after_event_record_id=0):
    """Read a real closed batch reference; no insert ACK or availability is implied."""
    from trading.futrend_cash_batch_plan import integer, hash_text
    integer(after_event_record_id, 0, 2**63 - 1)
    hash_text(expected_anchor_sha256)
    hash_text(expected_events_sha256)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed witness cursor refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        context = _read_futrend_closed_cash_history_context_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, entry_id=entry_id)
        anchor, prefixes = context['anchor'], context['prefixes']
        if (anchor['anchor_payload_sha256'] != expected_anchor_sha256
                or prefixes['events_sha256'] != expected_events_sha256):
            raise ValueError('actual closed witness anchor/event prefix changed')
        # The context has proved each complete immutable source plan and record
        # inventory. All payments already present at physical finalization,
        # potentially from several OPEN batches, remain another receipt domain.
        closing_ids = {payment['event_id'] for payment in context['closing_plan']['payments']}
        candidates = [event for event in prefixes['events']
            if event['event_id'] not in closing_ids
            and event['committed_record_id'] > after_event_record_id]
        result = None
        if candidates:
            first = min(candidates, key=lambda event: event['committed_record_id'])
            batch = first['batch_sha256']
            selected = _read_futrend_closed_cash_plan_rows_db(conn, anchor=anchor, batch_sha256=batch)
            if selected is None:
                raise ValueError('actual closed witness batch has no immutable plan')
            records = [event for event in prefixes['events'] if event['batch_sha256'] == batch]
            result = dict(plan_sha256=selected['descriptor']['plan_sha256'], batch_sha256=batch,
                last_event_record_id=max(event['committed_record_id'] for event in records))
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed witness cursor transaction remains active')
        return result
    except BaseException as exc:
        _rollback_transaction_preserving(conn, exc, 'actual closed witness cursor read')
        raise


"""Actual immutable ClosedAnchor reads, independent of a newer live PID."""


def _read_futrend_closed_cash_history_context_db(conn, *, runtime_scope, symbol, entry_id):
    """Verify recorded history only; this never authorizes a new native query/write."""
    if not conn.in_transaction:
        raise ValueError('actual immutable closed history snapshot required')
    anchor = _read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=runtime_scope,
        symbol=_base_symbol(symbol), entry_id=entry_id)
    if anchor is None:
        raise ValueError('actual immutable closed anchor required')
    return _verify_futrend_closed_cash_history_db(conn, anchor, runtime_scope=runtime_scope)


def read_futrend_closed_cash_witness_snapshot_db(*, runtime_scope, symbol, entry_id):
    """Typed read subject for actual stored records, with no OPEN/SDK authority."""
    from copy import deepcopy
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed witness snapshot refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        context = _read_futrend_closed_cash_history_context_db(conn,
            runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id)
        result = deepcopy(dict(schema=1, kind='actual_futrend_closed_cash_witness_snapshot_v1',
            scope=runtime_scope, anchor=context['anchor'], events_sha256=context['prefixes']['events_sha256']))
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed witness snapshot transaction remains active')
        return result
    except BaseException as error:
        _rollback_transaction_preserving(conn, error, 'actual immutable closed witness snapshot')
        raise


"""Bounded durable scheduling only; no receipt, maturity or money authority."""


def _create_futrend_cash_schema_tables_db(conn):
    from trading.futrend_cash_event_schema import create_cash_event_schema
    _create_futrend_cash_batch_plan_schema_db(conn)
    create_cash_event_schema(conn)
    _create_futrend_cash_abort_fence_schema_db(conn)
    _create_futrend_closed_cash_anchor_schema_db(conn)
    _create_futrend_closed_cash_plan_schema_db(conn)
    _create_futrend_closed_cash_witness_schedule_db(conn)


def _futrend_cash_schema_objects_db(conn, tables, *, max_objects=128, max_sql_bytes=65536, verified_prefix_epoch=False):
    if (type(max_objects) is not int or not 1 <= max_objects <= 128
            or type(max_sql_bytes) is not int or not 1 <= max_sql_bytes <= 65536):
        raise ValueError('bounded original schema metadata limits required')
    if type(verified_prefix_epoch) is not bool:
        raise ValueError('closed epoch schema comparison mode required')
    excluded=()
    if not verified_prefix_epoch and conn.in_transaction:
        version_table=conn.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='schema_versions' LIMIT 1").fetchone()
        if version_table is not None:
            rows=conn.execute('SELECT version FROM schema_versions WHERE version=20 LIMIT 2').fetchall()
            if len(rows)>1:raise ValueError('actual schema20 version is ambiguous')
            verified_prefix_epoch=bool(rows)
    if verified_prefix_epoch:
        from core import futrend_allocation_prefix_epoch_v1 as epoch
        from trading.native_training_qualification import _origin
        checked=[]
        for name in ('_validate_prefix_epoch_constants','_subject_expression','_bump_subject_sql','_bump_event_subject_sql',
                '_replace_old_subject_query','_bump_replaced_old_subjects_sql','_create_reference_trade_unique_index',
                '_read_prefix_unique_indexes','_verify_actual_prefix_unique_indexes','_create_prefix_epoch_schema',
                '_read_actual_prefix_owner_table_ddl','_read_prefix_epoch_trigger_schema','_verify_actual_prefix_epoch_schema_db'):
            fn,proof=_origin('core.futrend_allocation_prefix_epoch_v1',name)
            if vars(epoch).get(name) is not fn or not proof.matches(fn):
                raise ValueError('actual original prefix epoch verifier changed')
            checked.append((fn,proof))
        if (not conn.in_transaction or conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=20').fetchone()[0]!=1
                or epoch._verify_actual_prefix_epoch_schema_db(conn) is not True
                or any(not proof.matches(fn) for fn,proof in checked)):
            raise ValueError('actual recorded prefix epoch schema required')
        excluded=epoch.PREFIX_TRIGGER_NAMES
        if type(excluded) is not tuple or len(excluded)!=29 or any(type(x) is not str for x in excluded):
            raise ValueError('closed actual prefix trigger names required')
    extensions=();extension_owner=None;extension_proof=None
    if conn.in_transaction and 'futrend_position_cash_events_v1' in tables:
        # The separate Money owner may add exactly these two fully verified
        # objects to the original cash table. A name/prefix alone never grants
        # an exemption from the legacy owner's exact DDL comparison.
        from core import funding_settlement_cash_sql_v2 as settlement
        from trading.native_training_qualification import _origin
        extension_owner,extension_proof=_origin('core.funding_settlement_cash_sql_v2','verified_legacy_schema_extensions_db')
        if (vars(settlement).get('verified_legacy_schema_extensions_db') is not extension_owner
                or not extension_proof.matches(extension_owner)):
            raise ValueError('actual complete Money extension schema reader required')
        extensions=extension_owner(conn)
        expected_extensions=(('trigger','futrend_settlement_legacy_event_epoch_v3','futrend_position_cash_events_v1'),
            ('index','idx_futrend_settlement_legacy_identity_v3','futrend_position_cash_events_v1'))
        if (type(extensions) is not tuple or extensions and (len(extensions)!=2
                or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in extensions)
                or tuple(row[:3] for row in extensions)!=expected_extensions)
                or vars(settlement).get('verified_legacy_schema_extensions_db') is not extension_owner
                or not extension_proof.matches(extension_owner)):
            raise ValueError('actual exact verified Money extension identities required')
    publication_extension_owner=None;publication_extension_proof=None
    if conn.in_transaction and 'futrend_position_cash_events_v1' in tables:
        from core import futrend_cash_publication_sql_v1 as publication
        publication_extension_owner,publication_extension_proof=_origin(
            'core.futrend_cash_publication_sql_v1','verified_legacy_publication_schema_extension_db')
        if (publication.verified_legacy_publication_schema_extension_db is not publication_extension_owner
                or not publication_extension_proof.matches(publication_extension_owner)):
            raise ValueError('actual publication legacy extension owner differs')
        publication_extensions=publication_extension_owner(conn)
        if (type(publication_extensions) is not tuple or publication_extensions and
                (len(publication_extensions)!=1 or type(publication_extensions[0]) is not tuple
                 or len(publication_extensions[0])!=4 or publication_extensions[0][:3]!=
                    ('index','idx_futrend_cash_event_scope_pid_record_v4','futrend_position_cash_events_v1')
                 or type(publication_extensions[0][3]) is not str)):
            raise ValueError('actual exact publication extension identity differs')
        if not publication_extension_proof.matches(publication_extension_owner):
            raise ValueError('actual publication extension owner changed during read')
        extensions+=publication_extensions
    terminal_extension_owner=terminal_extension_proof=None
    if conn.in_transaction and any(table in tables for table in ('futrend_cash_batch_selection_v1','trades')):
        from core import futrend_native_terminal_v1 as terminal
        from trading.native_training_qualification import _origin
        terminal_extension_owner,terminal_extension_proof=_origin('core.futrend_native_terminal_v1','verified_legacy_schema_extensions_db')
        if terminal.verified_legacy_schema_extensions_db is not terminal_extension_owner or not terminal_extension_proof.matches(terminal_extension_owner):
            raise ValueError('actual native terminal extension owner differs')
        terminal_extensions=terminal_extension_owner(conn)
        expected=(('index','idx_futrend_cash_selection_subject_plan_terminal_v1','futrend_cash_batch_selection_v1'),
            ('index','idx_futrend_native_anchor_trade_order_v1','trades'))
        if (type(terminal_extensions) is not tuple or terminal_extensions and
                (len(terminal_extensions)!=2 or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in terminal_extensions)
                 or tuple(row[:3] for row in terminal_extensions)!=expected)):
            raise ValueError('actual complete native terminal extension identities differ')
        extensions+=tuple(row for row in terminal_extensions if row[2] in tables)
        if not terminal_extension_proof.matches(terminal_extension_owner):raise ValueError('actual native extension source changed')
    day_functions=();day_cookies=None
    day_tables=tuple(table for table in ('trades','futrend_position_cash_events_v1') if table in tables)
    if conn.in_transaction and day_tables:
        from core import futrend_cash_day_v4 as day
        from trading.native_training_qualification import _origin
        day_functions=tuple((name,*_origin('core.futrend_cash_day_v4',name)) for name in
            ('verified_day_schema_extensions_db','day_coverage_schema_records_v1'))
        if any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in day_functions):
            raise ValueError('actual legacy DAY extension owner differs')
        day_cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        first=day_functions[0][1](conn,day_tables[0])
        day_extensions=() if not first else tuple(row for row in day_functions[1][1]() if row[2] in day_tables)
        expected={('trigger','futrend_day_dirty_'+table+'_'+operation+'_v1',table)
            for table in day_tables for operation in ('insert','update','delete')}
        if (type(first) is not tuple or day_extensions and
                (len(day_extensions)!=3*len(day_tables)
                 or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in day_extensions)
                 or {row[:3] for row in day_extensions}!=expected
                 or tuple(row for row in day_extensions if row[2]==day_tables[0])!=first)):
            raise ValueError('actual exact legacy DAY sideobjects differ')
        extensions+=day_extensions
    placeholders = ','.join('?' for _ in tables)
    exclusion=(" AND NOT (type='trigger' AND name IN ("+','.join('?' for _ in excluded)+'))') if excluded else ''
    exclusion_params=excluded
    if extensions:
        exclusion+=' AND NOT ('+' OR '.join('(type=? AND name=? AND tbl_name=? AND sql=?)' for row in extensions)+')'
        exclusion_params+=tuple(value for row in extensions for value in row)
    rows = conn.execute(f'''SELECT
        CASE WHEN length(CAST(type AS BLOB))<=? THEN type END,
        CASE WHEN length(CAST(name AS BLOB))<=? THEN name END,
        CASE WHEN length(CAST(tbl_name AS BLOB))<=? THEN tbl_name END,
        CASE WHEN sql IS NULL OR length(CAST(sql AS BLOB))<=? THEN sql END,
        length(CAST(sql AS BLOB)) FROM main.sqlite_master
        WHERE (tbl_name IN ({placeholders}) OR name IN ({placeholders})){exclusion} LIMIT ?''',
        (max_sql_bytes,) * 4 + tuple(tables) + tuple(tables) + exclusion_params + (max_objects + 1,)
    ).fetchmany(max_objects + 1)
    if len(rows) > max_objects:
        raise RuntimeError('AB5 schema object count exceeds the complete original definitions')
    result = []
    for row in rows:
        kind, name, table, sql, byte_count = tuple(row)
        if (any(type(value) is not str for value in (kind, name, table))
                or byte_count is not None and (byte_count > max_sql_bytes or type(sql) is not str)):
            raise RuntimeError('AB5 schema DDL exceeds the bounded original definitions')
        result.append((kind, name, table, sql))
    if extension_owner is not None and (vars(settlement).get('verified_legacy_schema_extensions_db') is not extension_owner
            or not extension_proof.matches(extension_owner)):
        raise ValueError('actual complete Money extension schema reader changed')
    if publication_extension_owner is not None and (
            publication.verified_legacy_publication_schema_extension_db is not publication_extension_owner
            or not publication_extension_proof.matches(publication_extension_owner)):
        raise ValueError('actual verified publication extension owner changed')
    if terminal_extension_owner is not None and (terminal.verified_legacy_schema_extensions_db is not terminal_extension_owner
            or not terminal_extension_proof.matches(terminal_extension_owner)):
        raise ValueError('actual native terminal extension source changed')
    if day_functions and (day_cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in day_functions)):
        raise ValueError('actual legacy DAY sideowner changed')
    return sorted(result, key=lambda row: (row[0], row[1]))


def _migrate_futrend_cash_schema_db(conn):
    """Create a fresh complete AB5 schema, or require exact compatibility.

    Existing partial/incompatible schemas require an explicit migration. No
    old table, index, trigger or financial row is silently repaired or removed.
    COMMIT belongs to the original migration; init_db owns failure rollback.
    """
    from sqlite_safety import open_sqlite_schema_reference
    reference = open_sqlite_schema_reference()
    try:
        reference.execute('BEGIN')
        _create_futrend_cash_schema_tables_db(reference)
        base_tables = tuple(row[0] for row in reference.execute(
            "SELECT name FROM main.sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"))
        if not base_tables:
            raise RuntimeError('original AB5 reference schema is empty')
        reference.execute('SAVEPOINT ab5_v15')
        _create_futrend_open_source_body_schema_db(reference)
        v16_tables = base_tables + ('futrend_open_source_bodies_v1',)
        reference.execute('SAVEPOINT ab5_v16')
        _create_futrend_economic_retention_schema_db(reference)
        tables = v16_tables + ('futrend_open_source_pins_v1', 'futrend_open_source_retention_control_v1')
        expected = _futrend_cash_schema_objects_db(reference, tables)
        if not conn.in_transaction:
            conn.execute('BEGIN IMMEDIATE')
        maximum_ddl = max(len(row[3].encode('utf-8')) for row in expected if row[3] is not None)
        version20=conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=20').fetchone()[0]
        if type(version20) is not int or version20 not in (0,1):
            raise RuntimeError('actual schema20 version is ambiguous')
        limits = dict(max_objects=len(expected), max_sql_bytes=maximum_ddl, verified_prefix_epoch=bool(version20))
        present = _futrend_cash_schema_objects_db(conn, tables, **limits)
        if present == expected:
            return
        if not present:
            _create_futrend_cash_schema_tables_db(conn)
            _create_futrend_open_source_body_schema_db(conn)
            _create_futrend_economic_retention_schema_db(conn)
        else:
            # Reconstruct exact predecessors only when the stored DDL differs.
            reference.execute('ROLLBACK TO ab5_v16')
            if present != _futrend_cash_schema_objects_db(reference, v16_tables):
                reference.execute('ROLLBACK TO ab5_v15')
                if present != _futrend_cash_schema_objects_db(reference, base_tables):
                    raise RuntimeError('incompatible AB5 schema; explicit supported migration required')
                _create_futrend_open_source_body_schema_db(conn)
            _create_futrend_economic_retention_schema_db(conn)
        if _futrend_cash_schema_objects_db(conn, tables, **limits) != expected:
            raise RuntimeError('actual AB5 schema differs from the complete original definitions')
    finally:
        reference.close()


def _create_futrend_closed_cash_witness_schedule_db(conn):
    if not conn.in_transaction:
        raise ValueError('original schema transaction required')
    conn.execute('''CREATE TABLE IF NOT EXISTS futrend_closed_cash_witness_schedule_v1 (
        anchor_id INTEGER PRIMARY KEY REFERENCES futrend_closed_cash_anchors_v1(anchor_id),
        revision INTEGER NOT NULL CHECK(revision>=1),
        after_event_record_id INTEGER NOT NULL CHECK(after_event_record_id>=0))''')


def _futrend_closed_witness_context_db(conn, *, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, expected_events_sha256):
    from trading.futrend_cash_batch_plan import hash_text
    hash_text(expected_anchor_sha256)
    hash_text(expected_events_sha256)
    context = _read_futrend_closed_cash_history_context_db(conn, runtime_scope=runtime_scope,
        symbol=symbol, entry_id=entry_id)
    if (context['anchor']['anchor_payload_sha256'] != expected_anchor_sha256
            or context['prefixes']['events_sha256'] != expected_events_sha256):
        raise ValueError('actual closed witness scheduling context changed')
    closing = {payment['event_id'] for payment in context['closing_plan']['payments']}
    batches = {}
    for event in context['prefixes']['events']:
        if event['event_id'] not in closing:
            batches.setdefault(event['batch_sha256'], []).append(event['committed_record_id'])
    boundaries = sorted(max(records) for records in batches.values())
    row = conn.execute('''SELECT revision,after_event_record_id
        FROM futrend_closed_cash_witness_schedule_v1 WHERE anchor_id=?''',
        (context['anchor']['anchor_id'],)).fetchone()
    if row is None:
        schedule = dict(revision=0, after_event_record_id=0)
    else:
        from trading.futrend_cash_batch_plan import integer
        revision, after = tuple(row)
        integer(revision, 1, 2**63 - 1)
        integer(after, 0, 2**63 - 1)
        if after != 0 and after not in boundaries:
            raise ValueError('stored witness cursor is not an actual closed batch boundary')
        schedule = dict(revision=revision, after_event_record_id=after)
    return context['anchor']['anchor_id'], boundaries, schedule


def read_futrend_closed_cash_witness_schedule_db(*, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, expected_events_sha256):
    """One real cursor row; absence schedules from zero, not financial zero."""
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed witness scheduling reader refuses borrowed transaction')
    try:
        conn.execute('BEGIN')
        _, _, schedule = _futrend_closed_witness_context_db(conn,
            runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id,
            expected_anchor_sha256=expected_anchor_sha256,
            expected_events_sha256=expected_events_sha256)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed witness scheduling read remains active')
        return schedule
    except BaseException as error:
        _rollback_transaction_preserving(conn, error, 'closed witness schedule read')
        raise


def advance_futrend_closed_cash_witness_schedule_db(*, runtime_scope, symbol, entry_id,
        expected_anchor_sha256, expected_events_sha256, expected_schedule,
        next_after_event_record_id):
    """CAS to the next actual complete batch, or wrap after actual exhaustion.

    This records where to attempt a later observation. It does not certify that
    an ACK or witness was captured; failures never gate economic settlement.
    """
    from trading.futrend_cash_batch_plan import shape, integer
    shape(expected_schedule, ('revision', 'after_event_record_id'))
    integer(expected_schedule['revision'], 0, 2**63 - 2)
    integer(expected_schedule['after_event_record_id'], 0, 2**63 - 1)
    integer(next_after_event_record_id, 0, 2**63 - 1)
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('closed witness scheduling writer refuses borrowed transaction')
    try:
        conn.execute('BEGIN IMMEDIATE')
        anchor_id, boundaries, actual = _futrend_closed_witness_context_db(conn,
            runtime_scope=runtime_scope, symbol=symbol, entry_id=entry_id,
            expected_anchor_sha256=expected_anchor_sha256,
            expected_events_sha256=expected_events_sha256)
        if actual != expected_schedule:
            raise ValueError('actual closed witness scheduling preimage changed')
        following = [boundary for boundary in boundaries if boundary > actual['after_event_record_id']]
        allowed_next = following[0] if following else 0
        if next_after_event_record_id != allowed_next:
            raise ValueError('witness schedule may not skip an actual complete closed batch')
        revision = actual['revision'] + 1
        if actual['revision'] == 0:
            cursor = conn.execute('''INSERT INTO futrend_closed_cash_witness_schedule_v1
                (anchor_id,revision,after_event_record_id) VALUES (?,?,?)''',
                (anchor_id, revision, allowed_next))
        else:
            cursor = conn.execute('''UPDATE futrend_closed_cash_witness_schedule_v1
                SET revision=?,after_event_record_id=?
                WHERE anchor_id=? AND revision=? AND after_event_record_id=?''',
                (revision, allowed_next, anchor_id, actual['revision'], actual['after_event_record_id']))
        if cursor.rowcount != 1:
            raise ValueError('closed witness scheduling CAS affected another row count')
        conn.commit()
        if conn.in_transaction:
            raise ValueError('closed witness scheduling write remains active')
        return dict(revision=revision, after_event_record_id=allowed_next)
    except BaseException as error:
        _rollback_transaction_preserving(conn, error, 'closed witness schedule CAS')
        raise

def _open_funding_claim_digest(claim):
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import digest
    stable = deepcopy(claim)
    for key in ('highest', 'last_price'):
        stable['extra_json'].pop(key, None)
    return digest(stable)


def _read_futrend_open_funding_claim_db(conn, *, runtime_scope, symbol, expected_row=None, expected_claim_extra=None):
    """Actual claim plus exact original TradeState registry projection CAS."""
    from trading.futrend_cash_batch_plan import canonical, digest, FIELD
    if not conn.in_transaction:
        raise ValueError('one actual claim transaction required')
    expected_present = expected_row is not None or expected_claim_extra is not None
    if not expected_present:
        raise ValueError('expected state and registry projection required')
    if expected_present:
        if type(expected_row) is not dict or type(expected_claim_extra) is not dict:
            raise ValueError('both exact original expected claim projections required')
        canonical(expected_row, 128 * 1024); canonical(expected_claim_extra, 65536)
    owned = _read_futrend_owned_claim_row_db(conn, runtime_scope=runtime_scope, symbol=symbol)
    claim, extra = owned['claim'], owned['claim']['extra_json']
    if expected_present:
        # These two original quote marks intentionally piggyback on later
        # registry updates. They do not prove money, intent or generation.
        quote_marks = {'highest', 'last_price'}
        expected_extra = {k: v for k, v in expected_claim_extra.items() if k not in quote_marks}
        # Before this feature, the due deadline was durable only in State JSON.
        # Permit that one original missing SQL key until the first guarded CAS.
        if ('funding_next_check_at' not in extra and 'futrend_open_funding_revision' not in extra
                and 'futrend_open_funding_revision' not in expected_extra):
            expected_extra.pop('funding_next_check_at', None)
        if (canonical({k: v for k, v in extra.items() if k not in quote_marks}, 65536)
                != canonical(expected_extra, 65536)
                or extra.get('entry_id') != expected_row.get('entry_id')):
            raise ValueError('actual complete registry projection CAS differs')
        expected_values = dict(buy_price=expected_row.get('buy_price')
            if expected_row.get('buy_price') is not None else expected_row.get('buy'),
            buy_time=expected_row.get('buy_time'), amount=expected_row.get('amount'),
            invested_usdt=expected_row.get('invested_usdt'), leverage=expected_row.get('leverage'),
            position_type=expected_row.get('position_type'))
        if any(claim[k] != value for k, value in expected_values.items()):
            raise ValueError('actual SQL scalar preimage differs from locked position')
    row = dict(extra, buy=claim['buy_price'], buy_price=claim['buy_price'],
        buy_time=claim['buy_time'], amount=claim['amount'], invested_usdt=claim['invested_usdt'],
        leverage=claim['leverage'], position_type=claim['position_type'])
    if FIELD in row or FIELD in expected_row:
        raise ValueError('OPEN funding reader refuses physical carrier')
    guarded_fields = ('full_exit_client_order_id', 'partial_exit_client_order_id',
        'emergency_exit_client_order_id', 'launcher_exit_client_order_id',
        'full_exit_outcome_uncertain', 'partial_exit_outcome_uncertain',
        'emergency_exit_outcome_uncertain', 'launcher_exit_outcome_uncertain',
        'accounting_pending', 'accounting_pending_partials', 'unpriced_external_partials',
        'pending_close_filled_amount', 'verified_flat_pending_accounting')
    list_fields = {'accounting_pending_partials', 'unpriced_external_partials'}
    def active_recovery(item, key):
        value = item.get(key)
        if key in list_fields and type(value) is list and not value:
            return False
        return value not in (None, False, '', 0)
    if any(active_recovery(item, key) for item in (row, expected_row) for key in guarded_fields):
        raise ValueError('OPEN funding reader refuses active exit/accounting recovery')
    if any(key in row or key in expected_row for key in (
            'futrend_cash_abort_fence_v1', 'futrend_exit_reporting_v1',
            'futrend_zero_terminal_checkpoint_v1', 'futrend_cash_retired_batch_v1',

            'futrend_locally_unsent_full_checkpoint_v1')):
        raise ValueError('cash recovery state requires dedicated maintenance')
    claim['extra_json'] = extra
    return dict(claim=claim, row=row, claim_sha256=_open_funding_claim_digest(claim))



def read_futrend_open_funding_claim_snapshot_db(*, runtime_scope, symbol, expected_row, expected_claim_extra):
    """Read an actual bounded no-carrier OPEN claim; no transaction crosses SDK I/O.

    Runtime scope is supplied by the live caller. This local SQL snapshot is not
    exchange or funding authority. A state/SQL compare-and-swap is still required.
    """
    from copy import deepcopy
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('open funding reader refuses borrowed transaction')
    started = False
    try:
        conn.execute('BEGIN')
        started = True
        actual = _read_futrend_open_funding_claim_db(
            conn, runtime_scope=runtime_scope, symbol=symbol,
            expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        result = dict(schema=1, kind='original_futrend_open_funding_claim_snapshot_v1',
                      scope=deepcopy(runtime_scope), **actual)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('open funding read transaction remains active')
        return result
    except BaseException as error:
        if started:
            _rollback_transaction_preserving(conn, error, 'open funding claim snapshot')
        raise


def compare_and_set_futrend_open_funding_claim_db(*, runtime_scope, symbol,
        expected_row, expected_claim_extra, expected_claim_sha256,
        funding_paid, next_check_at, next_revision, observation, source_ref=None, legacy_source_absent=False):
    """Atomic SQL compare/update for a caller's durable, recoverable State intent.

    This is not a source proof, nor a replacement for the still-required
    State/JSON intent and guarded restart/retry protocol.
    """
    import math
    from copy import deepcopy
    from trading.futrend_cash_batch_plan import canonical, digest
    from trading.futrend_open_funding_observation import FIELD as OBSERVATION_FIELD, validate_observation
    if type(expected_row.get('entry_id')) is not str or not expected_row['entry_id']:
        raise ValueError('original OPEN funding entry id required')
    target_funding = expected_row.get('funding_paid') if funding_paid is None else funding_paid
    observation = validate_observation(observation, funding_paid=target_funding,
                                       entry_id=expected_row.get('entry_id'), symbol=symbol + '/USDT:USDT')
    if (funding_paid is not None and (type(funding_paid) not in (int, float) or not math.isfinite(funding_paid))
            or type(next_check_at) not in (int, float) or not math.isfinite(next_check_at)
            or next_check_at <= 0 or type(next_revision) is not int
            or not 1 <= next_revision < 2**63
            or type(expected_claim_sha256) is not str or len(expected_claim_sha256) != 64):
        raise ValueError('bounded explicit funding mutation required')
    if type(legacy_source_absent) is not bool or legacy_source_absent and source_ref is not None:
        raise ValueError('invalid original OPEN source legacy replay')
    old_revision = expected_row.get('futrend_open_funding_revision', 0)
    if type(old_revision) is not int or next_revision != old_revision + 1:
        raise ValueError('OPEN funding revision must advance exactly once')
    conn = get_connection()
    if conn.in_transaction:
        raise ValueError('OPEN funding writer refuses borrowed transaction')
    started = False
    try:
        conn.execute('BEGIN IMMEDIATE')
        started = True
        next_row = deepcopy(expected_row)
        next_row.update(funding_next_check_at=next_check_at, futrend_open_funding_revision=next_revision)
        target_extra = deepcopy(expected_claim_extra)
        target_extra.update(funding_next_check_at=next_check_at, futrend_open_funding_revision=next_revision)
        if funding_paid is not None:
            next_row['funding_paid'] = funding_paid
            target_extra['funding_paid'] = funding_paid
        next_row[OBSERVATION_FIELD] = deepcopy(observation)
        target_extra[OBSERVATION_FIELD] = deepcopy(observation)
        next_row['futrend_open_source_body_ref_v1'] = deepcopy(source_ref)
        target_extra['futrend_open_source_body_ref_v1'] = deepcopy(source_ref)
        missing_ref = None
        if source_ref is not None:
            body = _read_original_open_source_body_db(conn, source_ref, scope=runtime_scope, symbol=symbol, row=next_row)
            if body is None:
                # Actual SQL absence under the same writer transaction; preserve
                # the economic mutation, but do not claim retained source data.
                missing_ref, source_ref = source_ref, None
                next_row['futrend_open_source_body_ref_v1'] = None
                target_extra['futrend_open_source_body_ref_v1'] = None
            elif body['claim_before_sha256'] != expected_claim_sha256:
                raise ValueError('actual OPEN source body has another preimage')
        # Only actual retained new source DATA in this same SQL snapshot may
        # clear the conservative recovery flag. A read alone never heals it.
        healed_source = (source_ref is not None and observation['status'] in ('observed', 'estimated'))
        if healed_source:
            next_row.pop('futrend_open_source_recovery_unverified_v1', None)
            target_extra.pop('futrend_open_source_recovery_unverified_v1', None)
        # Pins are additive and committed with the exact claim CAS. Old pins
        # are retained until durable State postimage and every external root are
        # independently accounted for; this helper does not grant release.
        for retained_ref in (expected_row.get('futrend_open_source_body_ref_v1'),
                             expected_claim_extra.get('futrend_open_source_body_ref_v1'), source_ref):
            if retained_ref is None:
                continue
            if (type(retained_ref) is not dict or canonical(retained_ref.get('scope')) != canonical(runtime_scope)
                    or retained_ref.get('symbol') != symbol
                    or retained_ref.get('entry_id') != expected_row.get('entry_id')):
                raise ValueError('OPEN claim retention reference differs from actual generation')
            _pin_futrend_open_body_db(conn, reference=retained_ref, kind='claim')
        try:
            actual = _read_futrend_open_funding_claim_db(conn, runtime_scope=runtime_scope,
                symbol=symbol, expected_row=expected_row, expected_claim_extra=expected_claim_extra)
        except ValueError:
            # A crash after SQL commit may replay only the exact original intent.
            needs_detach = False
            try:
                post = _read_futrend_open_funding_claim_db(conn, runtime_scope=runtime_scope,
                    symbol=symbol, expected_row=next_row, expected_claim_extra=target_extra)
            except ValueError:
                if missing_ref is None and not legacy_source_absent:
                    raise
                old_post_row = deepcopy(next_row)
                old_post_extra = deepcopy(target_extra)
                if legacy_source_absent:
                    old_post_row.pop('futrend_open_source_body_ref_v1', None)
                    old_post_extra.pop('futrend_open_source_body_ref_v1', None)
                else:
                    old_post_row['futrend_open_source_body_ref_v1'] = missing_ref
                    old_post_extra['futrend_open_source_body_ref_v1'] = missing_ref
                post = _read_futrend_open_funding_claim_db(conn, runtime_scope=runtime_scope,
                    symbol=symbol, expected_row=old_post_row, expected_claim_extra=old_post_extra)
                needs_detach = True
            restored = deepcopy(post['claim'])
            for key in ('funding_paid', 'funding_next_check_at', 'futrend_open_funding_revision', OBSERVATION_FIELD, 'futrend_open_source_body_ref_v1', 'futrend_open_source_recovery_unverified_v1'):
                if key in expected_claim_extra:
                    restored['extra_json'][key] = deepcopy(expected_claim_extra[key])
                else:
                    restored['extra_json'].pop(key, None)
            if _open_funding_claim_digest(restored) != expected_claim_sha256:
                raise ValueError('already applied OPEN funding claim has a foreign preimage')
            if needs_detach:
                actual_extra = deepcopy(post['claim']['extra_json'])
                actual_extra['futrend_open_source_body_ref_v1'] = None
                encoded = canonical(actual_extra, 65536).decode('utf8')
                cursor = conn.execute('''UPDATE bot_open_positions SET extra_json=?
                    WHERE bot_name=? AND symbol=? AND state='OPEN' ''',
                    (encoded, 'FUTREND', symbol))
                if cursor.rowcount != 1:
                    raise ValueError('OPEN missing source detach affected another claim')
                post = _read_futrend_open_funding_claim_db(conn, runtime_scope=runtime_scope,
                    symbol=symbol, expected_row=next_row, expected_claim_extra=target_extra)
            result = dict(schema=1, kind='original_futrend_open_funding_claim_cas_v1',
                          scope=deepcopy(runtime_scope), claim_sha256=post['claim_sha256'],
                          source_ref=deepcopy(source_ref), healed_source=healed_source)
            conn.commit()
            return result
        if actual['claim_sha256'] != expected_claim_sha256:
            raise ValueError('actual OPEN funding claim preimage changed')
        extra = deepcopy(actual['claim']['extra_json'])
        extra.update(funding_next_check_at=next_check_at, futrend_open_funding_revision=next_revision)
        if funding_paid is not None:
            extra['funding_paid'] = funding_paid
        extra[OBSERVATION_FIELD] = deepcopy(observation)
        extra['futrend_open_source_body_ref_v1'] = deepcopy(source_ref)
        if healed_source:
            extra.pop('futrend_open_source_recovery_unverified_v1', None)
        encoded = canonical(extra, 65536).decode('utf8')
        cursor = conn.execute('''UPDATE bot_open_positions SET extra_json=?
            WHERE bot_name=? AND symbol=? AND state='OPEN' ''',
            (encoded, 'FUTREND', symbol))
        if cursor.rowcount != 1:
            raise ValueError('OPEN funding claim mutation did not affect exactly one row')
        post = _read_futrend_open_funding_claim_db(conn, runtime_scope=runtime_scope,
            symbol=symbol, expected_row=next_row, expected_claim_extra=extra)
        if canonical(post['claim']['extra_json'], 65536) != canonical(extra, 65536):
            raise ValueError('OPEN funding actual postimage differs')
        result = dict(schema=1, kind='original_futrend_open_funding_claim_cas_v1',
                      scope=deepcopy(runtime_scope), claim_sha256=_open_funding_claim_digest(post['claim']),
                      source_ref=deepcopy(source_ref), healed_source=healed_source)
        conn.commit()
        if conn.in_transaction:
            raise ValueError('OPEN funding writer transaction remains active')
        return result
    except BaseException as error:
        if started:
            _rollback_transaction_preserving(conn, error, 'OPEN funding claim CAS')
        raise


"""Candidate economic OPEN funding body store: separate from optional capture.

Requires a separately reviewed immutable-table migration and worker/CAS
integration. Nothing in this excerpt is an account, finance or PIT grant.
"""
import hashlib
import inspect
from copy import deepcopy

_TABLE = 'futrend_open_source_bodies_v1'
_MAX_BODY = 8 * 1024 * 1024


def stage_original_open_source_body(host, symbol, current, observation):
    """Stage actual collector DATA before JSON intent; orphan rows are inert.

    This private integration point must be called directly by the original
    advance-row function immediately after its second actual claim read.
    """
    from trading.futrend_open_funding_maintenance import _advance_futrend_open_funding_row
    from trading.futrend_open_funding_observation import build_observation
    from trading.position_funding import _raw
    from bot_utils.trade_state import TradeState, _CLAIM_EXTRA_FIELDS
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    worker, worker_binding = _origin('trading.futrend_open_funding_maintenance', '_advance_futrend_open_funding_row')
    reader, reader_binding = _origin('core.database', '_read_futrend_open_funding_claim_db')
    snapshot_reader, snapshot_binding = _origin('core.database', 'read_futrend_open_funding_claim_snapshot_db')
    frame = inspect.currentframe().f_back
    try:
        local = frame.f_locals
        if (worker is not _advance_futrend_open_funding_row or not worker_binding.matches(worker)
                or frame.f_code is not worker.__code__ or frame.f_globals is not worker.__globals__
                or local.get('read_futrend_open_funding_claim_snapshot_db') is not snapshot_reader
                or not snapshot_binding.matches(snapshot_reader)
                or reader is not _read_futrend_open_funding_claim_db or not reader_binding.matches(reader)
                or local.get('host') is not host or local.get('symbol') != symbol
                or local.get('current') is not current
                or local.get('observation') is not observation
                or type(host.state) is not TradeState or type(current) is not dict
                or type(observation) is not dict):
            raise ValueError('actual original OPEN worker and collector return required')
        before, after = local.get('before'), local.get('after')
        from trading.futrend_open_funding_economic_evidence import consume_original_collector
        collector, collector_binding = consume_original_collector(host, symbol, local.get('row'), before, observation)
        if (type(before) is not dict or type(after) is not dict
                or before.get('claim_sha256') != after.get('claim_sha256')
                or observation.get('claim_sha256') != before.get('claim_sha256')):
            raise ValueError('actual source claim snapshots disagree')
        scope = runtime_scope(host)
        row_entry = current.get('entry_id')
        if type(row_entry) is not str or not row_entry or len(row_entry.encode('utf8')) > 256:
            raise ValueError('original OPEN entry required')
        revision = current.get('futrend_open_funding_revision', 0)
        if type(revision) is not int or not 0 <= revision < 2**63 - 1:
            raise ValueError('original OPEN revision required')
        meta = build_observation(current, observation, symbol=symbol)
        payload = dict(schema=1, scope=scope, symbol=symbol, entry_id=row_entry,
            revision=revision + 1, claim_before_sha256=before['claim_sha256'],
            observation=meta, source_body=observation)
        raw = _raw(payload, _MAX_BODY)
        fingerprint = hashlib.sha256(raw).hexdigest()
        extra = {k: deepcopy(current[k]) for k in _CLAIM_EXTRA_FIELDS if k in current}
        conn = get_connection()
        if conn.in_transaction:
            raise ValueError('source body staging refuses borrowed transaction')
        started = False
        try:
            conn.execute('BEGIN IMMEDIATE')
            started = True
            actual = _read_futrend_open_funding_claim_db(conn, runtime_scope=scope,
                symbol=symbol, expected_row=current, expected_claim_extra=extra)
            if actual['claim_sha256'] != before['claim_sha256']:
                raise ValueError('actual claim changed before source body staging')
            existing = conn.execute(f'''SELECT
                CASE WHEN typeof(body)='blob' AND length(body)<=? THEN body END,
                CASE WHEN typeof(body_bytes)='integer' THEN body_bytes END
                FROM {_TABLE} WHERE body_sha256=?''', (_MAX_BODY, fingerprint)).fetchone()
            if existing is None:
                conn.execute(f'INSERT INTO {_TABLE}(body_sha256,body,body_bytes) VALUES(?,?,?)',
                             (fingerprint, raw, len(raw)))
            elif tuple(existing) != (raw, len(raw)):
                raise ValueError('immutable OPEN source body conflicts')
            staged_ref = dict(schema=1, body_sha256=fingerprint, scope=deepcopy(scope),
                              symbol=symbol, entry_id=row_entry, revision=revision + 1)
            if not _pin_futrend_open_body_db(conn, reference=staged_ref, kind='stage'):
                raise ValueError('actual staged body pin missing')
            conn.commit()
            started = False
            fresh_worker, fresh_worker_binding = _origin('trading.futrend_open_funding_maintenance', '_advance_futrend_open_funding_row')
            fresh_reader, fresh_reader_binding = _origin('core.database', '_read_futrend_open_funding_claim_db')
            fresh_snapshot, fresh_snapshot_binding = _origin('core.database', 'read_futrend_open_funding_claim_snapshot_db')
            collector_name = 'collect_open_private_funding' if observation['kind'] == 'open_private_funding_observation_v1' else 'collect_open_legacy_funding'
            collector_module = 'trading.futrend_open_funding_source' if collector_name == 'collect_open_private_funding' else 'trading.futrend_open_funding_legacy'
            fresh_collector, fresh_collector_binding = _origin(collector_module, collector_name)
            if (fresh_worker is not worker or fresh_reader is not reader
                    or fresh_snapshot is not snapshot_reader or fresh_collector is not collector
                    or not worker_binding.matches(worker) or not fresh_worker_binding.matches(worker)
                    or not reader_binding.matches(reader) or not fresh_reader_binding.matches(reader)
                    or not snapshot_binding.matches(snapshot_reader) or not fresh_snapshot_binding.matches(snapshot_reader)
                    or not collector_binding.matches(collector) or not fresh_collector_binding.matches(collector)):
                raise ValueError('OPEN worker, collector or reader changed during source staging')
            return dict(schema=1, body_sha256=fingerprint, scope=deepcopy(scope),
                        symbol=symbol, entry_id=row_entry, revision=revision + 1)
        except BaseException as error:
            if started:
                _rollback_transaction_preserving(conn, error, 'OPEN source body staging')
            raise
    finally:
        del frame


def _read_original_open_source_body_db(conn, reference, *, scope, symbol, row):
    """Read exactly one retained body in the caller's actual SQL snapshot."""
    import json
    import sqlite3
    from trading.position_funding import _raw
    from trading.futrend_cash_batch_plan import canonical
    from trading.futrend_open_funding_observation import validate_observation
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(reference) is not dict or set(reference) != {
                'schema', 'body_sha256', 'scope', 'symbol', 'entry_id', 'revision'}
            or type(reference['schema']) is not int or reference['schema'] != 1
            or type(reference['body_sha256']) is not str or len(reference['body_sha256']) != 64
            or any(c not in '0123456789abcdef' for c in reference['body_sha256'])
            or canonical(reference['scope']) != canonical(scope)
            or reference['symbol'] != symbol or reference['entry_id'] != row.get('entry_id')
            or type(reference['revision']) is not int
            or reference['revision'] != row.get('futrend_open_funding_revision')):
        raise ValueError('invalid actual OPEN source reference')
    found = conn.execute(f'''SELECT
        CASE WHEN typeof(body)='blob' AND length(body)<=? THEN body END,
        CASE WHEN typeof(body_bytes)='integer' THEN body_bytes END
        FROM {_TABLE} WHERE body_sha256=?''', (_MAX_BODY, reference['body_sha256'])).fetchone()
    if found is None:
        return None
    raw, size = found
    if (type(raw) is not bytes or size != len(raw)
            or hashlib.sha256(raw).hexdigest() != reference['body_sha256']):
        raise ValueError('corrupt retained OPEN source body')
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('duplicate OPEN source body field')
            result[key] = value
        return result
    body = json.loads(raw, object_pairs_hook=unique)
    if (type(body) is not dict or set(body) != {'schema', 'scope', 'symbol', 'entry_id',
            'revision', 'claim_before_sha256', 'observation', 'source_body'}
            or type(body['schema']) is not int or body['schema'] != 1
            or _raw(body, _MAX_BODY) != raw
            or canonical(body['scope']) != canonical(scope) or body['symbol'] != symbol
            or body['entry_id'] != reference['entry_id'] or body['revision'] != reference['revision']):
        raise ValueError('retained OPEN source body generation mismatch')
    observation = body['observation']
    meta = validate_observation(observation,
        funding_paid=observation.get('value_usdt') if type(observation) is dict else None,
        entry_id=row.get('entry_id'), symbol=symbol + '/USDT:USDT')
    if (meta['status'] not in ('observed', 'estimated')
            or canonical(meta['value_usdt']) != canonical(row.get('funding_paid'))
            or canonical(meta) != canonical(row.get('futrend_open_funding_observation_v1'))
            or canonical(meta['observed_contracts']) != canonical(row.get('amount'))):
        from trading.futrend_economic_restore_data import RetainedEconomicBodyStale
        raise RetainedEconomicBodyStale('retained OPEN source body no longer matches actual row')
    return body


def _create_futrend_open_source_body_schema_db(conn):
    """Migration component; only the surrounding schema migration may call it."""
    conn.execute('''CREATE TABLE futrend_open_source_bodies_v1 (
        body_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=8388608),
        body_bytes INTEGER NOT NULL CHECK(typeof(body_bytes)='integer'
            AND body_bytes=length(body)))''')
    conn.execute('''CREATE TRIGGER futrend_open_source_bodies_no_update_v1
        BEFORE UPDATE ON futrend_open_source_bodies_v1
        BEGIN SELECT RAISE(ABORT, 'immutable OPEN source body'); END''')
    conn.execute('''CREATE TRIGGER futrend_open_source_bodies_no_delete_v1
        BEFORE DELETE ON futrend_open_source_bodies_v1
        BEGIN SELECT RAISE(ABORT, 'immutable OPEN source body'); END''')


def read_open_source_postimage_db(state, symbol):
    """Read real local State and its matching claim/body in one SQL snapshot."""
    from bot_utils.trade_state import TradeState, _CLAIM_EXTRA_FIELDS
    if (type(state) is not TradeState or state._bot_name != 'FUTREND'
            or state._is_futures is not True or state._carrier_context_mode_is_sim is not False):
        raise ValueError('actual FUTREND LIVE state required')
    with state._registry_lock:
        with state._lock:
            row = deepcopy(state._trades.get(symbol))
            if (type(row) is not dict or 'futrend_open_funding_checkpoint_v1' in row
                    or any(row.get(k) for k in ('claim_registry_pending', 'claim_conflict',
                                                'claim_release_pending'))
                    or state._registry_order_inflight.get(symbol, 0)
                    or symbol in state._fenced_cash_reset_inflight
                    or symbol in state._anchor_cleanup_pending
                    or symbol in state._registry_conflict_deferred):
                raise ValueError('OPEN source postimage is not stable')
            recovery_flag = 'futrend_open_source_recovery_unverified_v1'
            if recovery_flag in row:
                if row[recovery_flag] is not True:
                    raise ValueError('invalid OPEN source recovery status')
                # Body availability is DATA; only the genuine body CAS may
                # heal this conservative status. This read cannot relabel it.
                return None
            reference = row.get('futrend_open_source_body_ref_v1')
            if reference is None:
                return None
            extra = {k: deepcopy(row[k]) for k in _CLAIM_EXTRA_FIELDS if k in row}
            conn = get_connection()
            if conn.in_transaction:
                raise ValueError('OPEN source read refuses borrowed transaction')
            started = False
            try:
                conn.execute('BEGIN')
                started = True
                scope = deepcopy(state._carrier_runtime_scope)
                actual = _read_futrend_open_funding_claim_db(conn, runtime_scope=scope,
                    symbol=symbol, expected_row=row, expected_claim_extra=extra)
                body = _read_original_open_source_body_db(conn, reference,
                    scope=scope, symbol=symbol, row=row)
                conn.commit()
                return None if body is None else dict(scope=scope, symbol=symbol,
                    row=row, claim_sha256=actual['claim_sha256'], body=body)
            except BaseException as error:
                if started:
                    _rollback_transaction_preserving(conn, error, 'OPEN source postimage')
                raise


"""Conservative economic-body retention, DATA lifecycle only.

Inventory sealing and cross-lifecycle roots are deliberately unsupported;
GC reports an unsealed alarm and does not delete until a future reviewed
migration supplies complete original recovery/PIT/backup ownership proof.
"""
from copy import deepcopy

_RETENTION_PINS = 'futrend_open_source_pins_v1'


def _create_futrend_economic_retention_schema_db(conn):
    if not conn.in_transaction:
        raise ValueError('retention schema requires the original migration transaction')
    conn.execute('''CREATE TABLE futrend_open_source_pins_v1 (
        pin_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(pin_sha256)=64),
        body_sha256 TEXT NOT NULL REFERENCES futrend_open_source_bodies_v1(body_sha256),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL, symbol TEXT NOT NULL, revision INTEGER NOT NULL,
        pin_kind TEXT NOT NULL CHECK(pin_kind IN ('stage','intent_old','intent_new','claim','state','external')),
        CHECK(typeof(revision)='integer' AND revision>=1))''')
    conn.execute('CREATE INDEX futrend_open_source_pins_body_v1 ON futrend_open_source_pins_v1(body_sha256)')
    # Until source owners and all State/PIT/backup roots can be inventoried,
    # a real seal cannot be minted by a caller-provided flag or token.
    conn.execute('''CREATE TABLE futrend_open_source_retention_control_v1 (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        inventory_sealed INTEGER NOT NULL CHECK(inventory_sealed=0))''')
    conn.execute('INSERT INTO futrend_open_source_retention_control_v1 VALUES(1,0)')
    conn.execute('''CREATE TRIGGER futrend_open_source_retention_control_no_update_v1
        BEFORE UPDATE ON futrend_open_source_retention_control_v1
        BEGIN SELECT RAISE(ABORT, 'economic source inventory is not sealable'); END''')
    conn.execute('''CREATE TRIGGER futrend_open_source_retention_control_no_delete_v1
        BEFORE DELETE ON futrend_open_source_retention_control_v1
        BEGIN SELECT RAISE(ABORT, 'economic source inventory is not sealable'); END''')
    # Replace only the known v16 unconditional delete trigger during the
    # schema-checked migration. Unsealed inventory or any pin blocks delete.
    conn.execute('DROP TRIGGER futrend_open_source_bodies_no_delete_v1')
    conn.execute('''CREATE TRIGGER futrend_open_source_bodies_no_delete_v1
        BEFORE DELETE ON futrend_open_source_bodies_v1
        WHEN COALESCE((SELECT inventory_sealed FROM futrend_open_source_retention_control_v1
                       WHERE singleton=1),0) != 1
          OR EXISTS (SELECT 1 FROM futrend_open_source_pins_v1 p WHERE p.body_sha256=OLD.body_sha256)
        BEGIN SELECT RAISE(ABORT, 'economic source body is retained'); END''')


def _pin_futrend_open_body_db(conn, *, reference, kind):
    from trading.futrend_cash_batch_plan import canonical, digest
    if not conn.in_transaction or conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
        raise ValueError('retention pins require an actual FK-enforced transaction')
    if reference is None:
        return False
    if (type(reference) is not dict or set(reference) != {'schema','body_sha256','scope','symbol','entry_id','revision'}
            or type(reference['schema']) is not int or reference['schema'] != 1
            or type(reference['body_sha256']) is not str or len(reference['body_sha256']) != 64
            or any(c not in '0123456789abcdef' for c in reference['body_sha256'])
            or type(reference['scope']) is not dict
            or set(reference['scope']) != {'bot','mode','venue','account_scope'}
            or reference['scope']['bot'] != 'FUTREND' or reference['scope']['mode'] != 'LIVE'
            or reference['scope']['venue'] != 'mexc'
            or type(reference['scope']['account_scope']) is not str
            or type(reference['entry_id']) is not str or not reference['entry_id']
            or len(reference['entry_id'].encode('utf8')) > 256
            or type(reference['symbol']) is not str or not reference['symbol'] or len(reference['symbol']) > 128
            or type(reference['revision']) is not int or not 1 <= reference['revision'] < 2**63
            or kind not in ('stage','intent_old','intent_new','claim','state','external')):
        raise ValueError('invalid bounded original economic body pin')
    if conn.execute('SELECT 1 FROM futrend_open_source_bodies_v1 WHERE body_sha256=?',
                    (reference['body_sha256'],)).fetchone() is None:
        return False  # missing-body CAS recovery remains possible, no fake pin
    scope_hash = digest(reference['scope'])
    identity = dict(schema=1, kind=kind, scope=deepcopy(reference['scope']),
        symbol=reference['symbol'], entry_id=reference['entry_id'],
        revision=reference['revision'], body_sha256=reference['body_sha256'])
    pin = digest(identity)
    conn.execute('''INSERT OR IGNORE INTO futrend_open_source_pins_v1
        (pin_sha256,body_sha256,scope_sha256,entry_id,symbol,revision,pin_kind)
        VALUES(?,?,?,?,?,?,?)''', (pin,reference['body_sha256'],scope_hash,
            reference['entry_id'],reference['symbol'],reference['revision'],kind))
    row=conn.execute('''SELECT body_sha256,scope_sha256,entry_id,symbol,revision,pin_kind
        FROM futrend_open_source_pins_v1 WHERE pin_sha256=?''',(pin,)).fetchone()
    if tuple(row) != (reference['body_sha256'],scope_hash,reference['entry_id'],
                      reference['symbol'],reference['revision'],kind):
        raise ValueError('retention pin identity conflict')
    return True


def collect_futrend_economic_orphans_db(*, limit=32):
    """Bounded GC, same SQLite writer fence; unsealed inventory returns alarm.

    The seal is schema-forced false. Orphan ownership and State/claim/PIT/
    backup inventories are not yet supported; no caller can opt in to GC.
    """
    if type(limit) is not int or not 1 <= limit <= 128:
        raise ValueError('bounded retention GC limit required')
    conn=get_connection()
    if conn.in_transaction:
        raise ValueError('retention GC refuses borrowed transaction')
    started=False
    try:
        conn.execute('BEGIN IMMEDIATE')
        started=True
        if conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
            raise ValueError('retention GC requires actual FK enforcement')
        control=conn.execute('SELECT inventory_sealed FROM futrend_open_source_retention_control_v1 WHERE singleton=1').fetchone()
        if control is None or control[0] != 1:
            conn.commit()
            return {'status':'unsealed_inventory_alarm','deleted':0}
        rows=conn.execute('''SELECT b.body_sha256 FROM futrend_open_source_bodies_v1 b
            WHERE NOT EXISTS (SELECT 1 FROM futrend_open_source_pins_v1 p
                WHERE p.body_sha256=b.body_sha256)
            ORDER BY b.body_sha256 LIMIT ?''',(limit,)).fetchall()
        # A seal alone is not enough: owner/generation fencing is not yet
        # integrated. Never turn candidate rows into deletions here.
        conn.commit()
        return {'status':'owner_fence_unavailable','deleted':0,'candidates':len(rows)}
    except BaseException as error:
        if started:
            _rollback_transaction_preserving(conn,error,'economic retention GC')
        raise


def pin_futrend_open_funding_intent_db(*, runtime_scope, symbol, expected_row,
                                       expected_claim_sha256, source_ref):
    """Pin actual preimage and intended bodies before JSON intent is persisted.

    This runs outside the State lock. The original checkpoint operation must
    subsequently reacquire that lock and repeat its complete preimage check.
    """
    from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS
    from trading.futrend_cash_batch_plan import canonical
    if type(expected_row) is not dict:
        raise ValueError('actual OPEN preimage required for retention')
    expected_extra = {k:deepcopy(expected_row[k]) for k in _CLAIM_EXTRA_FIELDS if k in expected_row}
    conn=get_connection()
    if conn.in_transaction:
        raise ValueError('retention pinning refuses borrowed transaction')
    started=False
    try:
        conn.execute('BEGIN IMMEDIATE')
        started=True
        actual=_read_futrend_open_funding_claim_db(conn,runtime_scope=runtime_scope,
            symbol=symbol,expected_row=expected_row,expected_claim_extra=expected_extra)
        if actual['claim_sha256'] != expected_claim_sha256:
            raise ValueError('OPEN retention actual preimage changed')
        refs=(('intent_old', expected_row.get('futrend_open_source_body_ref_v1')),
              ('intent_old', actual['claim']['extra_json'].get('futrend_open_source_body_ref_v1')),
              ('intent_new', source_ref),
              ('state', expected_row.get('futrend_open_source_body_ref_v1')) ,
              ('state', source_ref))
        for kind,ref in refs:
            if ref is None:
                continue
            if (type(ref) is not dict or canonical(ref.get('scope')) != canonical(runtime_scope)
                    or ref.get('symbol') != symbol or ref.get('entry_id') != expected_row.get('entry_id')):
                raise ValueError('OPEN retention reference conflicts with actual generation')
            _pin_futrend_open_body_db(conn,reference=ref,kind=kind)
        conn.commit()
        return True
    except BaseException as error:
        if started:
            _rollback_transaction_preserving(conn,error,'OPEN intent retention pin')
        raise


def _release_redundant_futrend_open_pins_db(*, state, runtime_scope, symbol, expected_row):
    """Drop only duplicate current-body pins; both permanent roots stay pinned.

    Caller must finish durable State JSON while holding the existing mutation
    barrier. No obsolete-body, foreign, recovery, PIT or backup pin is freed.
    """
    import inspect
    from bot_utils.trade_state import TradeState, _CLAIM_EXTRA_FIELDS
    from trading.futrend_cash_batch_plan import canonical, digest
    from trading.native_training_qualification import _origin
    retry, binding = _origin('trading.futrend_open_funding_state', 'retry_open_funding')
    caller = inspect.currentframe().f_back
    try:
        if (type(state) is not TradeState or caller.f_code is not retry.__code__
                or caller.f_globals is not retry.__globals__ or not binding.matches(retry)
                or caller.f_locals.get('state') is not state or caller.f_locals.get('symbol') != symbol
                or caller.f_locals.get('release_row') is not expected_row
                or caller.f_locals.get('durable_release') is not True):
            raise ValueError('original durable OPEN State postimage required for release')
    finally:
        del caller
    ref=expected_row.get('futrend_open_source_body_ref_v1') if type(expected_row) is dict else None
    if ref is None:
        return 0
    if (type(ref) is not dict or canonical(ref.get('scope')) != canonical(runtime_scope)
            or ref.get('symbol') != symbol or ref.get('entry_id') != expected_row.get('entry_id')
            or ref.get('revision') != expected_row.get('futrend_open_funding_revision')):
        raise ValueError('actual State retention postimage differs')
    extra={k:deepcopy(expected_row[k]) for k in _CLAIM_EXTRA_FIELDS if k in expected_row}
    conn=get_connection()
    if conn.in_transaction:
        raise ValueError('pin release refuses borrowed transaction')
    started=False
    try:
        conn.execute('BEGIN IMMEDIATE')
        started=True
        actual=_read_futrend_open_funding_claim_db(conn,runtime_scope=runtime_scope,
            symbol=symbol,expected_row=expected_row,expected_claim_extra=extra)
        if canonical(actual['claim']['extra_json'].get('futrend_open_source_body_ref_v1')) != canonical(ref):
            raise ValueError('actual claim differs from retained State body')
        if (not _pin_futrend_open_body_db(conn,reference=ref,kind='claim')
                or not _pin_futrend_open_body_db(conn,reference=ref,kind='state')):
            raise ValueError('actual current body is unavailable')
        cursor=conn.execute('''DELETE FROM futrend_open_source_pins_v1
            WHERE body_sha256=? AND scope_sha256=? AND entry_id=? AND symbol=? AND revision=?
            AND pin_kind IN ('stage','intent_old','intent_new')
            AND EXISTS(SELECT 1 FROM futrend_open_source_pins_v1 p WHERE p.body_sha256=?
                AND p.scope_sha256=? AND p.entry_id=? AND p.symbol=? AND p.revision=? AND p.pin_kind='claim')
            AND EXISTS(SELECT 1 FROM futrend_open_source_pins_v1 p WHERE p.body_sha256=?
                AND p.scope_sha256=? AND p.entry_id=? AND p.symbol=? AND p.revision=? AND p.pin_kind='state')''',
            (ref['body_sha256'],digest(runtime_scope),ref['entry_id'],symbol,ref['revision'],
             ref['body_sha256'],digest(runtime_scope),ref['entry_id'],symbol,ref['revision'],
             ref['body_sha256'],digest(runtime_scope),ref['entry_id'],symbol,ref['revision']))
        result=cursor.rowcount
        conn.commit()
        return result
    except BaseException as error:
        if started:
            _rollback_transaction_preserving(conn,error,'redundant economic pin release')
        raise


def _observe_no_send_db(phase, conn, operand):
    """Optional invocation observer; never abort or reinterpret an original writer."""
    import sys
    from types import ModuleType
    from _contextvars import ContextVar
    module=sys.modules.get('core.futrend_episode_intent_v1')
    if type(module) is not ModuleType:
        return None
    namespace=vars(module)
    context=namespace.get('_NO_SEND_ACTIVE')
    if type(context) is not ContextVar:
        return None
    data=None
    try:
        token=context.get(None)
        if token is None or (phase!='begin' and operand is None):
            return None
        states=namespace.get('_NO_SEND_STATES')
        if type(states) is not dict:
            return None
        # Identity lookup never invokes an unqualified ContextVar value's
        # __hash__/__eq__; the original registry normally has one live owner.
        for identity,value in states.items():
            if identity is token:
                if type(value) is not dict:
                    return None
                data=value
                break
        if data is None:
            return None
        if data.get('context') is not context or type(namespace.get('_NO_SEND_TICKETS')) is not dict:
            raise ValueError('actual no-send retained context/registry differs')
        pins=data.get('pins')
        if type(pins) is not tuple:
            raise ValueError('actual no-send retained source pins differ')
        name='observe_no_send_'+phase+'_db'
        function=None
        # PRE retained identities only: no origin/source read or replaceable
        # observer/helper dispatch while the original writer owns its locks.
        for pin in pins:
            if type(pin) is not tuple or len(pin)!=4:
                raise ValueError('actual no-send retained source pin shape differs')
            module_name,path,held,proof=pin
            if type(module_name) is not str or type(path) is not str:
                raise ValueError('actual no-send source path differs')
            owner=sys.modules.get(module_name)
            if type(owner) is not ModuleType:
                raise ValueError('actual no-send observer module differs')
            for part in path.split('.'):
                if type(owner) not in (ModuleType,type):
                    raise ValueError('actual no-send observer namespace differs')
                owner=vars(owner).get(part)
                if type(owner) is staticmethod:
                    owner=owner.__func__
            if owner is not held or not proof.matches(held):
                raise ValueError('actual no-send observer closure changed before dispatch')
            if module_name=='core.futrend_episode_intent_v1' and path==name:
                function=held
        if function is None:
            raise ValueError('actual no-send observer PRE binding absent')
        return function(conn,operand)
    except BaseException:
        # Only an already inspected native data container is invalidated.
        # Do not re-enter an exchanged context/registry while handling failure.
        try:
            if type(data) is dict:
                data['valid']=False
                data['guarded']=None
        except BaseException:
            pass
        return None
