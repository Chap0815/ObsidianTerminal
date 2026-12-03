"""Bounded, exchange-neutral L2 WebSocket capture for shadow research.

The unified CCXT Pro order book intentionally is not treated as sufficient
evidence for venue-native sequence continuity.  The collector therefore never
changes orders and emits ``sequence_valid=False`` until a separate native
adapter can prove the exact venue contract.
"""
from __future__ import annotations

import asyncio
import copy
import hashlib
import inspect
import json
import math
import random
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from typing import Callable

from bot_utils.api_budget import (
    ApiCallReservation,
    record_api_error,
    try_consume_api_call,
)
from bot_utils.order_utils import (
    explicit_trade_symbol_matches,
    order_id_text_or_none,
)
from bot_utils.runtime_threads import thread_definitely_never_started
from trading.capture_trade_identity import TradeIdentityConflict
from trading.venue_recorder import (
    MAX_PARTITION_CLOCK_AGE_MS,
    SealedCapturePartitionError,
    SQLitePartitionWriter,
    VenueEvent,
    _safe_exception_summary,
)


_PUBLIC_ASYNC_CLOSE_TIMEOUT_SECONDS = 5.0
_PUBLIC_ASYNC_CLOSE_MAX_TIMEOUT_SECONDS = 60.0
_PUBLIC_OPTIONS_MAX_DEPTH = 32
_PUBLIC_OPTIONS_MAX_NODES = 10_000
_PUBLIC_ASYNC_CLOSE_RETRY_SECONDS = 1.0
_PERSIST_EXECUTOR_MAX_WORKERS = 4
_STANDARD_POOL_SUBMIT = ThreadPoolExecutor.submit
_STANDARD_POOL_SUBMIT_CODE = _STANDARD_POOL_SUBMIT.__code__
_TRADE_UPDATE_MAX_ROWS = 20_000
_TRADE_PERSIST_RETRY_INITIAL_SECONDS = 0.1
_TRADE_PERSIST_RETRY_MAX_SECONDS = 5.0
_PUBLIC_MARKET_CACHE_SECONDS = 300.0
_SNAPSHOT_RECOVERY_ATTEMPTS = 2
_SNAPSHOT_BUDGET_ENDPOINT = "l2_snapshot_fetch_order_book"
_MAX_CONNECTION_EPOCH = (1 << 63) - 1
_PUBLIC_CREDENTIAL_OPTION_KEYS = frozenset({
    "accesstoken",
    "apikey",
    "apisecret",
    "authorization",
    "clientsecret",
    "login",
    "password",
    "passphrase",
    "privatekey",
    "refreshtoken",
    "secret",
    "secretkey",
    "token",
    "twofa",
    "uid",
    "walletaddress",
    "cookie",
    "cookies",
    "setcookie",
})


def _storage_safe_identity(value, *, max_chars: int) -> bool:
    try:
        return bool(
            type(value) is str
            and value
            and value == value.strip()
            and len(value) <= max_chars
            and not any(
                codepoint < 32
                or codepoint == 127
                or 0xD800 <= codepoint <= 0xDFFF
                for codepoint in map(ord, value)
            )
        )
    except Exception:
        return False


def _capture_now_ms() -> int:
    """Exchange-anchored capture receipt time in epoch milliseconds."""
    from core.clock import now_ms

    return int(now_ms())


def _consume_async_task_result(task: asyncio.Future) -> None:
    try:
        task.exception()
    except BaseException:
        pass


class _MexcSnapshotOwner:
    """Own only native CCXT snapshot spawns on one public capture client."""

    def __init__(self, exchange) -> None:
        from ccxt.async_support.base.exchange import Exchange

        self.exchange = exchange
        self._original_spawn = exchange.spawn
        self._original_fetch_order_book = exchange.fetch_order_book
        self._snapshot_function = Exchange.load_order_book
        self._tasks: set[asyncio.Task] = set()
        self._closing = False
        self._budget_waiting: dict[asyncio.Task, str] = {}

    def budget_wait_covers(self, symbols) -> bool:
        waiting = {
            symbol for task, symbol in self._budget_waiting.items()
            if task in self._tasks and not task.done()
        }
        return bool(symbols) and set(symbols) <= waiting

    async def fetch_order_book(self, symbol, limit=None, params=None):
        # Pinned CCXT fetch2 consumes this option before signing the request.
        # Its inner retries cannot bypass admission: load_order_book owns the
        # existing recursive retry, which enters this wrapper afresh each time.
        snapshot_params = dict(params) if params is not None else {}
        snapshot_params["maxRetriesOnFailure"] = 0
        task = asyncio.current_task()
        try:
            while not self._closing:
                try:
                    reservation = try_consume_api_call(
                        _SNAPSHOT_BUDGET_ENDPOINT, return_reservation=True,
                    )
                except Exception:
                    reservation = None
                if reservation:
                    self._budget_waiting.pop(task, None)
                    if self._closing:
                        raise asyncio.CancelledError
                    try:
                        return await self._original_fetch_order_book(symbol, limit, snapshot_params)
                    except Exception:
                        if isinstance(reservation, ApiCallReservation):
                            try:
                                record_api_error(_SNAPSHOT_BUDGET_ENDPOINT, reservation)
                            except Exception:
                                pass
                        raise
                self._budget_waiting[task] = symbol
                await asyncio.sleep(0.1)
            raise asyncio.CancelledError
        finally:
            self._budget_waiting.pop(task, None)

    def spawn(self, method, *args):
        if (
            getattr(method, "__self__", None) is not self.exchange
            or getattr(method, "__func__", None) is not self._snapshot_function
        ):
            return self._original_spawn(method, *args)
        from ccxt.async_support.base.ws.future import Future

        future = Future()
        future.add_done_callback(_consume_async_task_result)
        if self._closing:
            future.cancel()
            return future
        task = asyncio.get_running_loop().create_task(method(*args))
        self._tasks.add(task)

        def completed(done):
            self._tasks.discard(done)
            if done.cancelled():
                future.cancel()
                return
            error = done.exception()
            if error is None:
                future.resolve(done.result())
            else:
                future.reject(error)

        task.add_done_callback(completed)
        return future

    async def drain(self) -> None:
        # This runs in the shielded, exact close-owner task. A snapshot which
        # defers cancellation must finish before native close or owner release.
        self._closing = True
        pending = tuple(self._tasks)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)


def _capture_write_confirmed(result) -> bool:
    if result is None:
        return True
    if type(result) is bool:
        return result
    return isinstance(result, Path)


async def close_public_async_exchange(
    exchange,
    *,
    timeout_seconds: float = _PUBLIC_ASYNC_CLOSE_TIMEOUT_SECONDS,
) -> bool:
    """Close one public async client without wedging reconnect or shutdown."""
    if type(timeout_seconds) not in (int, float):
        raise ValueError("async exchange close timeout must be finite")
    try:
        budget = float(timeout_seconds)
    except Exception as exc:
        raise ValueError("async exchange close timeout must be finite") from exc
    if (
        not math.isfinite(budget)
        or not 0.0 < budget <= _PUBLIC_ASYNC_CLOSE_MAX_TIMEOUT_SECONDS
    ):
        raise ValueError(
            "async exchange close timeout must be finite, positive, and at "
            "most 60 seconds"
        )
    try:
        close = getattr(exchange, "close", None)
    except Exception:
        return False
    if not callable(close):
        return True
    try:
        close_awaitable = close()
    except Exception:
        return False
    try:
        task = asyncio.ensure_future(close_awaitable)
    except Exception:
        if inspect.iscoroutine(close_awaitable):
            close_awaitable.close()
        return False

    deadline = asyncio.get_running_loop().time() + budget

    async def finish_bounded() -> bool:
        remaining = max(0.0, deadline - asyncio.get_running_loop().time())
        if remaining <= 0.0:
            task.cancel()
            await asyncio.sleep(0)
            if task.done():
                _consume_async_task_result(task)
            else:
                task.add_done_callback(_consume_async_task_result)
            return False
        try:
            result = await asyncio.wait_for(
                asyncio.shield(task),
                timeout=remaining,
            )
        except TimeoutError:
            task.cancel()
            # Give cancellation-aware aiohttp/CCXT cleanup one loop turn, but
            # never await a cancellation-resistant close without a deadline.
            await asyncio.sleep(0)
            if task.done():
                _consume_async_task_result(task)
            else:
                task.add_done_callback(_consume_async_task_result)
            return False
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None and current.cancelling():
                raise
            _consume_async_task_result(task)
            return False
        except Exception:
            return False
        return result is None or result is True

    cancellation_requested = False
    while True:
        try:
            closed = await finish_bounded()
        except asyncio.CancelledError:
            # Caller cancellation requests shutdown; repeated requests must
            # not skip client cleanup, while all retries share one deadline.
            cancellation_requested = True
            current = asyncio.current_task()
            if current is not None:
                while current.cancelling():
                    current.uncancel()
            continue
        if cancellation_requested:
            raise asyncio.CancelledError
        return closed


class _MexcSubscriptionRefresh(Exception):
    """A removed public subscription requires a fresh MEXC transport owner."""

    def __init__(self, *, previous_count, desired_count, removed_count, added_count):
        super().__init__("public watch roster retirement")
        # Freeze the triggering loop's requested roster, not a later universe
        # snapshot or a claim that the server acknowledged these subscriptions.
        self.roster_counts = {
            "previous_requested_count": previous_count,
            "desired_requested_count": desired_count,
            "removed_requested_count": removed_count,
            "added_requested_count": added_count,
        }


class _MexcSnapshotBudgetStall(Exception):
    """Every stale stream is waiting for local snapshot budget, not HTTP."""


class OrderBookValidationError(ValueError):
    """Raised when a unified order-book snapshot is unsafe to persist."""


class TradeValidationError(ValueError):
    """Raised when a public trade update is unsafe to persist."""


class TradePersistenceError(RuntimeError):
    """Raised internally when an accepted public-trade update is not durable."""


def _plain_sequence_tuple(value, *, limit: int | None = None) -> tuple | None:
    bounded_slice = slice(None) if limit is None else slice(0, limit)
    if isinstance(value, list):
        return tuple(list.__getitem__(value, bounded_slice))
    if isinstance(value, tuple):
        return tuple.__getitem__(value, bounded_slice)
    return None


def _owned_trade_update(trades) -> tuple[tuple | None, str | None]:
    """Classify the outer contract and own every bounded accepted update."""
    if not isinstance(trades, (list, tuple)):
        return None, "EmptyTradeUpdate"
    try:
        bounded_slice = slice(0, _TRADE_UPDATE_MAX_ROWS + 1)
        if isinstance(trades, list):
            snapshot = tuple(list.__getitem__(trades, bounded_slice))
        else:
            snapshot = tuple(tuple.__getitem__(trades, bounded_slice))
    except Exception:
        return None, "MalformedTradeUpdate"
    count = len(snapshot)
    if count <= 0:
        return None, "EmptyTradeUpdate"
    if count > _TRADE_UPDATE_MAX_ROWS:
        return None, "OversizedTradeUpdate"
    fields = ("id", "timestamp", "price", "amount", "side", "symbol")
    try:
        projected = tuple(
            {
                field: dict.get(trade, field)
                for field in fields
            }
            if isinstance(trade, dict)
            else trade
            for trade in snapshot
        )
        owned = copy.deepcopy(projected)
    except Exception:
        return None, "MalformedTradeUpdate"
    return owned, None


def _copy_public_options(
    value,
    memo: dict | None = None,
    active: set[int] | None = None,
    depth: int = 0,
    node_budget: list[int] | None = None,
):
    if memo is None:
        memo = {}
    if active is None:
        active = set()
    if node_budget is None:
        node_budget = [0]
    value_id = id(value)
    if value_id in active:
        raise ValueError("recursive public option container")
    existing = memo.get(id(value))
    if existing is not None:
        return existing
    if depth > _PUBLIC_OPTIONS_MAX_DEPTH:
        raise ValueError("public option nesting is too deep")
    node_budget[0] += 1
    if node_budget[0] > _PUBLIC_OPTIONS_MAX_NODES:
        raise ValueError("public option graph is too large")
    if isinstance(value, dict):
        copied = {}
        memo[value_id] = copied
        active.add(value_id)
        try:
            for key, item in dict.items(value):
                if not isinstance(key, str):
                    continue
                normalized_key = "".join(
                    char
                    for char in str.casefold(key)
                    if char.isalnum()
                )
                if (normalized_key in _PUBLIC_CREDENTIAL_OPTION_KEYS
                        or any(part in normalized_key for part in
                               ('apikey', 'apisecret', 'privatekey', 'authorization'))
                        or normalized_key.endswith(('accesstoken', 'refreshtoken', 'signature'))):
                    continue
                if type(key) is not str:
                    continue
                copied[key] = _copy_public_options(
                    item,
                    memo,
                    active,
                    depth + 1,
                    node_budget,
                )
        finally:
            active.remove(value_id)
        return copied
    if isinstance(value, list):
        copied = []
        memo[value_id] = copied
        active.add(value_id)
        try:
            copied.extend(
                _copy_public_options(
                    item,
                    memo,
                    active,
                    depth + 1,
                    node_budget,
                )
                for item in list.__iter__(value)
            )
        finally:
            active.remove(value_id)
        return copied
    if isinstance(value, tuple):
        active.add(value_id)
        try:
            copied = tuple(
                _copy_public_options(
                    item,
                    memo,
                    active,
                    depth + 1,
                    node_budget,
                )
                for item in tuple.__iter__(value)
            )
        finally:
            active.remove(value_id)
        memo[value_id] = copied
        return copied
    if type(value) in (str, int, float, bool, type(None)):
        return value
    raise TypeError("unsupported public option value")


def _copy_public_proxy_setting(value):
    if type(value) is str:
        return value if len(value) > 0 else None
    if not isinstance(value, dict):
        return None
    copied = {}
    for key, item in dict.items(value):
        if (
            type(key) is not str
            or len(key) == 0
            or type(item) is not str
            or len(item) == 0
        ):
            return None
        copied[key] = item
    return copied or None


def build_public_network_config(exchange, *, new_updates: bool = False) -> dict:
    """Copy public-market and network settings without copying credentials."""
    if type(new_updates) is not bool:
        raise ValueError("new_updates must be boolean")
    config: dict = {"enableRateLimit": True, "newUpdates": new_updates}
    try:
        timeout = getattr(exchange, "timeout", None)
    except Exception:
        timeout = None
    if type(timeout) is int and 0 < timeout <= 3_600_000:
        config["timeout"] = timeout
    try:
        options = getattr(exchange, "options", None)
    except Exception:
        options = None
    raw_options = options if isinstance(options, dict) else None
    if raw_options is not None:
        try:
            copied_options = _copy_public_options(raw_options)
        except Exception:
            pass
        else:
            if copied_options:
                config["options"] = copied_options
    if new_updates:
        public_options = config.setdefault("options", {})
        raw_trades_limit = dict.get(public_options, "tradesLimit")
        trades_limit = (
            raw_trades_limit
            if type(raw_trades_limit) is int and raw_trades_limit >= 0
            else 0
        )
        public_options["tradesLimit"] = min(
            _TRADE_UPDATE_MAX_ROWS,
            max(10_000, trades_limit),
        )
    for key in (
        "proxies",
        "proxyUrl",
        "httpProxy",
        "httpsProxy",
        "wsProxy",
        "wssProxy",
    ):
        try:
            value = getattr(exchange, key, None)
        except Exception:
            continue
        copied_value = _copy_public_proxy_setting(value)
        if copied_value is not None:
            config[key] = copied_value
    return config


def build_public_async_config(exchange, *, new_updates: bool = False) -> dict:
    config = build_public_network_config(exchange, new_updates=new_updates)
    from config.native_async_tls_policy import public_async_tls_config
    return public_async_tls_config(exchange, config)


def _finite_positive(value, label: str) -> float:
    if type(value) is bool:
        raise OrderBookValidationError(f"{label} is boolean")
    if type(value) not in (int, float, str):
        raise OrderBookValidationError(f"{label} is not numeric")
    try:
        parsed = float(value)
    except Exception as exc:
        raise OrderBookValidationError(f"{label} is not numeric") from exc
    if not math.isfinite(parsed) or parsed <= 0:
        raise OrderBookValidationError(f"{label} must be finite and positive")
    return parsed


def _normalize_side(raw, *, side: str, limit: int) -> list[list[float]]:
    if isinstance(raw, list):
        snapshot = list.__getitem__(raw, slice(0, limit))
    elif isinstance(raw, tuple):
        snapshot = tuple.__getitem__(raw, slice(0, limit))
    else:
        snapshot = ()
    if not snapshot:
        raise OrderBookValidationError(f"{side} is empty")
    result: list[list[float]] = []
    previous_price: float | None = None
    for index, level in enumerate(snapshot):
        if isinstance(level, list):
            level_length = list.__len__(level)
            item_at = list.__getitem__
        elif isinstance(level, tuple):
            level_length = tuple.__len__(level)
            item_at = tuple.__getitem__
        else:
            level_length = 0
            item_at = None
        if level_length < 2 or item_at is None:
            raise OrderBookValidationError(f"{side}[{index}] is malformed")
        price = _finite_positive(item_at(level, 0), f"{side}[{index}].price")
        amount = _finite_positive(item_at(level, 1), f"{side}[{index}].amount")
        if previous_price is not None:
            out_of_order = (
                price >= previous_price if side == "bids" else price <= previous_price
            )
            if out_of_order:
                raise OrderBookValidationError(f"{side} is not strictly sorted")
        result.append([price, amount])
        previous_price = price
    return result


def normalize_order_book(book: dict, *, depth_levels: int) -> dict:
    """Return a JSON-safe, bounded book or reject the complete snapshot."""
    if not isinstance(book, dict):
        raise OrderBookValidationError("order book is not a mapping")
    if type(depth_levels) is not int or not 1 <= depth_levels <= 100:
        raise OrderBookValidationError(
            "depth_levels must be an integer between 1 and 100"
        )
    limit = depth_levels
    bids = _normalize_side(dict.get(book, "bids"), side="bids", limit=limit)
    asks = _normalize_side(dict.get(book, "asks"), side="asks", limit=limit)
    if bids[0][0] >= asks[0][0]:
        raise OrderBookValidationError("order book is crossed or locked")

    timestamp = dict.get(book, "timestamp")
    if timestamp is not None:
        if type(timestamp) is bool:
            raise OrderBookValidationError("timestamp is boolean")
        if type(timestamp) not in (int, float, str):
            raise OrderBookValidationError("timestamp is invalid")
        try:
            timestamp_value = float(timestamp)
        except Exception as exc:
            raise OrderBookValidationError("timestamp is invalid") from exc
        if (
            not math.isfinite(timestamp_value)
            or timestamp_value <= 0
            or not timestamp_value.is_integer()
        ):
            raise OrderBookValidationError(
                "timestamp must be a finite positive integer"
            )
        timestamp = int(timestamp_value)

    nonce = dict.get(book, "nonce")
    if type(nonce) is bool:
        nonce = None
    elif type(nonce) is float:
        nonce = int(nonce) if math.isfinite(nonce) and nonce.is_integer() else None
    elif nonce is not None and type(nonce) not in (int, str):
        nonce = None
    if type(nonce) is str:
        if (
            not nonce
            or nonce != nonce.strip()
            or len(nonce) > 256
            or any(
                codepoint < 32
                or codepoint == 127
                or 0xD800 <= codepoint <= 0xDFFF
                for codepoint in map(ord, nonce)
            )
        ):
            nonce = None
    if type(nonce) is int and (nonce < 0 or nonce >= 10**256):
        nonce = None
    elif type(nonce) is str:
        try:
            numeric_nonce = int(nonce)
        except ValueError:
            pass
        else:
            if numeric_nonce < 0 or numeric_nonce >= 10**256:
                nonce = None
    return {
        "bids": bids,
        "asks": asks,
        "timestamp": timestamp,
        "nonce": nonce,
    }


class L2ShadowCollector:
    """Consume every update, persist bounded snapshots, and remain fail-closed."""

    INVALID_WARNING_INTERVAL_SECONDS = 60.0
    TRADE_DEDUP_MAX_IDS_PER_SYMBOL = 20_000

    def __init__(
        self,
        exchange,
        root: str | Path,
        *,
        writer=None,
        max_symbols: int = 8,
        depth_levels: int = 20,
        sample_interval_seconds: float = 1.0,
        stale_after_ms: int = 5_000,
        reconnect_max_seconds: float = 120.0,
        log_event=None,
        async_exchange_factory: Callable[[dict], object] | None = None,
    ) -> None:
        if type(max_symbols) is not int or not 1 <= max_symbols <= 50:
            raise ValueError(
                "max_symbols must be an integer between 1 and 50"
            )
        if type(depth_levels) is not int or not 5 <= depth_levels <= 100:
            raise ValueError(
                "depth_levels must be an integer between 5 and 100"
            )
        if (
            type(sample_interval_seconds) not in (int, float)
            or not math.isfinite(sample_interval_seconds)
            or not 0.25 <= sample_interval_seconds <= 60
        ):
            raise ValueError(
                "sample_interval_seconds must be a finite number between "
                "0.25 and 60"
            )
        if (
            type(stale_after_ms) is not int
            or not 250 <= stale_after_ms <= 60_000
        ):
            raise ValueError(
                "stale_after_ms must be an integer between 250 and 60000"
            )
        if (
            type(reconnect_max_seconds) not in (int, float)
            or not math.isfinite(reconnect_max_seconds)
            or not 2 <= reconnect_max_seconds <= 120
        ):
            raise ValueError(
                "reconnect_max_seconds must be a finite number between "
                "2 and 120"
            )
        if async_exchange_factory is not None and not callable(
            async_exchange_factory
        ):
            raise ValueError("async_exchange_factory must be callable")
        if log_event is not None and not callable(log_event):
            raise ValueError("log_event must be callable")
        self.exchange = exchange
        raw_exchange_id = getattr(exchange, "id", None)
        if raw_exchange_id is None or (
            type(raw_exchange_id) is str and not raw_exchange_id
        ):
            self.exchange_id = type(exchange).__name__.lower()
        elif type(raw_exchange_id) is str:
            self.exchange_id = raw_exchange_id.lower()
        else:
            raise ValueError("exchange identity is invalid")
        if not _storage_safe_identity(self.exchange_id, max_chars=64):
            raise ValueError("exchange identity is invalid")
        self.writer = (
            writer if writer is not None else SQLitePartitionWriter(root)
        )
        self._owns_writer = writer is None
        self.max_symbols = max_symbols
        self.depth_levels = depth_levels
        self.sample_interval = float(sample_interval_seconds)
        self.stale_after_ms = stale_after_ms
        self.reconnect_max_seconds = float(reconnect_max_seconds)
        self.log_event = log_event
        self._async_exchange_factory = async_exchange_factory
        self._symbols: tuple[str, ...] = ()
        self._symbols_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._last_persist: dict[str, float] = {}
        self._last_nonce: dict[str, object] = {}
        self._nonce_regressions_since_sample: dict[str, int] = {}
        self._updates_since_sample: dict[str, int] = {}
        self._invalid_warning_state: dict[str, tuple[float, int]] = {}
        self._recent_trade_evidence: dict[
            str, OrderedDict[str, tuple[int, float, float, str]]
        ] = {}
        self._connection_epoch = 0
        self._health_lock = threading.Lock()
        self._health_session_active = True
        self._health_seen_symbols: set[str] = set()
        self._health_last_persist_monotonic: dict[str, float] = {}
        self._health_trade_watcher_symbols: set[str] = set()
        self._health_trade_invalid_symbols: set[str] = set()
        self._health_last_trade_monotonic: dict[str, float] = {}
        self._health_trade_duplicates_suppressed = 0
        self._health_transport_errors_total = 0
        self._health_transport_errors_consecutive = 0
        self._health_last_transport_error = ""
        self._health_last_interruption_wall_ts: float | None = None
        sample_health_window = self.sample_interval * 3.0
        if not math.isfinite(sample_health_window):
            sample_health_window = 10.0
        self._health_stale_after_seconds = max(
            10.0,
            sample_health_window,
            self.stale_after_ms / 1000.0 * 2.0,
        )
        # Initial MEXC subscriptions are serialized internally and can take
        # materially longer than an already-live stream's stale threshold.
        # Do not create a reconnect loop before the first sample can arrive.
        self._health_startup_grace_seconds = max(
            60.0,
            self._health_stale_after_seconds * 3.0,
        )
        self._health_error_type: str | None = None
        self._health_reconnect_attempts = 0
        self._health_ok_logged = False
        self._thread: threading.Thread | None = None
        self._lifecycle_lock = threading.Lock()
        self._worker_state: dict | None = None
        self._run_generation = 0
        self._shutdown_event: threading.Event | None = None
        self._stop_event = threading.Event()
        self._async_clients_lock = threading.Lock()
        self._async_clients: list[object] = []
        self._async_setup_candidate = None
        self._snapshot_owners: dict[int, _MexcSnapshotOwner] = {}
        self._persist_work_lock = threading.Lock()
        self._persist_work_states: dict[object, dict] = {}
        self._owned_writer_close_lock = threading.Lock()
        self._owned_writer_terminal = False
        self._owned_writer_closed = False

    @property
    def is_alive(self) -> bool:
        return bool(self._thread and self._thread.is_alive())

    @property
    def is_healthy(self) -> bool:
        desired = set(self._symbol_snapshot())
        now = time.monotonic()
        with self._health_lock:
            fresh = all(
                symbol in self._health_last_persist_monotonic
                and math.isfinite(self._health_last_persist_monotonic[symbol])
                and 0.0
                <= now - self._health_last_persist_monotonic[symbol]
                <= self._health_stale_after_seconds
                for symbol in desired
            )
            return bool(
                self._health_session_active
                and desired
                and self._health_ok_logged
                and desired.issubset(self._health_seen_symbols)
                and fresh
            )

    @property
    def trades_healthy(self) -> bool:
        desired = set(self._symbol_snapshot())
        with self._health_lock:
            return bool(
                self._health_session_active
                and desired
                and desired.issubset(self._health_trade_watcher_symbols)
                and not desired.intersection(
                    self._health_trade_invalid_symbols
                )
            )

    def health_snapshot(self) -> dict:
        desired = tuple(self._symbol_snapshot())
        now = time.monotonic()
        with self._state_lock:
            connection_epoch = self._connection_epoch
        with self._health_lock:
            return {
                "connection_epoch": connection_epoch,
                "reconnect_attempts": self._health_reconnect_attempts,
                "connection_error_type": self._health_error_type,
                "l2_missing_or_stale": sorted(
                    symbol
                    for symbol in desired
                    if not self._health_session_active
                    or symbol not in self._health_last_persist_monotonic
                    or not 0.0
                    <= now - self._health_last_persist_monotonic[symbol]
                    <= self._health_stale_after_seconds
                ),
                "trade_missing_or_stale": sorted(
                    symbol
                    for symbol in desired
                    if not self._health_session_active
                    or symbol not in self._health_trade_watcher_symbols
                    or symbol in self._health_trade_invalid_symbols
                ),
                "trade_duplicates_suppressed": (
                    self._health_trade_duplicates_suppressed
                ),
                "transport_errors_total": self._health_transport_errors_total,
                "transport_errors_consecutive": (
                    self._health_transport_errors_consecutive
                ),
                "last_transport_error": self._health_last_transport_error,
                "last_interruption_wall_ts": (
                    self._health_last_interruption_wall_ts
                ),
            }

    def _log(self, message: str, level: str = "INFO") -> None:
        if self.log_event is None:
            return
        try:
            self.log_event(f"[L2Shadow:{self.exchange_id}] {message}", level)
        except Exception:
            pass

    def update_symbols(self, symbols) -> bool | None:
        if not isinstance(symbols, (list, tuple)):
            return False
        try:
            normalized = _plain_sequence_tuple(symbols)
            if normalized is None:
                return False
            if any(
                not _storage_safe_identity(item, max_chars=256)
                for item in normalized
            ):
                return False
            unique = tuple(dict.fromkeys(normalized))[: self.max_symbols]
        except Exception:
            return False
        with self._symbols_lock:
            previous = set(self._symbols)
            self._symbols = unique
        active = set(unique)
        with self._state_lock:
            for state in (
                self._last_persist,
                self._last_nonce,
                self._nonce_regressions_since_sample,
                self._updates_since_sample,
                self._invalid_warning_state,
                self._recent_trade_evidence,
            ):
                for symbol in set(state) - active:
                    state.pop(symbol, None)
        with self._health_lock:
            self._health_seen_symbols.intersection_update(active)
            self._health_trade_watcher_symbols.intersection_update(active)
            self._health_trade_invalid_symbols.intersection_update(active)
            for symbol in set(self._health_last_persist_monotonic) - active:
                self._health_last_persist_monotonic.pop(symbol, None)
            for symbol in set(self._health_last_trade_monotonic) - active:
                self._health_last_trade_monotonic.pop(symbol, None)
            if active - previous:
                # A newly selected stream belongs to a new validation
                # generation; do not inherit the prior universe's healthy
                # latch before every desired symbol has produced a sample.
                # Once the previous generation proved healthy, its transport
                # incident is resolved.  Retaining that context would report
                # the same reconnect recovery again for every universe growth.
                if self._health_ok_logged:
                    self._health_error_type = None
                    self._health_reconnect_attempts = 0
                self._health_ok_logged = False

    def _symbol_snapshot(self) -> tuple[str, ...]:
        with self._symbols_lock:
            return self._symbols

    def _event_universe(
        self,
        symbol: str,
        universe: tuple[str, ...] | None,
    ) -> tuple[str, ...] | None:
        raw = self._symbol_snapshot() if universe is None else universe
        try:
            normalized = _plain_sequence_tuple(
                raw,
                limit=self.max_symbols + 1,
            )
        except Exception:
            return None
        if not normalized or len(normalized) > self.max_symbols:
            return None
        if (
            any(
                not _storage_safe_identity(item, max_chars=256)
                for item in normalized
            )
            or len(normalized) != len(set(normalized))
            or symbol not in normalized
        ):
            return None
        return normalized

    def _should_stop(self) -> bool:
        if self._stop_event.is_set():
            return True
        if self._shutdown_event is None:
            return False
        try:
            requested = self._shutdown_event.is_set()
        except Exception:
            return True
        return requested if type(requested) is bool else True

    @staticmethod
    def _iso8601(timestamp_ms: int) -> str:
        return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )

    def _capture_clocks(
        self,
        received_ms: int | None,
        observed_at_monotonic: float | None,
    ) -> tuple[int, float, str] | None:
        if received_ms is None:
            received_ms = _capture_now_ms()
        if type(received_ms) is not int or received_ms <= 0:
            return None
        try:
            received_time = self._iso8601(received_ms)
        except (OverflowError, OSError, TypeError, ValueError):
            return None
        if observed_at_monotonic is None:
            observed_at_monotonic = time.monotonic()
        if (
            type(observed_at_monotonic) not in (int, float)
            or not math.isfinite(observed_at_monotonic)
            or observed_at_monotonic < 0
            or observed_at_monotonic > time.monotonic()
        ):
            return None
        return received_ms, float(observed_at_monotonic), received_time

    @staticmethod
    def _valid_connection_epoch(connection_epoch: int | None) -> bool:
        return connection_epoch is None or (
            type(connection_epoch) is int
            and 0 <= connection_epoch <= _MAX_CONNECTION_EPOCH
        )

    def _market_id(self, symbol: str) -> str:
        try:
            markets = getattr(self.exchange, "markets", None)
            if not isinstance(markets, dict):
                return symbol
            market = dict.get(markets, symbol)
            if not isinstance(market, dict):
                return symbol
            raw_market_id = dict.get(market, "id")
            market_id = raw_market_id if type(raw_market_id) is str else symbol
            if not _storage_safe_identity(market_id, max_chars=256):
                return symbol
            return market_id
        except Exception:
            return symbol

    @staticmethod
    def _nonce_is_monotonic(previous, current) -> bool | None:
        if previous is None or current is None:
            return None
        try:
            return int(current) >= int(previous)
        except Exception:
            return None

    def record_order_book(
        self,
        symbol: str,
        book: dict,
        *,
        received_ms: int | None = None,
        observed_at_monotonic: float | None = None,
        connection_epoch: int | None = None,
        universe: tuple[str, ...] | None = None,
    ) -> bool:
        """Validate and optionally persist one sampled unified snapshot."""
        if not _storage_safe_identity(symbol, max_chars=256):
            return False
        try:
            raw_book_symbol = (
                dict.get(book, "symbol")
                if isinstance(book, dict)
                else None
            )
            if (
                raw_book_symbol is not None
                and (
                    type(raw_book_symbol) is not str
                    or raw_book_symbol != str.strip(raw_book_symbol)
                    or not explicit_trade_symbol_matches(
                        {"symbol": raw_book_symbol}, symbol
                    )
                )
            ):
                raise OrderBookValidationError(
                    "order book identity is invalid"
                )
            normalized = normalize_order_book(book, depth_levels=self.depth_levels)
        except OrderBookValidationError as exc:
            self._mark_l2_unhealthy(symbol, type(exc).__name__)
            self._log_invalid_snapshot(symbol, exc)
            return False

        event_universe = self._event_universe(symbol, universe)
        if event_universe is None:
            self._mark_l2_unhealthy(symbol, "InvalidCaptureUniverse")
            self._log(
                f"invalid capture universe for L2 symbol {symbol}",
                "WARN",
            )
            return False
        clocks = self._capture_clocks(received_ms, observed_at_monotonic)
        if clocks is None:
            self._mark_l2_unhealthy(symbol, "InvalidCaptureClock")
            return False
        received_ms, now_monotonic, received_time = clocks
        if not self._valid_connection_epoch(connection_epoch):
            self._mark_l2_unhealthy(symbol, "InvalidConnectionEpoch")
            return False
        with self._state_lock:
            previous_nonce = self._last_nonce.get(symbol)
            current_nonce = normalized["nonce"]
            nonce_monotonic = self._nonce_is_monotonic(previous_nonce, current_nonce)
            if current_nonce is not None:
                try:
                    current_nonce_value = int(current_nonce)
                    previous_nonce_value = (
                        None if previous_nonce is None else int(previous_nonce)
                    )
                except Exception:
                    current_nonce_value = None
                    previous_nonce_value = None
                if (
                    previous_nonce_value is not None
                    and current_nonce_value is not None
                    and current_nonce_value < previous_nonce_value
                ):
                    self._nonce_regressions_since_sample[symbol] = (
                        self._nonce_regressions_since_sample.get(symbol, 0) + 1
                    )
                elif (
                    current_nonce_value is not None
                    and (
                        previous_nonce_value is None
                        or current_nonce_value > previous_nonce_value
                    )
                ):
                    # Preserve a high-water mark. A throttled regression must
                    # not lower the comparison basis for the next persisted
                    # sample and thereby disappear from evidence.
                    self._last_nonce[symbol] = current_nonce_value
            updates = self._updates_since_sample.get(symbol, 0) + 1
            self._updates_since_sample[symbol] = updates
            previous_persist = self._last_persist.get(symbol)
            if (
                previous_persist is not None
                and now_monotonic - previous_persist < self.sample_interval
            ):
                return False
            self._last_persist[symbol] = now_monotonic
            self._updates_since_sample[symbol] = 0
            nonce_regressions = self._nonce_regressions_since_sample.get(
                symbol, 0
            )
            if nonce_regressions:
                nonce_monotonic = False
            if connection_epoch is None:
                connection_epoch = self._connection_epoch

        flags = ["sequence_unverified"]
        exchange_ms = normalized["timestamp"]
        raw_fallback_exchange_ms = None
        if exchange_ms is None:
            flags.append("missing_exchange_timestamp")
            exchange_ms = received_ms
            exchange_time = received_time
        else:
            try:
                exchange_time = self._iso8601(exchange_ms)
            except (OverflowError, OSError, ValueError):
                flags.append("invalid_exchange_timestamp")
                exchange_ms = received_ms
                exchange_time = received_time
            else:
                age_ms = received_ms - exchange_ms
                if age_ms > self.stale_after_ms:
                    flags.append("stale_exchange_timestamp")
                    if age_ms > MAX_PARTITION_CLOCK_AGE_MS:
                        raw_fallback_exchange_ms = exchange_ms
                        exchange_ms = received_ms
                        exchange_time = received_time
                elif age_ms < -30_000:
                    flags.append("future_exchange_timestamp")
                    raw_fallback_exchange_ms = exchange_ms
                    exchange_ms = received_ms
                    exchange_time = received_time
        if nonce_monotonic is False:
            flags.append("non_monotonic_nonce")

        payload = {
            "venue": self.exchange_id,
            "symbol": symbol,
            "universe": list(event_universe),
            "bids": normalized["bids"],
            "asks": normalized["asks"],
            "nonce": normalized["nonce"],
            "nonce_monotonic": nonce_monotonic,
            "sequence_valid": False,
            "sequence_status": "unverified_unified_orderbook",
            "stream_source": "ccxt_pro",
            "connection_epoch": connection_epoch,
            "updates_since_sample": updates,
            "sample_interval_ms": int(self.sample_interval * 1000),
        }
        if raw_fallback_exchange_ms is not None:
            payload["raw_exchange_timestamp_ms"] = raw_fallback_exchange_ms
        quality_flags = tuple(flags)
        digest = hashlib.blake2s(
            json.dumps(
                {
                    "payload": payload,
                    "quality_flags": quality_flags,
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8"),
            digest_size=8,
        ).hexdigest()
        market_id = self._market_id(symbol)
        event = VenueEvent(
            event_id=(
                f"l2_stream:{self.exchange_id}:{market_id}:"
                f"{exchange_ms}:{received_ms}:{digest}"
            ),
            kind="l2_stream",
            market_id=market_id,
            exchange_time=exchange_time,
            received_time=received_time,
            payload=payload,
            quality_flags=quality_flags,
        )
        try:
            if not _capture_write_confirmed(self.writer.write(event)):
                raise RuntimeError("L2 capture writer rejected event")
        except Exception as exc:
            # A failed write did not satisfy the sampling contract. Roll back
            # only our own reservation (a slower concurrent write may already
            # have replaced it) and preserve every observed update so the next
            # snapshot reports the complete aggregation window.
            with self._state_lock:
                if self._last_persist.get(symbol) == now_monotonic:
                    if previous_persist is None:
                        self._last_persist.pop(symbol, None)
                    else:
                        self._last_persist[symbol] = previous_persist
                    concurrent_updates = self._updates_since_sample.get(symbol, 0)
                    self._updates_since_sample[symbol] = updates + concurrent_updates
            self._log(f"storage error for {symbol}: {type(exc).__name__}", "WARN")
            self._mark_l2_unhealthy(symbol, type(exc).__name__)
            return False
        with self._state_lock:
            current_regressions = self._nonce_regressions_since_sample.get(
                symbol, 0
            )
            remaining_regressions = max(
                0, current_regressions - nonce_regressions
            )
            if remaining_regressions:
                self._nonce_regressions_since_sample[symbol] = (
                    remaining_regressions
                )
            else:
                self._nonce_regressions_since_sample.pop(symbol, None)
        disqualifying_flags = set(flags) - {"sequence_unverified"}
        if disqualifying_flags:
            self._mark_l2_unhealthy(
                symbol,
                sorted(disqualifying_flags)[0],
            )
        else:
            self._mark_l2_healthy(
                symbol,
                observed_at_monotonic=now_monotonic,
            )
        return True

    def record_trades(
        self,
        symbol: str,
        trades,
        *,
        received_ms: int | None = None,
        observed_at_monotonic: float | None = None,
        connection_epoch: int | None = None,
        universe: tuple[str, ...] | None = None,
        _raise_storage_error: bool = False,
    ) -> bool:
        """Persist one bounded CCXT-Pro public-trade update."""
        if not _storage_safe_identity(symbol, max_chars=256):
            return False
        if not isinstance(trades, (list, tuple)):
            self._mark_trade_unhealthy(symbol, "EmptyTradeUpdate")
            return False
        try:
            bounded_slice = slice(0, _TRADE_UPDATE_MAX_ROWS + 1)
            if isinstance(trades, list):
                trades = tuple(list.__getitem__(trades, bounded_slice))
            else:
                trades = tuple(tuple.__getitem__(trades, bounded_slice))
            trade_count = len(trades)
        except Exception:
            self._mark_trade_unhealthy(symbol, "MalformedTradeUpdate")
            return False
        if trade_count <= 0:
            self._mark_trade_unhealthy(symbol, "EmptyTradeUpdate")
            return False
        if trade_count > _TRADE_UPDATE_MAX_ROWS:
            self._mark_trade_unhealthy(symbol, "OversizedTradeUpdate")
            return False
        event_universe = self._event_universe(symbol, universe)
        if event_universe is None:
            self._mark_trade_unhealthy(symbol, "InvalidCaptureUniverse")
            self._log(
                f"invalid capture universe for trade symbol {symbol}",
                "WARN",
            )
            return False
        clocks = self._capture_clocks(received_ms, observed_at_monotonic)
        if clocks is None:
            self._mark_trade_unhealthy(symbol, "InvalidCaptureClock")
            return False
        received_ms, observed_at_monotonic, received_time = clocks
        if not self._valid_connection_epoch(connection_epoch):
            self._mark_trade_unhealthy(symbol, "InvalidConnectionEpoch")
            return False
        if connection_epoch is None:
            with self._state_lock:
                connection_epoch = self._connection_epoch
        normalized = []
        exchange_times: dict[int, str] = {}
        duplicate_count = 0
        stale_trade_count = 0
        seen: dict[str, tuple] = {}
        try:
            for index, trade in enumerate(trades):
                if not isinstance(trade, dict):
                    raise TradeValidationError(f"trade[{index}] is malformed")
                raw_trade_symbol = dict.get(trade, "symbol")
                if (
                    raw_trade_symbol is not None
                    and (
                        type(raw_trade_symbol) is not str
                        or raw_trade_symbol != str.strip(raw_trade_symbol)
                        or not explicit_trade_symbol_matches(
                            {"symbol": raw_trade_symbol}, symbol
                        )
                    )
                ):
                    raise TradeValidationError(
                        f"trade[{index}] identity is invalid"
                    )
                raw_trade_id = dict.get(trade, "id")
                trade_id = order_id_text_or_none(raw_trade_id)
                if (
                    isinstance(raw_trade_id, str)
                    and (
                        type(raw_trade_id) is not str
                        or raw_trade_id != str.strip(raw_trade_id)
                    )
                ) or (
                    isinstance(raw_trade_id, int)
                    and (
                        type(raw_trade_id) is not int
                        or raw_trade_id < 0
                    )
                ) or (
                    trade_id is not None
                    and not _storage_safe_identity(trade_id, max_chars=256)
                ):
                    trade_id = None
                timestamp = _finite_positive(
                    dict.get(trade, "timestamp"), f"trade[{index}].timestamp"
                )
                price = _finite_positive(
                    dict.get(trade, "price"), f"trade[{index}].price"
                )
                amount = _finite_positive(
                    dict.get(trade, "amount"), f"trade[{index}].amount"
                )
                if not timestamp.is_integer() or timestamp > received_ms + 30_000:
                    raise TradeValidationError(f"trade[{index}].timestamp is invalid")
                if received_ms - timestamp > MAX_PARTITION_CLOCK_AGE_MS:
                    stale_trade_count += 1
                    continue
                timestamp_ms = int(timestamp)
                try:
                    exchange_time = exchange_times.get(timestamp_ms)
                    if exchange_time is None:
                        exchange_time = self._iso8601(timestamp_ms)
                        exchange_times[timestamp_ms] = exchange_time
                except (OverflowError, OSError, ValueError) as exc:
                    raise TradeValidationError(
                        f"trade[{index}].timestamp is unrepresentable"
                    ) from exc
                raw_side = dict.get(trade, "side")
                if type(raw_side) is not str or raw_side != str.strip(raw_side):
                    raise TradeValidationError(
                        f"trade[{index}] identity is invalid"
                    )
                side = str.lower(raw_side)
                if trade_id is None or side not in {"buy", "sell"}:
                    raise TradeValidationError(f"trade[{index}] identity is invalid")
                evidence = (timestamp_ms, price, amount, side)
                previous = seen.get(trade_id)
                if previous == evidence:
                    duplicate_count += 1
                    continue
                if previous is not None:
                    raise TradeValidationError(
                        f"trade[{index}] id conflicts within update"
                    )
                seen[trade_id] = evidence
                normalized.append({
                    "id": trade_id,
                    "timestamp": timestamp_ms,
                    "price": price,
                    "amount": amount,
                    "side": side,
                })
        except (OrderBookValidationError, TradeValidationError) as exc:
            self._mark_trade_unhealthy(symbol, type(exc).__name__)
            self._log(f"invalid trade update for {symbol}: {exc}", "WARN")
            return False
        normalized.sort(key=lambda row: (row["timestamp"], row["id"]))
        filtered = []
        conflict = None
        with self._state_lock:
            recent = self._recent_trade_evidence.get(symbol)
            for trade in normalized:
                evidence = (
                    trade["timestamp"],
                    trade["price"],
                    trade["amount"],
                    trade["side"],
                )
                previous = recent.get(trade["id"]) if recent is not None else None
                if previous is None:
                    filtered.append(trade)
                elif previous == evidence:
                    duplicate_count += 1
                else:
                    conflict = trade["id"]
                    break
        if conflict is not None:
            self._mark_trade_unhealthy(symbol, "ConflictingTradeIdentity")
            self._log(
                f"trade identity conflict for {symbol}: {conflict[:100]}",
                "WARN",
            )
            return False
        normalized = filtered
        if not normalized:
            if duplicate_count:
                with self._health_lock:
                    self._health_trade_duplicates_suppressed += duplicate_count
            if stale_trade_count:
                self._mark_trade_unhealthy(symbol, "StaleTradeTimestamp")
                self._log(
                    f"stale trade backlog rejected for {symbol}: "
                    f"{stale_trade_count} row(s)",
                    "WARN",
                )
                return False
            self._mark_trade_healthy(
                symbol,
                observed_at_monotonic=observed_at_monotonic,
            )
            return True
        # A websocket update can straddle UTC midnight. Split it before the
        # partition writer sees it so every embedded trade belongs to the
        # partition selected by the event exchange time.
        groups: dict[str, list[dict]] = {}
        for trade in normalized:
            trade_day = exchange_times[trade["timestamp"]][:10]
            groups.setdefault(trade_day, []).append(trade)
        market_id = self._market_id(symbol)
        sealed_days = []
        try:
            for trade_day, day_trades in sorted(groups.items()):
                payload = {
                    "venue": self.exchange_id,
                    "symbol": symbol,
                    "universe": list(event_universe),
                    "trades": day_trades,
                    "stream_source": "ccxt_pro",
                    "connection_epoch": connection_epoch,
                    "continuity_status": "websocket_observed_id_deduplicated",
                }
                quality_flags = (
                    ("stale_trade_timestamp",)
                    if stale_trade_count else ()
                )
                digest = hashlib.blake2s(
                    json.dumps(
                        {
                            "payload": payload,
                            "quality_flags": quality_flags,
                        },
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8"),
                    digest_size=8,
                ).hexdigest()
                latest_ms = max(row["timestamp"] for row in day_trades)
                event = VenueEvent(
                    event_id=(
                        f"trades:{self.exchange_id}:{market_id}:"
                        f"{trade_day}:{latest_ms}:{received_ms}:{digest}"
                    ),
                    kind="trades",
                    market_id=market_id,
                    exchange_time=exchange_times[latest_ms],
                    received_time=received_time,
                    payload=payload,
                    quality_flags=quality_flags,
                )
                try:
                    if not _capture_write_confirmed(self.writer.write(event)):
                        raise RuntimeError(
                            "trade capture writer rejected event"
                        )
                except SealedCapturePartitionError:
                    # One reconnect update may contain an immutable old UTC
                    # group followed by writable current evidence. Preserve
                    # every later group while keeping this sample unhealthy.
                    sealed_days.append(trade_day)
                    continue
                # Commit identity knowledge only after this partition write
                # succeeds. If a midnight-split update fails on its later
                # partition, retrying can suppress the already-durable group
                # while still persisting the missing group.
                with self._state_lock:
                    recent = self._recent_trade_evidence.setdefault(
                        symbol, OrderedDict()
                    )
                    for trade in day_trades:
                        recent[trade["id"]] = (
                            trade["timestamp"],
                            trade["price"],
                            trade["amount"],
                            trade["side"],
                        )
                        recent.move_to_end(trade["id"])
                    while len(recent) > self.TRADE_DEDUP_MAX_IDS_PER_SYMBOL:
                        recent.popitem(last=False)
        except Exception as exc:
            self._mark_trade_unhealthy(symbol, type(exc).__name__)
            self._log(f"trade storage error for {symbol}: {type(exc).__name__}", "WARN")
            if _raise_storage_error:
                raise TradePersistenceError(
                    f"trade storage failed for {symbol}"
                ) from exc
            return False
        if duplicate_count:
            with self._health_lock:
                self._health_trade_duplicates_suppressed += duplicate_count
        if sealed_days:
            self._mark_trade_unhealthy(
                symbol, "SealedCapturePartitionError"
            )
            self._log(
                f"sealed trade partition rejected for {symbol}: "
                + ",".join(sealed_days[:8]),
                "WARN",
            )
            return False
        if stale_trade_count:
            self._mark_trade_unhealthy(symbol, "StaleTradeTimestamp")
            self._log(
                f"stale trade backlog rejected for {symbol}: "
                f"{stale_trade_count} row(s)",
                "WARN",
            )
            return False
        self._mark_trade_healthy(
            symbol,
            observed_at_monotonic=observed_at_monotonic,
        )
        return True

    def _log_invalid_snapshot(
        self,
        symbol: str,
        exc: OrderBookValidationError,
    ) -> None:
        now = time.monotonic()
        suppressed = 0
        should_log = False
        with self._state_lock:
            previous = self._invalid_warning_state.get(symbol)
            if (
                previous is None
                or now - previous[0] >= self.INVALID_WARNING_INTERVAL_SECONDS
            ):
                suppressed = previous[1] if previous is not None else 0
                self._invalid_warning_state[symbol] = (now, 0)
                should_log = True
            else:
                self._invalid_warning_state[symbol] = (
                    previous[0],
                    previous[1] + 1,
                )
        if not should_log:
            return
        suffix = ""
        if suppressed:
            noun = "warning" if suppressed == 1 else "warnings"
            suffix = f" ({suppressed} repeated {noun} suppressed)"
        self._log(f"invalid {symbol} snapshot: {exc}{suffix}", "WARN")

    def _begin_health_check(
        self,
        *,
        error_type: str | None,
        reconnect_attempts: int,
    ) -> None:
        with self._health_lock:
            self._health_seen_symbols.clear()
            self._health_last_persist_monotonic.clear()
            self._health_trade_watcher_symbols.clear()
            self._health_trade_invalid_symbols.clear()
            self._health_last_trade_monotonic.clear()
            self._health_error_type = error_type
            self._health_reconnect_attempts = reconnect_attempts
            self._health_ok_logged = False

    def _begin_connection_epoch(
        self,
        *,
        error_type: str | None,
        reconnect_attempts: int,
    ) -> None:
        # A transport reconnect leaves an unobserved sequence gap. Start a
        # fresh sampling generation so the first new snapshot is immediate and
        # never compares its nonce with evidence from the previous connection.
        next_epoch = getattr(self.writer, "next_connection_epoch", None)
        epoch = next_epoch() if callable(next_epoch) else self._connection_epoch + 1
        if (
            type(epoch) is not int
            or not 0 < epoch <= _MAX_CONNECTION_EPOCH
        ):
            raise RuntimeError("connection epoch is invalid")
        self._begin_health_check(
            error_type=error_type,
            reconnect_attempts=reconnect_attempts,
        )
        with self._state_lock:
            self._last_persist.clear()
            self._last_nonce.clear()
            self._nonce_regressions_since_sample.clear()
            self._updates_since_sample.clear()
            self._connection_epoch = epoch
        with self._health_lock:
            self._health_session_active = True

    def _mark_l2_healthy(
        self,
        symbol: str,
        *,
        observed_at_monotonic: float,
    ) -> None:
        desired = set(self._symbol_snapshot())
        if not desired or symbol not in desired:
            return
        with self._health_lock:
            if not self._health_session_active:
                return
            self._health_last_persist_monotonic[symbol] = (
                observed_at_monotonic
            )
            if self._health_ok_logged:
                return
            self._health_seen_symbols.add(symbol)
            if not desired.issubset(self._health_seen_symbols):
                return
            error_type = self._health_error_type
            attempts = self._health_reconnect_attempts
            self._health_ok_logged = True
            self._health_transport_errors_consecutive = 0
        if error_type is None:
            self._log(
                f"L2 research data healthy ({len(desired)}/{len(desired)} symbols)",
                "OK",
            )
            return
        self._log(
            f"L2 research data restored after {error_type} "
            f"({attempts} reconnect attempt{'s' if attempts != 1 else ''})",
            "OK",
        )

    def _mark_l2_unhealthy(self, symbol: str, error_type: str) -> None:
        desired = set(self._symbol_snapshot())
        if not desired or symbol not in desired:
            return
        with self._health_lock:
            self._health_seen_symbols.discard(symbol)
            self._health_last_persist_monotonic.pop(symbol, None)
            self._health_ok_logged = False
            self._health_error_type = str(error_type or "InvalidL2Sample")[:100]

    def _mark_trade_healthy(
        self,
        symbol: str,
        *,
        observed_at_monotonic: float,
    ) -> None:
        desired = set(self._symbol_snapshot())
        if symbol not in desired:
            return
        with self._health_lock:
            # A valid callback is also direct evidence that the watcher is
            # active. This keeps record_trades useful in isolated diagnostics.
            if not self._health_session_active:
                return
            self._health_trade_watcher_symbols.add(symbol)
            self._health_trade_invalid_symbols.discard(symbol)
            self._health_last_trade_monotonic[symbol] = observed_at_monotonic

    def _mark_trade_unhealthy(self, symbol: str, error_type: str) -> None:
        desired = set(self._symbol_snapshot())
        if symbol not in desired:
            return
        with self._health_lock:
            self._health_trade_invalid_symbols.add(symbol)
            self._health_error_type = str(error_type or "InvalidTradeSample")[:100]

    def _mark_trade_watcher_active(self, symbol: str) -> None:
        if symbol not in set(self._symbol_snapshot()):
            return
        with self._health_lock:
            self._health_trade_watcher_symbols.add(symbol)

    def _mark_trade_watcher_inactive(self, symbol: str) -> None:
        with self._health_lock:
            self._health_trade_watcher_symbols.discard(symbol)

    def _make_async_exchange(self, *, new_updates: bool = False):
        if self._async_setup_candidate is not None:
            raise RuntimeError('unconfirmed async setup owner requires cleanup')
        config = build_public_async_config(
            self.exchange,
            new_updates=new_updates,
        )
        from config.native_async_tls_policy import install_native_async_tls
        from ccxt.async_support.base.exchange import Exchange
        if self._async_exchange_factory is not None:
            exchange = self._async_exchange_factory(config)
            self._retain_async_client(exchange)
            # Explicit protocol-only fixtures remain available; actual SDK
            # clients from injected factories get the same native admission.
            return install_native_async_tls(exchange) if isinstance(exchange, Exchange) else exchange
        import ccxt.pro as ccxt_pro

        exchange_class = getattr(ccxt_pro, self.exchange_id, None)
        if exchange_class is None:
            raise RuntimeError(f"ccxt.pro has no adapter for {self.exchange_id}")
        exchange = exchange_class(config)
        self._retain_async_client(exchange)
        return install_native_async_tls(exchange)

    def _retain_async_client(self, exchange) -> None:
        with self._async_clients_lock:
            self._async_setup_candidate = exchange
            if not any(exchange is client for client in self._async_clients):
                self._async_clients.append(exchange)
            self._async_setup_candidate = None

    def _register_async_client(self, exchange) -> None:
        self._retain_async_client(exchange)
        if self.exchange_id == "mexc" and exchange is not self.exchange:
            from ccxt.async_support.base.exchange import Exchange

            if isinstance(exchange, Exchange) and exchange.id == "mexc":
                if id(exchange) not in self._snapshot_owners:
                    from ccxt.async_support.mexc import mexc as Mexc

                    fetch = exchange.fetch_order_book
                    if (
                        getattr(fetch, "__self__", None) is not exchange
                        or getattr(fetch, "__func__", None) is not Mexc.fetch_order_book
                        or getattr(exchange.load_order_book, "__self__", None) is not exchange
                        or getattr(exchange.load_order_book, "__func__", None) is not Exchange.load_order_book
                    ):
                        raise ValueError("unsupported public MEXC snapshot fetch override")
                    owner = _MexcSnapshotOwner(exchange)
                    exchange.spawn = owner.spawn
                    exchange.fetch_order_book = owner.fetch_order_book
                    self._snapshot_owners[id(exchange)] = owner

    def _release_async_client(self, exchange) -> None:
        with self._async_clients_lock:
            self._async_clients = [
                client for client in self._async_clients if client is not exchange
            ]
            if self._async_setup_candidate is exchange:
                self._async_setup_candidate = None
        self._snapshot_owners.pop(id(exchange), None)

    def _persist_registry(self) -> tuple[threading.Lock, dict[object, dict]]:
        """Return the exact accepted-work registry, including legacy probes."""
        lock = getattr(self, "_persist_work_lock", None)
        if lock is None:
            lock = threading.Lock()
            self._persist_work_lock = lock
        states = getattr(self, "_persist_work_states", None)
        if states is None:
            states = {}
            self._persist_work_states = states
        return lock, states

    def _wait_for_persist_work(self, *, deadline: float | None) -> bool:
        """Wait boundedly until every accepted persistence callback is done."""
        lock, states = self._persist_registry()
        while True:
            if deadline is None:
                lock.acquire()
            else:
                lock_timeout = min(
                    max(0.0, deadline - time.monotonic()),
                    threading.TIMEOUT_MAX,
                )
                if not lock.acquire(timeout=lock_timeout):
                    return False
            try:
                pending = list(states.values())
            finally:
                lock.release()
            if not pending:
                return True
            if deadline is None:
                pending[0]["done"].wait()
                continue
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0.0:
                return False
            pending[0]["done"].wait(timeout=remaining)

    async def _drain_persist_work_async(self) -> bool:
        """Drain exact accepted work, deferring owner cancellation until close."""
        cancelled = False
        lock, states = self._persist_registry()
        while True:
            with lock:
                if not states:
                    return cancelled
            try:
                await asyncio.sleep(0.01)
            except asyncio.CancelledError:
                cancelled = True
                current = asyncio.current_task()
                if current is not None:
                    while current.cancelling():
                        current.uncancel()

    async def _close_owned_async_client(self, exchange) -> bool:
        """Keep one exact close owner until the client confirms completion."""
        failure_logged = False
        close_task = None
        cancelled = False

        async def invoke_close() -> bool:
            owner = self._snapshot_owners.get(id(exchange))
            if owner is not None and owner.exchange is exchange:
                await owner.drain()
            close = getattr(exchange, "close", None)
            if not callable(close):
                return True
            result = await close()
            return result is None or result is True

        while True:
            closed = False
            try:
                if close_task is None:
                    close_task = asyncio.ensure_future(invoke_close())
                closed = await asyncio.wait_for(
                    asyncio.shield(close_task),
                    timeout=_PUBLIC_ASYNC_CLOSE_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                if not failure_logged:
                    self._log(
                        "async exchange close timed out; retaining exact owner",
                        "WARN",
                    )
                    failure_logged = True
                continue
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None:
                    cancelled = cancelled or bool(current.cancelling())
                    while current.cancelling():
                        current.uncancel()
                if close_task is None or not close_task.done():
                    continue
                try:
                    closed = close_task.result()
                except asyncio.CancelledError:
                    close_task = None
                except Exception as exc:
                    if not failure_logged:
                        self._log(
                            f"async exchange close failed ({type(exc).__name__}); "
                            f"retrying",
                            "WARN",
                        )
                        failure_logged = True
                    close_task = None
            except Exception as exc:
                if not failure_logged:
                    self._log(
                        f"async exchange close failed ({type(exc).__name__}); "
                        f"retrying",
                        "WARN",
                    )
                    failure_logged = True
                close_task = None
            if closed is True:
                self._release_async_client(exchange)
                return cancelled
            if not failure_logged:
                self._log(
                    "async exchange close was not confirmed; retrying",
                    "WARN",
                )
                failure_logged = True
            close_task = None
            try:
                await asyncio.sleep(_PUBLIC_ASYNC_CLOSE_RETRY_SECONDS)
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current is not None:
                    cancelled = cancelled or bool(current.cancelling())
                    while current.cancelling():
                        current.uncancel()

    async def _persist_off_loop(self, callback, *args, **kwargs):
        """Keep the loop responsive and drain durable work before cancellation."""
        executor = getattr(self, "_persist_executor", None)
        if executor is not None:
            try:
                executor_submit = getattr(executor, "submit", None)
            except Exception as exc:
                raise RuntimeError("persist executor is invalid") from exc
            if not callable(executor_submit):
                raise RuntimeError("persist executor is invalid")
        loop = asyncio.get_running_loop()
        callback_work = partial(callback, *args, **kwargs)
        lock, states = self._persist_registry()
        token = object()
        state = {"done": threading.Event()}
        with lock:
            states[token] = state

        def tracked_work():
            try:
                return callback_work()
            finally:
                with lock:
                    if states.get(token) is state:
                        states.pop(token, None)
                    state["done"].set()

        if executor is not None:
            try:
                task = loop.run_in_executor(executor, tracked_work)
            except RuntimeError as exc:
                # Thread startup can raise after accepting work. Only explicit
                # rejections raised inside the original standard-pool submit
                # prove it was not accepted; deeper/wrapped failures do not.
                origin = exc.__traceback__
                while origin is not None and origin.tb_next is not None:
                    origin = origin.tb_next
                if (
                    type(executor) is ThreadPoolExecutor
                    and getattr(executor_submit, "__func__", None) is _STANDARD_POOL_SUBMIT
                    and type(exc) is RuntimeError
                    and str(exc) in {
                        "cannot schedule new futures after shutdown",
                        "cannot schedule new futures after interpreter shutdown",
                    }
                    and origin is not None
                    and origin.tb_frame.f_code is _STANDARD_POOL_SUBMIT_CODE
                    and origin.tb_frame.f_locals.get("self") is executor
                ):
                    with lock:
                        if states.get(token) is state:
                            states.pop(token, None)
                        state["done"].set()
                raise
        else:
            work_awaitable = asyncio.to_thread(tracked_work)
            try:
                task = asyncio.create_task(work_awaitable)
            except BaseException:
                work_awaitable.close()
                with lock:
                    if states.get(token) is state:
                        states.pop(token, None)
                    state["done"].set()
                raise
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if current is not None:
                while current.cancelling():
                    current.uncancel()
            # A second cancellation must not interrupt ownership drain and
            # admit a parallel retry of the same accepted event. Collapse any
            # additional requests into the one terminal cancellation that is
            # re-raised only after this exact persist task has finished.
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    if current is not None:
                        while current.cancelling():
                            current.uncancel()
                    continue
                except BaseException:
                    break
            _consume_async_task_result(task)
            raise asyncio.CancelledError

    async def _watch_symbol(self, async_exchange, symbol: str) -> None:
        snapshot_retries = 0
        while not self._should_stop() and symbol in self._symbol_snapshot():
            try:
                observed_book = await async_exchange.watch_order_book(
                    symbol,
                    self.depth_levels,
                )
            except Exception as exc:
                if (
                    self.exchange_id != "mexc"
                    or snapshot_retries >= _SNAPSHOT_RECOVERY_ATTEMPTS
                    or not self._snapshot_retry_in_progress(async_exchange, symbol, exc)
                ):
                    raise
                # CCXT's snapshot loader rejects this watch future before
                # retrying the REST snapshot itself. Re-await that existing
                # subscription instead of tearing down both public transports.
                snapshot_retries += 1
                self._mark_l2_unhealthy(symbol, type(exc).__name__)
                try:
                    from core.logger import log_struct
                    log_struct(
                        "l2_shadow_snapshot_retry", exchange=self.exchange_id,
                        symbol=symbol, error_type=type(exc).__name__,
                        retry_attempt=snapshot_retries,
                    )
                except Exception:
                    pass
                continue
            snapshot_retries = 0
            received_ms = _capture_now_ms()
            observed_at_monotonic = time.monotonic()
            try:
                raw_book_symbol = (
                    dict.get(observed_book, "symbol")
                    if isinstance(observed_book, dict)
                    else None
                )
                if raw_book_symbol is not None and (
                    type(raw_book_symbol) is not str
                    or raw_book_symbol != str.strip(raw_book_symbol)
                    or not explicit_trade_symbol_matches(
                        {"symbol": raw_book_symbol}, symbol
                    )
                ):
                    raise OrderBookValidationError(
                        "order book identity is invalid"
                    )
                book = normalize_order_book(
                    observed_book,
                    depth_levels=self.depth_levels,
                )
            except OrderBookValidationError as exc:
                self._mark_l2_unhealthy(symbol, type(exc).__name__)
                self._log_invalid_snapshot(symbol, exc)
                continue
            universe = self._symbol_snapshot()
            with self._state_lock:
                connection_epoch = self._connection_epoch
            if symbol not in universe:
                return
            await self._persist_off_loop(
                self.record_order_book,
                symbol,
                book,
                received_ms=received_ms,
                observed_at_monotonic=observed_at_monotonic,
                connection_epoch=connection_epoch,
                universe=universe,
            )

    async def _persist_trade_update(
        self,
        symbol: str,
        trades,
        *,
        received_ms: int,
        observed_at_monotonic: float,
        connection_epoch: int,
        universe: tuple[str, ...],
    ) -> bool:
        """Keep one accepted trade update owned until terminally handled."""
        retry_delay = _TRADE_PERSIST_RETRY_INITIAL_SECONDS
        cancellation_requested = False
        while True:
            try:
                persisted = await self._persist_off_loop(
                    self.record_trades,
                    symbol,
                    trades,
                    received_ms=received_ms,
                    observed_at_monotonic=observed_at_monotonic,
                    connection_epoch=connection_epoch,
                    universe=universe,
                    _raise_storage_error=True,
                )
            except asyncio.CancelledError:
                cancellation_requested = True
                current = asyncio.current_task()
                if current is not None:
                    current.uncancel()
                continue
            except TradePersistenceError as exc:
                if isinstance(exc.__cause__, (SealedCapturePartitionError, TradeIdentityConflict)):
                    # A sealed day is intentionally immutable, so replaying
                    # this exact accepted update can never become durable.
                    # record_trades already marked the stream unhealthy and
                    # logged the rejected evidence; release only this terminal
                    # item so the watcher can observe a newer valid update.
                    return False
                try:
                    await asyncio.sleep(retry_delay)
                except asyncio.CancelledError:
                    cancellation_requested = True
                    current = asyncio.current_task()
                    if current is not None:
                        current.uncancel()
                retry_delay = min(
                    retry_delay * 2.0,
                    _TRADE_PERSIST_RETRY_MAX_SECONDS,
                )
                continue
            if cancellation_requested:
                raise asyncio.CancelledError
            return persisted

    async def _watch_trade_symbol(self, async_exchange, symbol: str) -> None:
        watcher = getattr(async_exchange, "watch_trades", None)
        if not callable(watcher):
            while not self._should_stop() and symbol in self._symbol_snapshot():
                await asyncio.sleep(0.25)
            return
        self._mark_trade_watcher_active(symbol)
        try:
            while not self._should_stop() and symbol in self._symbol_snapshot():
                trades, invalid_reason = _owned_trade_update(
                    await watcher(symbol)
                )
                if invalid_reason is not None:
                    self._mark_trade_unhealthy(symbol, invalid_reason)
                    continue
                received_ms = _capture_now_ms()
                observed_at_monotonic = time.monotonic()
                universe = self._symbol_snapshot()
                with self._state_lock:
                    connection_epoch = self._connection_epoch
                await self._persist_trade_update(
                    symbol,
                    trades,
                    received_ms=received_ms,
                    observed_at_monotonic=observed_at_monotonic,
                    connection_epoch=connection_epoch,
                    universe=universe,
                )
        finally:
            self._mark_trade_watcher_inactive(symbol)

    async def _watch_session(self, l2_exchange, trade_exchange=None) -> None:
        # MEXC's CCXT-Pro adapter can starve order-book subscriptions when
        # public trades share the same transport. Keep the two evidence
        # streams isolated; a fault in either still restarts the whole epoch.
        if trade_exchange is None:
            trade_exchange = l2_exchange
        tasks: dict[tuple[str, str], asyncio.Task] = {}
        task_started: dict[tuple[str, str], float] = {}
        subscribed_symbols: set[str] = set()
        partial_stale: tuple[str, ...] = ()
        mexc_stale_since: dict[str, float] = {}
        try:
            while not self._should_stop():
                desired = set(self._symbol_snapshot())
                if self.exchange_id == "mexc":
                    if subscribed_symbols - desired:
                        # Cancelling a watch leaves the remote subscription alive.
                        # Remember watchers that already returned on retirement.
                        raise _MexcSubscriptionRefresh(
                            previous_count=len(subscribed_symbols),
                            desired_count=len(desired),
                            removed_count=len(subscribed_symbols - desired),
                            added_count=len(desired - subscribed_symbols),
                        )
                    subscribed_symbols.update(desired)
                retired = []
                for key in set(tasks):
                    if key[1] in desired:
                        continue
                    task = tasks.pop(key)
                    task_started.pop(key, None)
                    task.cancel()
                    retired.append(task)
                if retired:
                    await asyncio.gather(*retired, return_exceptions=True)
                for symbol in desired:
                    l2_key = ("l2", symbol)
                    trade_key = ("trades", symbol)
                    if l2_key not in tasks:
                        tasks[l2_key] = asyncio.create_task(
                            self._watch_symbol(l2_exchange, symbol),
                            name=f"l2-{self.exchange_id}-{symbol}",
                        )
                        task_started[l2_key] = time.monotonic()
                    if trade_key not in tasks:
                        tasks[trade_key] = asyncio.create_task(
                            self._watch_trade_symbol(trade_exchange, symbol),
                            name=f"trades-{self.exchange_id}-{symbol}",
                        )
                        task_started[trade_key] = time.monotonic()
                if not tasks:
                    await asyncio.sleep(0.1)
                    continue
                done, _pending = await asyncio.wait(
                    tuple(tasks.values()),
                    timeout=0.25,
                    return_when=asyncio.FIRST_EXCEPTION,
                )
                now = time.monotonic()
                with self._health_lock:
                    l2_last = dict(self._health_last_persist_monotonic)
                stale = [
                    symbol
                    for kind, symbol in tasks
                    if kind == "l2"
                    and (
                        (
                            symbol in l2_last
                            and now - l2_last[symbol]
                            > self._health_stale_after_seconds
                        )
                        or (
                            symbol not in l2_last
                            and now - task_started.get((kind, symbol), now)
                            > self._health_startup_grace_seconds
                        )
                    )
                ]
                if self.exchange_id == "mexc":
                    mexc_stale_since = {
                        symbol: mexc_stale_since.get(symbol, now)
                        for symbol in stale
                    }
                    # A quiet or briefly invalid symbol must not interrupt
                    # healthy public streams. Keep its original subscription
                    # alive, with health still stale, for the existing startup
                    # recovery window. Rewatching the same CCXT subscription
                    # would not actually resubscribe. A whole-roster stall or
                    # persistent partial stall still needs a fresh client.
                    if stale and any(
                        now - since >= self._health_startup_grace_seconds
                        for since in mexc_stale_since.values()
                    ):
                        if self._snapshot_budget_covers_stale(l2_exchange, stale):
                            raise _MexcSnapshotBudgetStall()
                        raise TimeoutError(
                            "L2 watcher stale for " + ",".join(sorted(stale))
                        )
                recovering = {
                    symbol
                    for symbol in partial_stale
                    if ("l2", symbol) in tasks
                    and (
                        symbol not in l2_last
                        or l2_last[symbol]
                        < task_started.get(("l2", symbol), now)
                    )
                }
                stale_signature = tuple(sorted(set(stale) | recovering))
                desired_l2 = {
                    symbol for kind, symbol in tasks if kind == "l2"
                }
                if stale and set(stale) == desired_l2:
                    if self._snapshot_budget_covers_stale(l2_exchange, stale):
                        raise _MexcSnapshotBudgetStall()
                    raise TimeoutError(
                        "L2 watcher stale for " + ",".join(sorted(stale))
                    )
                if stale_signature != partial_stale:
                    if stale_signature:
                        self._log(
                            "partial L2 staleness; healthy subscriptions "
                            "remain active (" + ",".join(stale_signature) + ")",
                            "WARN",
                        )
                    elif partial_stale:
                        self._log("partial L2 staleness recovered", "OK")
                    partial_stale = stale_signature
                if stale and self.exchange_id != "mexc":
                    retired_stale = []
                    for symbol in stale:
                        key = ("l2", symbol)
                        task = tasks.pop(key, None)
                        task_started.pop(key, None)
                        if task is not None:
                            task.cancel()
                            retired_stale.append(task)
                    if retired_stale:
                        done.difference_update(retired_stale)
                        await asyncio.gather(
                            *retired_stale, return_exceptions=True
                        )
                    with self._state_lock:
                        for symbol in stale:
                            for state in (
                                self._last_persist,
                                self._last_nonce,
                                self._nonce_regressions_since_sample,
                                self._updates_since_sample,
                            ):
                                state.pop(symbol, None)
                    with self._health_lock:
                        for symbol in stale:
                            self._health_last_persist_monotonic.pop(
                                symbol, None
                            )
                for task in done:
                    key = next(key for key, value in tasks.items() if value is task)
                    kind, symbol = key
                    tasks.pop(key, None)
                    task_started.pop(key, None)
                    if task.cancelled():
                        continue
                    exception = task.exception()
                    if exception is not None:
                        raise exception
                    if (
                        symbol in set(self._symbol_snapshot())
                        and not self._should_stop()
                    ):
                        raise RuntimeError(
                            f"{kind} watcher ended unexpectedly for {symbol}"
                        )
        finally:
            if self.exchange_id == "mexc":
                with self._health_lock:
                    self._health_session_active = False
            for task in tasks.values():
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks.values(), return_exceptions=True)

    async def _interruptible_sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while not self._should_stop() and time.monotonic() < deadline:
            await asyncio.sleep(min(0.25, max(0.0, deadline - time.monotonic())))

    def _snapshot_budget_covers_stale(self, exchange, stale) -> bool:
        if self.exchange_id != "mexc":
            return False
        owner = self._snapshot_owners.get(id(exchange))
        return (
            owner is not None and owner.exchange is exchange
            and owner.budget_wait_covers(stale)
        )

    def _handle_loop_exception(self, loop, context: dict) -> None:
        """Hide the known ccxt callback cancellation, delegate every other fault."""
        source = f"{context.get('message', '')} {context.get('handle', '')}"
        if (
            isinstance(context.get("exception"), asyncio.CancelledError)
            and "exchange.spawn.<locals>.callback" in source.lower()
        ):
            return
        loop.default_exception_handler(context)

    async def _run_with_exception_handler(self) -> None:
        """Scope the cancellation filter to this collector's private loop."""
        loop = asyncio.get_running_loop()
        previous_handler = loop.get_exception_handler()
        executor = ThreadPoolExecutor(
            max_workers=_PERSIST_EXECUTOR_MAX_WORKERS,
            thread_name_prefix="venue-persist",
        )
        self._persist_executor = executor
        loop.set_exception_handler(self._handle_loop_exception)
        try:
            await self._run_async()
        finally:
            loop.set_exception_handler(previous_handler)
            self._persist_executor = None
            executor.shutdown(wait=True, cancel_futures=True)

    @staticmethod
    def _snapshot_retry_in_progress(exchange, symbol: str, exc: Exception) -> bool:
        from ccxt.base.errors import ExchangeNotAvailable, RequestTimeout

        if not isinstance(exc, (ExchangeNotAvailable, RequestTimeout)):
            return False
        trace = exc.__traceback__
        while trace is not None:
            frame = trace.tb_frame
            if (
                frame.f_globals.get("__name__") == "ccxt.async_support.base.exchange"
                and frame.f_code.co_name == "load_order_book"
                and frame.f_locals.get("self") is exchange
                and frame.f_locals.get("symbol") == symbol
            ):
                return True
            trace = trace.tb_next
        return False

    def _public_market_snapshot(self, exchange):
        # Capture-only, detached public data: never retain a closed transport
        # or borrow mutable metadata from the trading client's exchange.
        if (
            self.exchange_id != "mexc"
            or getattr(exchange, "id", None) != "mexc"
            or not callable(getattr(exchange, "set_markets", None))
        ):
            return None
        markets = getattr(exchange, "markets", None)
        currencies = getattr(exchange, "currencies", None)
        if not isinstance(markets, dict) or not markets or not isinstance(currencies, dict):
            return None
        if not all(
            isinstance(markets.get(symbol), dict)
            and markets[symbol].get("symbol") == symbol
            and isinstance(markets[symbol].get("id"), str)
            and bool(markets[symbol]["id"])
            for symbol in self._symbol_snapshot()
        ):
            return None
        try:
            return copy.deepcopy((markets, currencies))
        except Exception:
            # The cache is optional; a successful fresh load remains usable.
            return None

    async def _run_async(self) -> None:
        backoff = 2.0
        last_error_type: str | None = None
        reconnect_attempts = 0
        last_warning_at = 0.0
        market_cache = None
        market_cache_at = 0.0
        while not self._should_stop():
            if self.exchange_id == "mexc" and not self._symbol_snapshot():
                await self._interruptible_sleep(0.25)
                continue
            l2_exchange = None
            trade_exchange = None
            refresh_requested = False
            budget_stalled = False
            cancelled_during_cleanup = False
            try:
                use_cached_markets = (
                    self.exchange_id == "mexc"
                    and market_cache is not None
                    and 0.0 <= time.monotonic() - market_cache_at < _PUBLIC_MARKET_CACHE_SECONDS
                    and set(self._symbol_snapshot()).issubset(market_cache[0])
                )
                endpoint = "l2_stream_load_markets"
                if not use_cached_markets:
                    try:
                        reservation = try_consume_api_call(
                            endpoint,
                            return_reservation=True,
                        )
                    except Exception as budget_exc:
                        raise RuntimeError(
                            "l2 load_markets API budget gate unavailable"
                        ) from budget_exc
                    if not reservation:
                        raise RuntimeError("l2 load_markets API budget exhausted")
                l2_exchange = self._make_async_exchange(new_updates=False)
                self._register_async_client(l2_exchange)
                try:
                    if use_cached_markets:
                        try:
                            if getattr(l2_exchange, "id", None) != self.exchange_id:
                                raise ValueError("cached market exchange identity mismatch")
                            l2_exchange.set_markets(*copy.deepcopy(market_cache))
                        except Exception:
                            market_cache = None
                            raise
                    else:
                        await l2_exchange.load_markets()
                        market_cache = self._public_market_snapshot(l2_exchange)
                        market_cache_at = time.monotonic()
                except Exception:
                    if not use_cached_markets and isinstance(reservation, ApiCallReservation):
                        try:
                            record_api_error(endpoint, reservation)
                        except Exception:
                            pass
                    raise
                trade_exchange = self._make_async_exchange(new_updates=True)
                self._register_async_client(trade_exchange)
                share_markets = getattr(
                    trade_exchange, "set_markets_from_exchange", None
                )
                if not callable(share_markets):
                    raise RuntimeError(
                        "trade transport cannot share loaded market metadata"
                    )
                # Two transports remain independently owned for MEXC stream
                # isolation, sharing only public market metadata loaded once
                # or restored from this collector's bounded detached cache.
                share_markets(l2_exchange)
                self._begin_connection_epoch(
                    error_type=last_error_type,
                    reconnect_attempts=reconnect_attempts,
                )
                if last_error_type is None:
                    self._log(
                        f"transport connected; validating L2 research data "
                        f"(epoch {self._connection_epoch})",
                    )
                else:
                    self._log(
                        f"transport reconnected after {last_error_type}; "
                        f"validating L2 research data "
                        f"(epoch {self._connection_epoch})",
                    )
                await self._watch_session(l2_exchange, trade_exchange)
            except asyncio.CancelledError:
                break
            except _MexcSubscriptionRefresh as exc:
                refresh_requested = True
                self._log("capture subscription set changed; refreshing public transports", "INFO")
                try:
                    from core.logger import log_struct
                    log_struct(
                        "l2_subscription_refresh_requested",
                        exchange=self.exchange_id,
                        level="INFO",
                        reason="requested_roster_retirement",
                        connection_epoch=self._connection_epoch,
                        **exc.roster_counts,
                    )
                except Exception:
                    pass
            except _MexcSnapshotBudgetStall:
                budget_stalled = True
                with self._health_lock:
                    self._health_last_interruption_wall_ts = _capture_now_ms() / 1000.0
                self._log("L2 snapshot waiting for local API budget; capture remains degraded", "WARN")
            except Exception as exc:
                if market_cache is not None:
                    from ccxt.base.errors import ArgumentsRequired, BadRequest
                    if isinstance(exc, (ArgumentsRequired, BadRequest)):
                        market_cache = None
                error_type, error_detail = _safe_exception_summary(exc)
                interruption_wall_ts = _capture_now_ms() / 1000.0
                with self._health_lock:
                    was_healthy = self._health_ok_logged
                    self._health_ok_logged = False
                    if was_healthy:
                        self._health_transport_errors_consecutive = 0
                        reconnect_attempts = 0
                        last_error_type = None
                        backoff = 2.0
                    reconnect_attempts += 1
                    self._health_transport_errors_total += 1
                    self._health_transport_errors_consecutive += 1
                    self._health_last_transport_error = (
                        f"{error_type}: {error_detail}"
                    )
                    self._health_last_interruption_wall_ts = (
                        interruption_wall_ts
                    )
                    self._health_reconnect_attempts = reconnect_attempts
                    self._health_error_type = error_type
                try:
                    from core.logger import log_struct
                    log_struct(
                        "l2_shadow_interruption",
                        exchange=self.exchange_id,
                        error_type=error_type,
                        detail=error_detail,
                        reconnect_attempt=reconnect_attempts,
                    )
                except Exception:
                    pass
                now = time.monotonic()
                if (
                    reconnect_attempts == 1
                    or error_type != last_error_type
                    or now - last_warning_at >= 30.0
                ):
                    suffix = (
                        ""
                        if reconnect_attempts == 1
                        else f" (attempt {reconnect_attempts})"
                    )
                    self._log(
                        f"L2 research data interrupted ({error_type}); trading "
                        f"and position monitoring are unaffected; reconnecting "
                        f"automatically{suffix}",
                        "WARN",
                    )
                    last_warning_at = now
                last_error_type = error_type
            finally:
                if self.exchange_id == "mexc":
                    with self._health_lock:
                        self._health_session_active = False
                    cancelled_during_cleanup = await self._drain_persist_work_async()
                    self._begin_health_check(
                        error_type=(
                            "SnapshotBudgetStall" if budget_stalled else
                            "SubscriptionRefresh" if refresh_requested else last_error_type
                        ),
                        reconnect_attempts=reconnect_attempts,
                    )
                exchanges = []
                with self._async_clients_lock:
                    pending_setup = [*self._async_clients, self._async_setup_candidate]
                for exchange in (trade_exchange, l2_exchange, *pending_setup):
                    if exchange is not None and all(
                        exchange is not existing for existing in exchanges
                    ):
                        exchanges.append(exchange)
                for exchange in exchanges:
                    close_cancelled = await self._close_owned_async_client(exchange)
                    cancelled_during_cleanup = cancelled_during_cleanup or close_cancelled
            if self._should_stop() or (
                self.exchange_id == "mexc" and cancelled_during_cleanup
            ):
                break
            if refresh_requested:
                continue
            if budget_stalled:
                await self._interruptible_sleep(1.0)
                continue
            wait = min(backoff * random.uniform(0.75, 1.25), self.reconnect_max_seconds)
            await self._interruptible_sleep(max(1.0, wait))
            backoff = min(backoff * 2.0, self.reconnect_max_seconds)

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run_with_exception_handler())
        except Exception as exc:
            self._log(f"collector stopped: {type(exc).__name__}", "WARN")
        finally:
            # Executor launch acceptance can be uncertain. The exact registry
            # remains authoritative even if executor.shutdown() lost sight of
            # a started worker; never close an owned writer before it drains.
            self._wait_for_persist_work(deadline=None)
            self.close()

    def start(self, shutdown_event: threading.Event | None = None) -> bool:
        if shutdown_event is not None:
            try:
                is_set = getattr(shutdown_event, "is_set", None)
                initially_set = is_set() if callable(is_set) else None
            except Exception:
                return False
            if (
                not callable(is_set)
                or type(initially_set) is not bool
                or initially_set
            ):
                return False
        with self._lifecycle_lock:
            close_lock = getattr(self, "_owned_writer_close_lock", None)
            if close_lock is None:
                close_lock = threading.Lock()
                self._owned_writer_close_lock = close_lock
            with close_lock:
                if (
                    getattr(self, "_owns_writer", False)
                    and getattr(self, "_owned_writer_terminal", False)
                ):
                    return False
                persist_lock, persist_states = self._persist_registry()
                with persist_lock:
                    persist_pending = bool(persist_states)
                state = self._worker_state
                if (
                    persist_pending
                    or (state is not None and not state["done"].is_set())
                ):
                    return self.is_alive
                if self.is_alive:
                    return True
                self._shutdown_event = shutdown_event
                self._stop_event.clear()
                # A replacement thread must prove its own stream freshness.
                # Retaining the previous generation's samples lets the recorder
                # report healthy for one stale window before the new transport
                # has connected.
                with self._health_lock:
                    prior_error_type = self._health_error_type
                    prior_reconnect_attempts = self._health_reconnect_attempts
                self._begin_health_check(
                    error_type=prior_error_type,
                    reconnect_attempts=prior_reconnect_attempts,
                )
                generation = self._run_generation + 1
                state = {
                    "generation": generation,
                    "done": threading.Event(),
                    "thread": None,
                }

                def run_owned() -> None:
                    try:
                        self._thread_main()
                    finally:
                        state["done"].set()

                candidate = threading.Thread(
                    target=run_owned,
                    name=f"L2Shadow-{self.exchange_id}",
                    daemon=True,
                )
                state["thread"] = candidate
                self._worker_state = state
                self._thread = candidate
                self._run_generation = generation
                try:
                    candidate.start()
                except BaseException as exc:
                    if (
                        isinstance(exc, Exception)
                        and thread_definitely_never_started(candidate)
                    ):
                        # A real stdlib thread that never published launch
                        # ownership is safe to retire and retry later.
                        state["done"].set()
                    # Once start() was invoked, launch acceptance is uncertain.
                    # Keep the exact candidate authoritative until its target
                    # sets done; a second capture owner must never be admitted.
                    raise
                return True

    def stop(self, *, timeout: float = 5.0) -> bool:
        if type(timeout) not in (int, float):
            return False
        try:
            timeout = float(timeout)
        except Exception:
            return False
        if not math.isfinite(timeout):
            return False
        timeout = min(max(0.0, timeout), threading.TIMEOUT_MAX)
        deadline = time.monotonic() + timeout
        lock_timeout = min(
            max(0.0, deadline - time.monotonic()),
            threading.TIMEOUT_MAX,
        )
        if not self._lifecycle_lock.acquire(timeout=lock_timeout):
            return False
        try:
            self._stop_event.set()
            state = self._worker_state
            thread = state.get("thread") if state is not None else self._thread
            if thread and thread is not threading.current_thread():
                try:
                    thread.join(max(0.0, deadline - time.monotonic()))
                except Exception:
                    return False
            if thread is threading.current_thread():
                return False
            if state is not None and not state["done"].is_set():
                self._log(
                    "shutdown timeout; daemon thread remains isolated",
                    "WARN",
                )
                return False
            try:
                if thread is not None and thread.is_alive():
                    return False
            except Exception:
                return False
            with self._async_clients_lock:
                if self._async_clients or self._async_setup_candidate is not None:
                    return False
            if not self._wait_for_persist_work(deadline=deadline):
                return False
            return self.close()
        finally:
            self._lifecycle_lock.release()

    def close(self) -> bool:
        if self._owns_writer:
            close_lock = getattr(self, "_owned_writer_close_lock", None)
            if close_lock is None:
                close_lock = threading.Lock()
                self._owned_writer_close_lock = close_lock
            with close_lock:
                if getattr(self, "_owned_writer_closed", False):
                    return True
                self._owned_writer_terminal = True
                try:
                    close = getattr(self.writer, "close", None)
                    if callable(close):
                        result = close()
                        if result is not None and result is not True:
                            return False
                except Exception:
                    return False
                self._owned_writer_closed = True
        return True
