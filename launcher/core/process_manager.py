"""
Subprocess wrapper for the trading bots.

A :class:`BotProcess` owns one ``python -m bots.<name>`` subprocess, forwards
its stdout into a queue (for the activity log), and provides a graceful or
hard ``stop()``.

Notable design points:

* The bot's working directory is **always** the project root, not the location
  of any module file. That way the bot can find its sibling packages
  (``core/``, ``config/``, ``tools/``, ``prompts/``, ``data/``) regardless of
  whether you launch from a Desktop shortcut, a terminal, or via ``python -m``.

* Every managed run owns an atomic PID-/run-ID-bound shutdown control record.
  ``CTRL_BREAK_EVENT`` is only a best-effort close-path wakeup on Windows;
  clean preserve-position shutdowns do not depend on console signals.

* The reader thread writes to a bounded, nonblocking queue. The desktop
  queue prioritizes important messages when it fills up.
"""

from __future__ import annotations

import os
import queue
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from types import MethodType, FunctionType
from collections import OrderedDict
from collections.abc import Mapping
from contextlib import contextmanager

from bot_utils.shutdown_control import (
    CLOSE_POSITIONS,
    PRESERVE_POSITIONS,
    SHUTDOWN_CONTROL_ENV,
    cleanup_shutdown_control,
    prepare_shutdown_control,
    publish_shutdown_request,
)
from bot_utils.runtime_threads import thread_definitely_never_started
from bots._bootstrap import LAUNCHER_SIMULATION_ENV
from launcher.config.settings import (
    PROJECT_ROOT,
    _get_python_exe,
    subprocess_no_window_kwargs,
)
from launcher.core.runtime_status_values import (
    finite_float_or_none,
    nonnegative_int_or_zero,
    positive_int_or_zero,
    strict_bool_or_none,
)
from update_barrier import process_start_guard

_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*m")
_TIMESTAMP_THEN_LEVEL_RE = re.compile(
    r"^\s*\[\d{2}:\d{2}:\d{2}\]\s+"
    r"(?P<level>INFO|OK|WARN|WARNING|ERROR|CRITICAL|FATAL|START|SCAN|WAIT|"
    r"BUY|SELL|WIN|LOSS)\s+",
    re.IGNORECASE,
)
_LEVEL_THEN_TIMESTAMP_RE = re.compile(
    r"^\s*(?P<level>INFO|OK|WARN|WARNING|ERROR|CRITICAL|FATAL|START|SCAN|WAIT|"
    r"BUY|SELL|WIN|LOSS)\s+\[\d{2}:\d{2}:\d{2}\]\s+",
    re.IGNORECASE,
)
_UI_LOG_LINE_MAX_CHARS = 16 * 1024
_UI_LOG_LINE_TRUNCATED = " [launcher line truncated]"
_RUNTIME_SHUTDOWN_STATUS_MAX_AGE_SEC = 180.0
_PROCESS_EXIT_POLL_INTERVAL_SEC = 0.25
_TERMINAL_STATUS_PUBLISH_ATTEMPTS = 3
_TERMINAL_STATUS_RETRY_INTERVAL_SEC = 0.05
_WINDOWS_RUNTIME_PID_WAIT_SEC = 1.0
_POPEN_TYPE = subprocess.Popen


def _windows_venv_images(argv) -> tuple[Path, Path] | None:
    if sys.platform != "win32":
        return None
    redirector = Path(argv[0])
    if (redirector.name.lower() not in {"python.exe", "pythonw.exe"}
            or redirector.parent.name.lower() != "scripts"
            or not (redirector.parent.parent / "pyvenv.cfg").is_file()):
        return None
    base_python = Path(sys._base_executable).with_name(redirector.name)
    if os.path.normcase(os.path.realpath(redirector)) == os.path.normcase(os.path.realpath(base_python)):
        return None
    return redirector, base_python


def _windows_venv_runtime(proc, images, bot_name, run_id, reported_pid=None):
    """Resolve a live interpreter from its owned redirector and inherited run."""
    try:
        import psutil
    except ImportError:
        return None

    from core.process_identity import pid_matches_bot

    try:
        if proc.poll() is not None:
            return None
        redirector, base_python = images
        opener = psutil.Process(proc.pid)
        if not Path(opener.exe()).samefile(redirector):
            return None
        children = opener.children() if reported_pid is None else [psutil.Process(reported_pid)]
        matches = []
        for child in children:
            parent = child.parent()
            if (
                parent == opener
                and Path(child.exe()).samefile(base_python)
                and child.cmdline()[1:] == list(proc.args[1:])
                and pid_matches_bot(child.pid, bot_name)
                and child.environ().get("BOT_RUN_ID") == run_id
                and child.is_running()
            ):
                matches.append(child)
        if len(matches) == 1 and opener.is_running() and proc.poll() is None:
            return matches[0]
    except (OSError, psutil.Error, ValueError):
        pass
    return None


def _retained_windows_runtime_alive(owner, proc, run_id) -> bool:
    if owner is None or owner[0] is not proc or owner[1] != run_id:
        return False
    try:
        return owner[2].is_running()
    except Exception:
        return True


def _bounded_exception_summary(exc: BaseException, limit: int = 240) -> str:
    """Return a one-line, redacted diagnostic for lifecycle failures."""
    kind = type(exc).__name__
    try:
        detail = str(exc).replace("\r", " ").replace("\n", " ")
    except Exception:
        detail = ""
    try:
        from core.logger import redact

        detail = redact(detail)
    except Exception:
        detail = ""
    detail = detail[:max(0, int(limit))].strip()
    return f"{kind}: {detail}" if detail else kind


class _BoundedStdoutLineReader:
    """Read text-pipe lines without ever materializing an unbounded line."""

    def __init__(self, stream, *, max_chars: int = _UI_LOG_LINE_MAX_CHARS):
        self._stream = stream
        self._max_chars = max(1, int(max_chars))
        self._discarding = False

    @staticmethod
    def _has_delimiter(chunk: str) -> bool:
        return chunk.endswith(("\n", "\r"))

    def read(self) -> tuple[str, bool]:
        while True:
            chunk = self._stream.readline(self._max_chars + 1)
            if chunk == "":
                raise StopIteration
            if self._discarding:
                if self._has_delimiter(chunk):
                    self._discarding = False
                continue
            if self._has_delimiter(chunk):
                return chunk, False
            if len(chunk) <= self._max_chars:
                return chunk, False
            self._discarding = True
            return chunk[:self._max_chars], True


def _clean_shutdown_proven(shutdown: object) -> bool:
    if not isinstance(shutdown, Mapping):
        return False
    reasons = shutdown.get("reasons")
    resources = shutdown.get("resources")
    emergency_closed = shutdown.get("emergency_closed") is True
    positions_preserved = shutdown.get("positions_preserved") is True
    return (
        shutdown.get("complete") is True
        and emergency_closed != positions_preserved
        and shutdown.get("emergency_in_progress") is False
        and isinstance(reasons, list)
        and not reasons
        and isinstance(resources, Mapping)
        and bool(resources)
        and resources.get("exchange") is True
        and all(result is True for result in resources.values())
    )


def _launcher_shutdown_payload(shutdown: object) -> tuple[str, dict]:
    if not isinstance(shutdown, Mapping):
        return "degraded", {
            "complete": False,
            "reasons": ["shutdown_evidence_unavailable"],
            "resources": {},
        }
    payload = dict(shutdown)
    if shutdown.get("complete") is False:
        return "degraded", payload
    if _clean_shutdown_proven(shutdown):
        return "stopped", payload

    reported_complete = payload.get("complete")
    raw_reasons = payload.get("reasons")
    reasons = list(raw_reasons) if isinstance(raw_reasons, list) else []
    if "shutdown_evidence_inconsistent" not in reasons:
        reasons.append("shutdown_evidence_inconsistent")
    payload["complete"] = False
    payload["reasons"] = reasons
    if not isinstance(payload.get("resources"), Mapping):
        payload["resources"] = {}
    if reported_complete is not None:
        payload["reported_complete"] = reported_complete
    return "degraded", payload


def _fresh_runtime_status_requires_close_retention(
    runtime_status: object,
    *,
    expected_run_id: str,
    expected_pid: int,
    now_mono: float | None = None,
    now_wall: float | None = None,
) -> bool | None:
    """Return close retention verdict; ``None`` means evidence is untrusted."""
    if not isinstance(runtime_status, Mapping):
        return None
    expected_pid = positive_int_or_zero(expected_pid)
    runtime_run_id = runtime_status.get("run_id")
    if (
        not isinstance(expected_run_id, str)
        or not expected_run_id
        or not expected_pid
        or not isinstance(runtime_run_id, str)
        or runtime_run_id != expected_run_id
        or positive_int_or_zero(runtime_status.get("pid")) != expected_pid
    ):
        return None

    mono = finite_float_or_none(runtime_status.get("monotonic_ts")) or 0.0
    if mono > 0.0:
        current = time.monotonic() if now_mono is None else now_mono
        age = current - mono
    else:
        wall = finite_float_or_none(runtime_status.get("wall_ts"))
        if wall is None or wall <= 0.0:
            wall = finite_float_or_none(runtime_status.get("epoch_ts")) or 0.0
        if wall <= 0.0:
            return None
        current = time.time() if now_wall is None else now_wall
        age = current - wall
    if not -5.0 <= age <= _RUNTIME_SHUTDOWN_STATUS_MAX_AGE_SEC:
        return None

    raw_status = runtime_status.get("status")
    status = raw_status.lower() if isinstance(raw_status, str) else ""
    shutdown = runtime_status.get("shutdown")
    if not isinstance(shutdown, Mapping):
        return None
    raw_position_knowledge = runtime_status.get("open_positions_known")
    if (
        "open_positions_known" in runtime_status
        and not isinstance(raw_position_knowledge, bool)
    ):
        return None
    if raw_position_knowledge is True:
        raw_open_positions = runtime_status.get("open_positions")
        if (
            isinstance(raw_open_positions, bool)
            or not isinstance(raw_open_positions, int)
            or raw_open_positions < 0
        ):
            return None
        if raw_open_positions > 0:
            return True
    # A completed preserve operation does not acknowledge a close request.
    # This matters when a preserve-to-close upgrade has no wait budget left.
    if shutdown.get("positions_preserved") is True:
        return True
    if shutdown.get("complete") is True:
        return (
            False
            if status == "stopped" and _clean_shutdown_proven(shutdown)
            else None
        )
    if status != "degraded":
        return None
    if shutdown.get("complete") is not False:
        return None
    emergency_closed = strict_bool_or_none(shutdown.get("emergency_closed"))
    emergency_in_progress = strict_bool_or_none(
        shutdown.get("emergency_in_progress")
    )
    positions_preserved = strict_bool_or_none(
        shutdown.get("positions_preserved", False)
    )
    if (
        emergency_closed is None
        or emergency_in_progress is None
        or positions_preserved is None
    ):
        return None
    return not emergency_closed or emergency_in_progress or positions_preserved


def _redact_ui_log_line(line: str) -> str:
    """Redact subprocess output before it can enter any launcher UI queue."""
    try:
        from core.logger import redact
        safe = redact(str(line))
        if not isinstance(safe, str):
            raise TypeError("redactor returned non-text")
        if len(safe) > _UI_LOG_LINE_MAX_CHARS:
            safe = (
                safe[:_UI_LOG_LINE_MAX_CHARS - len(_UI_LOG_LINE_TRUNCATED)]
                + _UI_LOG_LINE_TRUNCATED
            )
        return safe
    except Exception:
        # Never expose the original line when the redaction layer is broken.
        return "WARN [launcher] subprocess line suppressed: redaction unavailable"


class RepeatedLogCompactor:
    """Compact only consecutive duplicate UI lines with bounded state.

    Timestamps are ignored for comparison while severity is preserved. Unique lines,
    including unique traceback frames, are never dropped. A periodic summary
    keeps an endlessly repeating condition visible without flooding the UI.
    """

    def __init__(self, *, summary_interval_seconds: float = 30.0) -> None:
        self.summary_interval_seconds = max(
            1.0, float(summary_interval_seconds)
        )
        self._fingerprint: str | None = None
        self._level = "INFO"
        self._repeat_count = 0
        self._last_summary_at = 0.0

    @staticmethod
    def _line_fingerprint(line: str) -> str:
        clean = _ANSI_ESCAPE_RE.sub("", str(line))
        clean = _TIMESTAMP_THEN_LEVEL_RE.sub(r"\g<level> ", clean, count=1)
        clean = _LEVEL_THEN_TIMESTAMP_RE.sub(r"\g<level> ", clean, count=1)
        return clean.strip()

    @staticmethod
    def _summary(count: int) -> str:
        noun = "time" if count == 1 else "times"
        tail = "duplicate condensed" if count == 1 else "duplicates condensed"
        return f"[Log] Previous message repeated {count} {noun}; {tail}."

    @staticmethod
    def _line_level(line: str) -> str:
        clean = _ANSI_ESCAPE_RE.sub("", str(line))
        match = _TIMESTAMP_THEN_LEVEL_RE.match(clean)
        if match is None:
            match = _LEVEL_THEN_TIMESTAMP_RE.match(clean)
        if match is not None:
            return match.group("level").upper()
        if clean.lstrip().startswith(("Traceback", "During handling", "File \"")):
            return "ERROR"
        return "INFO"

    def _summary_line(self) -> str:
        return f"{self._level} {self._summary(self._repeat_count)}"

    def push(self, line: str, *, now: float | None = None) -> tuple[str, ...]:
        current = time.monotonic() if now is None else float(now)
        fingerprint = self._line_fingerprint(line)
        if self._fingerprint is None:
            self._fingerprint = fingerprint
            self._level = self._line_level(line)
            self._last_summary_at = current
            return (line,)
        if fingerprint != self._fingerprint:
            output = []
            if self._repeat_count:
                output.append(self._summary_line())
            output.append(line)
            self._fingerprint = fingerprint
            self._level = self._line_level(line)
            self._repeat_count = 0
            self._last_summary_at = current
            return tuple(output)

        self._repeat_count += 1
        if current - self._last_summary_at >= self.summary_interval_seconds:
            summary = self._summary_line()
            self._repeat_count = 0
            self._last_summary_at = current
            return (summary,)
        return ()

    def flush(self) -> tuple[str, ...]:
        if not self._repeat_count:
            return ()
        summary = self._summary_line()
        self._repeat_count = 0
        return (summary,)


_PRIORITY_LEVEL_RE = re.compile(
    r"^\s*(?:\[\d{2}:\d{2}:\d{2}\]\s+)?"
    r"(?:ERROR|CRITICAL|FATAL|TRACEBACK)\b",
    re.IGNORECASE,
)
_WARN_LEVEL_RE = re.compile(
    r"^\s*(?:\[\d{2}:\d{2}:\d{2}\]\s+)?"
    r"(?:WARN|WARNING|OK|START)\b",
    re.IGNORECASE,
)
_TRADE_LEVEL_RE = re.compile(
    r"^\s*(?:\[\d{2}:\d{2}:\d{2}\]\s+)?"
    r"(?:BUY|SELL|WIN|LOSS)\b",
    re.IGNORECASE,
)


class BoundedLogQueue:
    """Bounded UI queue that protects important lines and reports every drop."""

    def __init__(self, maxsize: int = 5000) -> None:
        self.maxsize = max(1, int(maxsize))
        self._items: OrderedDict[int, tuple[str, int]] = OrderedDict()
        self._priority_items = [OrderedDict() for _level in range(4)]
        self._next_item_id = 0
        self._lock = threading.Lock()
        self._dropped_routine = 0
        self._dropped_important = 0
        self._force_item_before_drop_summary = False

    @staticmethod
    def _priority(line: str) -> int:
        text = _ANSI_ESCAPE_RE.sub("", str(line))
        if (
            _PRIORITY_LEVEL_RE.match(text)
            or text.startswith("  File \"")
            or text.startswith("During handling of the above exception")
            or re.match(r"^[\w.]+(?:Error|Exception|Timeout):", text)
        ):
            return 3
        if _TRADE_LEVEL_RE.match(text):
            return 2
        if _WARN_LEVEL_RE.match(text):
            return 1
        return 0

    def _record_drop(self, priority: int) -> None:
        if priority:
            self._dropped_important += 1
        else:
            self._dropped_routine += 1

    def _append_item(self, item: str, priority: int) -> None:
        self._next_item_id += 1
        item_id = self._next_item_id
        self._items[item_id] = (item, priority)
        self._priority_items[priority][item_id] = None

    def _remove_item(self, item_id: int) -> tuple[str, int]:
        item, priority = self._items.pop(item_id)
        self._priority_items[priority].pop(item_id, None)
        return item, priority

    def put_nowait(self, line: str) -> None:
        item = str(line)
        priority = self._priority(item)
        with self._lock:
            if len(self._items) < self.maxsize:
                self._append_item(item, priority)
                return

            victim = None
            if priority:
                for lower_level in range(priority):
                    candidates = self._priority_items[lower_level]
                    if not candidates:
                        continue
                    victim = next(iter(candidates))
                    break
                if victim is None:
                    # Under sustained warnings/trades/errors, retain current
                    # operational evidence instead of pinning the queue to its
                    # oldest same-priority snapshot.  The explicit drop notice
                    # still records that one important line was displaced.
                    candidates = self._priority_items[priority]
                    if candidates:
                        victim = next(iter(candidates))
            else:
                candidates = self._priority_items[0]
                if candidates:
                    victim = next(iter(candidates))

            if victim is None:
                self._record_drop(priority)
                return
            _dropped_text, dropped_priority = self._remove_item(victim)
            self._record_drop(dropped_priority)
            self._append_item(item, priority)

    def get_nowait(self, *, prefer_error: bool = False) -> str:
        with self._lock:
            has_drops = bool(
                self._dropped_routine or self._dropped_important
            )
            if has_drops and (
                not self._force_item_before_drop_summary or not self._items
            ):
                routine = self._dropped_routine
                important = self._dropped_important
                self._dropped_routine = 0
                self._dropped_important = 0
                # Under sustained producer pressure, force one real queued
                # line after every summary. Otherwise each read can observe a
                # fresh drop and the bounded queue never drains at all.
                self._force_item_before_drop_summary = bool(self._items)
                parts = []
                if routine:
                    parts.append(
                        f"{routine} routine line{'s' if routine != 1 else ''}"
                    )
                if important:
                    parts.append(
                        f"{important} important line{'s' if important != 1 else ''}"
                    )
                return (
                    "WARN [Log] " + " and ".join(parts)
                    + " omitted because the display queue was full."
                )
            if not self._items:
                raise queue.Empty
            self._force_item_before_drop_summary = False
            # One reserved read per display batch keeps failures visible even
            # behind a long routine backlog. Other reads remain chronological.
            important = self._priority_items[3]
            item_id = next(iter(important if prefer_error and important else self._items))
            item, _priority = self._remove_item(item_id)
            return item

    def qsize(self) -> int:
        with self._lock:
            return len(self._items) + int(
                bool(self._dropped_routine or self._dropped_important)
            )

    def empty(self) -> bool:
        return self.qsize() == 0


class BotProcess:
    """One managed bot subprocess.

    Parameters
    ----------
    script :
        Legacy script path (e.g. ``"bots/main_bot_balanced.py"``). Kept for
        diagnostics. Only used as a fallback when ``module`` is empty.
    log_queue :
        Queue that the reader thread pushes stdout lines into.
    supports_graceful :
        If ``True``, both close-position and preserve-position stops use the
        run-bound clean shutdown channel. All current bots support this.
    module :
        Module path for ``python -m`` invocation
        (e.g. ``"bots.main_bot_balanced"``). Preferred over ``script``
        because ``-m`` puts the project root on ``sys.path`` so the bot's
        ``from core.X import `` lines resolve correctly.
    """

    def __init__(self, script: str, log_queue: queue.Queue,
                 supports_graceful: bool = False, module: str = "",
                 bot_name: str = ""):
        self.script = script
        self.module = module
        self.bot_name = bot_name  # e.g. "TREND", "SPOT", "FUTURES"
        self.proc: subprocess.Popen | None = None
        self.log_queue = log_queue
        self.start_config: dict | None = None
        self.run_id: str | None = None
        self._failed_start_owned_proc: subprocess.Popen | None = None
        self._reader_state: dict | None = None
        self._shutdown_control_path: str | None = None
        self._windows_launch = None
        self._windows_runtime_owner = None
        self.supports_graceful = supports_graceful
        self._lifecycle_lock = threading.Lock()
        self._shutdown_request_publish_lock = threading.Lock()
        self._stop_close_operation_active = False
        self._stop_requested_run_id: str | None = None
        self._stop_requested_mode: str | None = None
        self._stop_wait_budget: tuple[object, str, float, float] | None = None
        self._research_serving_run = None
        self._research_stop_deadline = None
        self._runtime_read_subject = None
        self._stopped_terminal = None

    def current_runtime_read_subject(self):
        """One retained FUTREND owner/run selects both logs and a read-only DB."""
        if (type(self) is not BotProcess or not _subject_provider_current()
                or type(self.bot_name) is not str or self.bot_name != 'FUTREND'):
            return False
        # current_running_identity acquires the ordinary lifecycle Lock in the
        # Research path. Never call it while already holding that same Lock.
        previous = (self.proc, self.run_id, self._research_serving_run)
        if previous[1] is not None and type(previous[1]) is not str:
            return False
        identity = _SUBJECT_IDENTITY(self)
        if identity is None or identity is False:
            with self._lifecycle_lock:
                if (self.proc is not previous[0] or self.run_id is not previous[1]
                        or self._research_serving_run is not previous[2]):
                    return False
                self._runtime_read_subject = None
            return identity
        if (type(identity) is not tuple or len(identity) != 2
                or type(identity[0]) is not int or identity[0] <= 0
                or type(identity[1]) is not str or not identity[1]):
            return False
        with self._lifecycle_lock:
            proc, run_id = self.proc, self.run_id
            run = self._research_serving_run
            if proc is None or type(run_id) is not str or run_id != identity[1]:
                return False
            if run is not None:
                from research_serving import _BotRun
                from research_runtime import research_runtime_paths, _resolve_without_reparse
                if type(run) is not _BotRun or run.spawn.proc is not proc or run.run_id != run_id:
                    return False
                runtime = research_runtime_paths(PROJECT_ROOT)
                if runtime is None or type(run.root) is not type(Path()):
                    return False
                root = _resolve_without_reparse(run.root)
                if root.parent != runtime.runtime_root or root.name != 'bot_' + run_id:
                    return False
                log_dir, db_path = str(root / 'logs' / 'FuTrend'), str(root / 'data' / 'trading_bot.db')
            else:
                from launcher.config.settings import BOT_META, DB_PATH
                log_dir, db_path = BOT_META['FUTREND']['log_dir'], DB_PATH
                if type(log_dir) is not str or type(db_path) is not str or not log_dir or not db_path:
                    return False
            current = self._runtime_read_subject
            values = (self, proc, run, identity[0], run_id, log_dir, db_path)
            if type(current) is not _RuntimeReadSubject or not _subject_values_match(current, values):
                current = _RuntimeReadSubject(_READ_SUBJECT_SEAL, values)
                self._runtime_read_subject = current
        if _SUBJECT_IDENTITY(self) != identity:
            with self._lifecycle_lock:
                if self._runtime_read_subject is current:
                    self._runtime_read_subject = None
            return False
        return current

    def runtime_log_dir(self, fallback):
        run = getattr(self, '_research_serving_run', None)
        if run is None:
            return fallback
        if self.bot_name != 'FUTREND':
            raise RuntimeError('Research runtime subject changed')
        return str(run.root / 'logs' / 'FuTrend')

    #  Lifecycle 

    def start(self, current_config_snapshot: dict | None = None) -> None:
        if getattr(self, '_research_serving_run', None) is not None:
            raise RuntimeError("previous Research serving ownership requires cooperative stop")
        with self._lifecycle_lock:
            if self._stop_close_operation_active:
                raise RuntimeError("bot stop/close operation is still in progress")
            if (
                self._stop_requested_run_id
                and self._stop_requested_run_id == self.run_id
            ):
                raise RuntimeError("bot shutdown completion is still pending")
            process_running = self.is_running()
            reader_state = getattr(self, "_reader_state", None)
            if reader_state is not None and not process_running:
                if not reader_state["done"].is_set():
                    raise RuntimeError("bot stdout reader handoff is unresolved")
                # The exact reader is done and its child is proven dead. Retire
                # even a recorded reader failure now; while the child was live
                # the fatal state blocked duplicate starts, and its error was
                # already published by ``reader_target``.
                if self._reader_state is reader_state:
                    self._close_process_stdout(reader_state["proc"])
                    self._reader_state = None
                    reader_state = None
            if process_running:
                if (
                    reader_state is not None
                    and not reader_state["entered"].is_set()
                ):
                    raise RuntimeError("bot stdout reader handoff is unresolved")
                if (
                    reader_state is not None
                    and isinstance(reader_state.get("fatal"), BaseException)
                ):
                    raise RuntimeError("bot stdout reader failed") from (
                        reader_state["fatal"]
                    )
                return

            failed_start_proc = self._failed_start_owned_proc
            if failed_start_proc is not None:
                try:
                    failed_start_exited = failed_start_proc.poll() is not None
                except Exception as exc:
                    raise RuntimeError(
                        "failed-start bot process state cannot be determined"
                    ) from exc
                if not failed_start_exited:
                    raise RuntimeError(
                        "bot process from failed start is still running"
                    )
                self._close_process_stdout(failed_start_proc)
                if self.proc is failed_start_proc:
                    self.proc = None
                self._failed_start_owned_proc = None

            if (
                self._shutdown_control_path
                and not self._cleanup_shutdown_control()
            ):
                raise RuntimeError(
                    "previous shutdown control cleanup is still pending"
                )

            kw: dict = subprocess_no_window_kwargs()
            if sys.platform == "win32":
                flags = kw.get("creationflags", 0) | subprocess.CREATE_NO_WINDOW
                if self.supports_graceful:
                    # Required so CTRL_BREAK_EVENT can be sent later
                    flags |= subprocess.CREATE_NEW_PROCESS_GROUP
                kw["creationflags"] = flags

            env = os.environ.copy()
            env["PYTHONIOENCODING"] = "utf-8"
            env["PYTHONUTF8"] = "1"
            env["PYTHONLEGACYWINDOWSSTDIO"] = "0"
            env.pop(LAUNCHER_SIMULATION_ENV, None)
            # Tag the subprocess so api_budget can record per-bot API calls.
            # Without this, api_rate_global rows would show bot_name='unknown'
            # for any module that reaches api_budget via a non-bot thread
            # (reconcile, monitor running fetch_funding_rate, etc).
            if self.bot_name:
                env["BOT_NAME"] = self.bot_name
                env["OBSIDIAN_LAUNCHER_PRESTART_OK"] = "1"
            self._stop_requested_run_id = None
            self._stop_requested_mode = None
            self._stop_wait_budget = None
            self._windows_launch = None
            self._windows_runtime_owner = None
            self._stopped_terminal = None
            self.run_id = uuid.uuid4().hex
            env["BOT_RUN_ID"] = self.run_id

            # Module-style invocation is preferred (post-migration); fall back
            # to direct script path for ad-hoc test scripts.
            if self.module:
                argv = [_get_python_exe(), "-u", "-m", self.module]
            else:
                argv = [_get_python_exe(), "-u", self.script]

            spawned_proc = None
            try:
                from research_serving import current_binding, spawn_bot
                if current_binding() is not None:
                    with process_start_guard(PROJECT_ROOT):
                        spawned_proc, control_path = spawn_bot(self, current_config_snapshot,
                            env, dict(stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=-1, encoding="utf-8", errors="replace", **kw),
                            _get_python_exe())
                else:
                    if (self.bot_name and isinstance(current_config_snapshot, Mapping)
                            and "SIMULATION" in current_config_snapshot):
                        from bot_utils.sim_flag import _to_bool as parse_runtime_simulation

                        simulation = parse_runtime_simulation(current_config_snapshot["SIMULATION"])
                        if simulation is None:
                            raise ValueError("invalid launcher SIM/LIVE start request")
                        env[LAUNCHER_SIMULATION_ENV] = "1" if simulation else "0"
                    control_path = prepare_shutdown_control(
                        PROJECT_ROOT,
                        self.bot_name or "BOT",
                        self.run_id,
                    )
                    self._shutdown_control_path = control_path
                    env[SHUTDOWN_CONTROL_ENV] = control_path
                    windows_images = _windows_venv_images(argv)
                    with process_start_guard(PROJECT_ROOT):
                        spawned_proc = subprocess.Popen(
                            argv,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            # Python 3.13: bufsize=1 (line-buffered) raises RuntimeWarning
                            # on binary pipes. The bot uses -u (unbuffered stdout) anyway,
                            # so bufsize=-1 (OS default) gives identical behaviour.
                            text=True, bufsize=-1, encoding="utf-8", errors="replace",
                            env=env, cwd=PROJECT_ROOT, **kw
                        )
                        # Publish ownership before the guard's exit boundary. Its
                        # __exit__ may fail after Popen already created the child.
                        self.proc = spawned_proc
                        if windows_images is not None and isinstance(spawned_proc, _POPEN_TYPE):
                            self._windows_launch = (spawned_proc, windows_images)
                        self.start_config = current_config_snapshot
            except BaseException as primary_error:
                self._settle_failed_start(
                    spawned_proc,
                    current_config_snapshot,
                    primary_error,
                )
                raise
            reader_run_id = self.run_id
            reader_research_run = getattr(self, "_research_serving_run", None)
            reader_options = {} if reader_research_run is None else {"research_run": reader_research_run}
            reader_state = {
                "proc": spawned_proc,
                "run_id": reader_run_id,
                "thread": None,
                "entered": threading.Event(),
                "done": threading.Event(),
                "fatal": None,
            }

            def reader_target() -> None:
                reader_state["entered"].set()
                try:
                    self._reader(
                        spawned_proc,
                        reader_run_id,
                        control_path,
                        True,
                        **reader_options,
                    )
                except BaseException as exc:
                    reader_state["fatal"] = exc
                    try:
                        self._enqueue_log_line(
                            "ERROR [launcher] "
                            f"{self.bot_name or 'bot'} stdout reader failed "
                            f"({type(exc).__name__})",
                            expected_run_id=reader_run_id,
                        )
                    except BaseException:
                        pass
                finally:
                    reader_state["done"].set()
                    with self._lifecycle_lock:
                        if (
                            self._reader_state is reader_state
                            and reader_research_run is None
                            and reader_state["fatal"] is None
                        ):
                            self._reader_state = None

            try:
                reader_thread = threading.Thread(
                    target=reader_target,
                    daemon=True,
                )
            except BaseException as primary_error:
                self._settle_failed_start(
                    spawned_proc,
                    current_config_snapshot,
                    primary_error,
                )
                raise
            reader_state["thread"] = reader_thread
            self._reader_state = reader_state

        try:
            reader_thread.start()
        except BaseException as primary_error:
            safe_prelaunch = False
            if (
                isinstance(primary_error, Exception)
                and thread_definitely_never_started(reader_thread)
            ):
                with self._lifecycle_lock:
                    safe_prelaunch = self._reader_state is reader_state
                    if safe_prelaunch:
                        reader_state["done"].set()
                        self._reader_state = None
                        self._settle_failed_start(
                            spawned_proc,
                            current_config_snapshot,
                            primary_error,
                        )
            if safe_prelaunch:
                raise
            if (
                isinstance(primary_error, Exception)
                and reader_state["entered"].is_set()
                and not reader_state["done"].is_set()
                and reader_state["fatal"] is None
            ):
                # The exact reader generation demonstrably owns stdout.  A
                # post-launch error must not turn a valid bot start into an
                # active child rollback.
                return
            raise

    # Graceful-close budget breakdown (must exceed bot.SHUTDOWN_DEADLINE_SEC):
    #  45s  bot's emergency-close deadline (closing positions)
    #  15s  bot's thread-join cleanup (monitor/scan/reconcile)
    #  ~5s  safety margin for Python interpreter shutdown
    # Total budget: 75s.
    _GRACEFUL_TIMEOUT_SEC: float = 75.0
    _FORCE_KILL_TIMEOUT_SEC: float = 5.0

    @staticmethod
    def _close_process_stdout(proc: subprocess.Popen) -> None:
        stdout = getattr(proc, "stdout", None)
        if stdout is None or getattr(stdout, "closed", False):
            return
        try:
            stdout.close()
        except Exception:
            pass

    @contextmanager
    def exclusive_stop_operation(self):
        """Block concurrent restart until launcher cleanup/fallback is done."""
        with self._lifecycle_lock:
            if self._stop_close_operation_active:
                raise RuntimeError("bot stop/close operation is already in progress")
            self._stop_close_operation_active = True
        try:
            yield
        finally:
            with self._lifecycle_lock:
                self._stop_close_operation_active = False

    def _rollback_failed_start(self, proc: subprocess.Popen) -> bool:
        """Return True only after a failed-start child is proven reaped."""
        reaped = False
        try:
            proc.terminate()
            proc.wait(timeout=5)
            reaped = True
        except Exception:
            try:
                proc.kill()
                proc.wait(timeout=self._FORCE_KILL_TIMEOUT_SEC)
                reaped = True
            except Exception:
                try:
                    reaped = proc.poll() is not None
                except Exception:
                    reaped = False
        if reaped:
            self._close_process_stdout(proc)
        return reaped

    @staticmethod
    def _note_start_cleanup_failure(
        primary_error: BaseException,
        context: str,
        cleanup_error: BaseException,
    ) -> None:
        try:
            primary_error.add_note(
                f"bot start {context} failed: {type(cleanup_error).__name__}"
            )
        except BaseException:
            pass

    def _settle_failed_start(
        self,
        proc: subprocess.Popen | None,
        current_config_snapshot: dict | None,
        primary_error: BaseException,
    ) -> None:
        """Reap or retain exact ownership without masking a start failure."""
        rollback_complete = proc is None
        if getattr(self, '_research_serving_run', None) is not None:
            run = self._research_serving_run
            if not run.spawn.release_attempted:
                try:
                    if run.spawn.abort_unreleased():
                        self._research_serving_run = None
                        self.proc = None
                        self.run_id = None
                        return
                except BaseException as cleanup_error:
                    self._note_start_cleanup_failure(primary_error, 'unreleased Research child', cleanup_error)
            else:
                try:
                    run.spawn.cancel()
                except BaseException as cleanup_error:
                    self._note_start_cleanup_failure(primary_error, 'Research control EOF', cleanup_error)
            self._failed_start_owned_proc = run.spawn.proc
            return
        if proc is not None:
            try:
                rollback_complete = self._rollback_failed_start(proc)
            except BaseException as cleanup_error:
                rollback_complete = False
                self._note_start_cleanup_failure(
                    primary_error,
                    "child rollback",
                    cleanup_error,
                )
            if not rollback_complete:
                self.proc = proc
                self.start_config = current_config_snapshot
                self._failed_start_owned_proc = proc
                return
            if self.proc is proc:
                self.proc = None
            if self._failed_start_owned_proc is proc:
                self._failed_start_owned_proc = None

        self.run_id = None
        try:
            self._cleanup_shutdown_control()
        except BaseException as cleanup_error:
            self._note_start_cleanup_failure(
                primary_error,
                "shutdown-control cleanup",
                cleanup_error,
            )

    def _cleanup_shutdown_control(self, expected_path: str | None = None) -> bool:
        current_path = getattr(self, "_shutdown_control_path", None)
        path = expected_path or current_path
        if not path:
            return True
        try:
            run = getattr(self, '_research_serving_run', None)
            root = run.root if run is not None and run.control_path == path else PROJECT_ROOT
            cleanup_shutdown_control(path, project_root=root)
        except Exception as exc:
            stderr = sys.stderr
            if stderr is not None:
                try:
                    stderr.write(
                        "[BotProcess] shutdown control cleanup failed: "
                        f"{_bounded_exception_summary(exc)}\n"
                    )
                except Exception:
                    pass
            return False
        if getattr(self, "_shutdown_control_path", None) == path:
            self._shutdown_control_path = None
        return True

    def _windows_launch_images(self, proc):
        launch = self._windows_launch
        return launch[1] if launch is not None and launch[0] is proc else None

    def _windows_runtime_unsettled(self, proc, run_id) -> bool:
        if self._windows_launch_images(proc) is None:
            return False
        owner = self._windows_runtime_owner
        return (owner is None or owner[0] is not proc or owner[1] != run_id
                or _retained_windows_runtime_alive(owner, proc, run_id))

    def _bind_windows_runtime_locked(self, proc, run_id, images, reported_pid=None) -> int | None:
        runtime = _windows_venv_runtime(proc, images, self.bot_name, run_id, reported_pid)
        if runtime is None:
            return None
        previous = self._windows_runtime_owner
        if previous is not None and previous != (proc, run_id, runtime):
            return None
        self._windows_runtime_owner = (proc, run_id, runtime)
        return runtime.pid

    def owns_windows_runtime(self, proc, run_id: str, pid: int) -> bool:
        with self._lifecycle_lock:
            if self.proc is not proc or self.run_id != run_id:
                return False
            images = self._windows_launch_images(proc)
            return images is not None and self._bind_windows_runtime_locked(
                proc, run_id, images, pid,
            ) == pid

    def stopped_runtime_pid(self, opener_pid: int, run_id: str) -> int:
        """Translate a verified opener exit to the terminal runtime identity."""
        with self._lifecycle_lock:
            owner = self._windows_runtime_owner
            if owner is None or owner[0].pid != opener_pid or owner[1] != run_id:
                launch = self._windows_launch
                if self.run_id == run_id and launch is not None and launch[0].pid == opener_pid:
                    raise RuntimeError("Windows runtime exit could not be verified")
                return opener_pid
            if owner[0].poll() is None or _retained_windows_runtime_alive(owner, owner[0], run_id):
                raise RuntimeError("Windows runtime exit could not be verified")
            return owner[2].pid

    def _request_shutdown_control(
        self,
        proc: subprocess.Popen,
        run_id: str,
        mode: str,
    ) -> bool:
        # Keep request publication linear per manager. A delayed preserve
        # publisher must never overwrite a concurrently upgraded close request.
        with self._shutdown_request_publish_lock:
            deadline = time.monotonic() + _WINDOWS_RUNTIME_PID_WAIT_SEC
            while True:
                with self._lifecycle_lock:
                    if (
                        self.proc is not proc
                        or self.run_id != run_id
                        or self._stop_requested_run_id != run_id
                    ):
                        return False
                    requested_mode = self._stop_requested_mode
                    if requested_mode not in {CLOSE_POSITIONS, PRESERVE_POSITIONS}:
                        return False
                    publish_mode = (
                        CLOSE_POSITIONS if CLOSE_POSITIONS in (mode, requested_mode)
                        else PRESERVE_POSITIONS
                    )
                    path = self._shutdown_control_path
                    scoped_run = getattr(self, "_stop_close_scope", None)
                    close_scope = (scoped_run[1] if scoped_run is not None
                                   and scoped_run[0] == run_id and publish_mode == CLOSE_POSITIONS
                                   else None)
                    if not path:
                        return False
                    publish_root, publish_pid = PROJECT_ROOT, int(proc.pid)
                    research = getattr(self, '_research_serving_run', None)
                    if research is not None:
                        if (research.spawn.proc is not proc or research.run_id != run_id
                                or not research.spawn.peer_current(research.runtime_pid)):
                            return False
                        publish_root, publish_pid = research.root, research.runtime_pid
                    else:
                        images = self._windows_launch_images(proc)
                        if images is not None:
                            publish_pid = self._bind_windows_runtime_locked(proc, run_id, images)
                    if publish_pid is not None:
                        break
                    budget = self._stop_wait_budget
                    if budget is not None and budget[0] is proc and budget[1] == run_id:
                        deadline = min(deadline, budget[3])
                remaining = deadline - time.monotonic()
                if remaining <= 0 or proc.poll() is not None:
                    return False
                time.sleep(min(0.05, remaining))
            publish_shutdown_request(
                path,
                run_id=run_id,
                pid=publish_pid,
                mode=publish_mode,
                project_root=publish_root,
                **({"close_scope": close_scope} if close_scope is not None else {}),
            )
        return True

    def preserve_terminal_marker_confirmed(self, stopped_identity, *, retry=False) -> bool | None:
        """Check the stopped run's marker, retrying only a retained prior stop."""
        from core.runtime_status import read_runtime_status
        from launcher.config.settings import BOT_META

        with self._lifecycle_lock:
            stopped = self._stopped_terminal
            if stopped is None:
                return None
            pid, run_id, opener_pid, returncode = stopped
            if self.proc is not None or self.run_id != run_id:
                return False
            if stopped_identity is not None and stopped_identity != (pid, run_id):
                return False
        if retry:
            self._mark_runtime_stopped(returncode, expected_pid=opener_pid, expected_run_id=run_id,
                                       retained_stop=stopped)
        with self._lifecycle_lock:
            if self._stopped_terminal != stopped or self.proc is not None or self.run_id != run_id:
                return False
            log_dir = BOT_META.get(self.bot_name, {}).get("log_dir")
            try:
                last = read_runtime_status(log_dir) if log_dir else {}
            except Exception:
                return False
            return (
                last.get("launcher_terminal_marker") is True
                and last.get("bot") == self.bot_name
                and last.get("run_id") == run_id
                and type(last.get("pid")) is int and last["pid"] == pid
                and last.get("status") in {"stopped", "degraded"}
                and type(last.get("returncode")) is int and last["returncode"] == returncode
            )

    def _mark_runtime_stopped(self, returncode=None, *,
                              expected_run_id: str | None = None,
                              expected_pid: int | None = None,
                              stopped_by: str = "launcher", retained_stop=None) -> None:
        if not self.bot_name:
            return
        try:
            from core.runtime_status import read_runtime_status, write_runtime_status
            from launcher.config.settings import BOT_META
            with self._lifecycle_lock:
                if retained_stop is not None and (self._stopped_terminal != retained_stop
                        or self.proc is not None or self.run_id != retained_stop[1]):
                    return
                expected_run_id = expected_run_id or ""
                expected_pid = positive_int_or_zero(expected_pid)
                opener_pid = expected_pid
                current_run_id = str(self.run_id or "")
                current_pid = positive_int_or_zero(
                    getattr(self.proc, "pid", 0)
                )
                research = getattr(self, '_research_serving_run', None)
                if (research is not None and research.spawn.proc is self.proc
                        and research.run_id == current_run_id):
                    # Original stdout reader supplies its Popen PID. Join that
                    # opener to the already bound private runtime peer; do not
                    # rewrite Popen.pid or compare runtime status to a redirector.
                    if expected_pid == current_pid:
                        expected_pid = research.runtime_pid or current_pid
                    current_pid = research.runtime_pid or current_pid
                if (
                    expected_run_id
                    and current_run_id
                    and current_run_id != expected_run_id
                ):
                    return
                if expected_pid and current_pid and current_pid != expected_pid:
                    return
                owner = self._windows_runtime_owner
                if (research is None and owner is not None
                        and owner[0].pid == expected_pid and owner[1] == expected_run_id):
                    if (owner[0].poll() is None
                            or _retained_windows_runtime_alive(owner, owner[0], expected_run_id)):
                        return
                    expected_pid = owner[2].pid
                if retained_stop is not None and expected_pid != retained_stop[0]:
                    return

                if (research is None and self.proc is None and expected_run_id
                        and expected_run_id == current_run_id and expected_pid and opener_pid
                        and type(returncode) is int):
                    self._stopped_terminal = (expected_pid, expected_run_id, opener_pid, returncode)

                meta = BOT_META.get(self.bot_name, {})
                log_dir = self.runtime_log_dir(meta.get("log_dir"))
                if not log_dir:
                    return
                last = read_runtime_status(log_dir)
                raw_last_run_id = last.get("run_id")
                last_run_id = (
                    raw_last_run_id if isinstance(raw_last_run_id, str) else ""
                )
                last_pid = positive_int_or_zero(last.get("pid"))
                if (
                    expected_run_id
                    and last_run_id
                    and last_run_id != expected_run_id
                ):
                    return
                if expected_pid and last_pid and last_pid != expected_pid:
                    return
                if (
                    (expected_run_id and not last_run_id)
                    or (expected_pid and not last_pid)
                ):
                    # An absent or malformed identity cannot bind any payload
                    # fields to the process being marked. Still publish a
                    # terminal marker, but rebuild it from unknown evidence.
                    last = {}
                    last_run_id = ""
                    last_pid = 0
                last_simulation = strict_bool_or_none(last.get("simulation"))
                start_config = (
                    self.start_config
                    if isinstance(self.start_config, Mapping)
                    else {}
                )
                start_simulation = strict_bool_or_none(
                    start_config.get("SIMULATION")
                )
                raw_open_positions = last.get("open_positions")
                open_positions = nonnegative_int_or_zero(raw_open_positions)
                raw_last_status = last.get("status")
                last_status = (
                    raw_last_status.lower()
                    if isinstance(raw_last_status, str)
                    else ""
                )
                last_shutdown = last.get("shutdown")
                last_returncode = last.get("returncode")
                last_threads = last.get("threads")
                terminal_shutdown_valid = (
                    last_status == "degraded"
                    and isinstance(last_shutdown, Mapping)
                    and last_shutdown.get("complete") is False
                ) or (
                    last_status == "stopped"
                    and _clean_shutdown_proven(last_shutdown)
                )
                raw_position_knowledge = last.get("open_positions_known")
                open_positions_known = (
                    not isinstance(raw_open_positions, bool)
                    and isinstance(raw_open_positions, int)
                    and raw_open_positions >= 0
                    and (
                        "open_positions_known" not in last
                        or raw_position_knowledge is True
                    )
                )
                if (
                    expected_run_id
                    and expected_pid
                    and last_run_id == expected_run_id
                    and last_pid == expected_pid
                    and last.get("launcher_terminal_marker") is True
                    and last_simulation is not None
                    and terminal_shutdown_valid
                    and str(last.get("stopped_by") or "")
                    in {"launcher", "process_exit"}
                    and isinstance(last_returncode, int)
                    and not isinstance(last_returncode, bool)
                    and isinstance(returncode, int)
                    and not isinstance(returncode, bool)
                    and last_returncode == returncode
                    and last_threads
                    == {"monitor": False, "scan": False, "reconcile": False}
                ):
                    return

                status, shutdown = _launcher_shutdown_payload(
                    last.get("shutdown")
                )
                extra = {
                    "open_positions": open_positions,
                    "open_positions_known": open_positions_known,
                    "launcher_terminal_marker": True,
                    "previous_status": str(last.get("status") or ""),
                    "stopped_by": (
                        stopped_by
                        if stopped_by in {"launcher", "process_exit"}
                        else "launcher"
                    ),
                    "returncode": returncode,
                    "shutdown": shutdown,
                }
                attempts = max(1, int(_TERMINAL_STATUS_PUBLISH_ATTEMPTS))
                published = False
                for attempt in range(attempts):
                    write_result = write_runtime_status(
                        log_dir,
                        self.bot_name,
                        status,
                        (
                            last_simulation
                            if last_simulation is not None
                            else start_simulation
                            if start_simulation is not None
                            else True
                        ),
                        threads={
                            "monitor": False,
                            "scan": False,
                            "reconcile": False,
                        },
                        process_pid=expected_pid or last_pid or 0,
                        process_run_id=expected_run_id or last_run_id,
                        extra=extra,
                    )
                    if write_result is True:
                        published = True
                        break
                    if attempt + 1 < attempts:
                        time.sleep(
                            max(
                                0.0,
                                float(_TERMINAL_STATUS_RETRY_INTERVAL_SEC),
                            )
                        )
                if not published:
                    raise RuntimeError(
                        "runtime status writer reported publish failure"
                    )
        except Exception as e:
            stderr = sys.stderr
            if stderr is not None:
                try:
                    stderr.write(
                        "[BotProcess] runtime stopped marker failed: "
                        f"{_bounded_exception_summary(e)}\n"
                    )
                except Exception:
                    pass

    def _clear_stop_wait_budget(self, proc, run_id: str) -> None:
        """Clear only this departed process's budget, under the lifecycle lock."""
        budget = getattr(self, "_stop_wait_budget", None)
        if budget is not None and budget[0] is proc and budget[1] == run_id:
            self._stop_wait_budget = None

    def stop(self, graceful_close: bool = False, *, close_scope=None) -> int | None:
        """Stop the bot subprocess.

        ``graceful_close``
            If ``True``, request a clean shutdown which closes positions. If
            ``False``, request a clean shutdown which preserves positions.
            Unmanaged legacy children retain the hard-stop fallback.

        The first stop attempt fixes a 75s deadline for this process/run;
        retries and preserve-to-close upgrades reuse its remaining time.
        Retention can keep the process alive after that deadline. Escalation is
        withheld while a fresh PID-/run-ID-bound status proves that the
        position action remains incomplete. ``self.proc`` is cleared the
        moment the OS-level process exits  before the teardown finishes  so
        the launcher's
        ``is_running()`` poll sees the death immediately.
        """
        if close_scope is not None and not graceful_close:
            raise ValueError("a scoped stop requires a close request")
        if getattr(self, '_research_serving_run', None) is not None:
            if close_scope is not None:
                raise RuntimeError("research stop does not support launcher close scopes")
            from research_serving import stop_bot
            return stop_bot(self, graceful_close)
        # Snapshot proc under the lock, then release the lock for the
        # long blocking wait. Holding the lifecycle_lock for 75s would
        # block ``is_running()`` if it ever needed the same lock  and
        # also block any concurrent start() call from happening once
        # the process is genuinely dead.
        control_mode = CLOSE_POSITIONS if graceful_close else PRESERVE_POSITIONS
        already_exited: tuple[int | None, str, int, str | None] | None = None
        previous_stop_mode = None
        with self._lifecycle_lock:
            if self.proc is None:
                return None
            returncode_to_mark = self.proc.poll()
            if returncode_to_mark is not None:
                proc_to_mark = self.proc
                run_id_to_mark = self.run_id or ""
                if self._windows_runtime_unsettled(proc_to_mark, run_id_to_mark):
                    raise RuntimeError("Windows runtime exit could not be verified")
                pid_to_mark = proc_to_mark.pid
                self.proc = None
                self._clear_stop_wait_budget(proc_to_mark, run_id_to_mark)
                close_failed_start_stdout = (
                    self._failed_start_owned_proc is proc_to_mark
                )
                if close_failed_start_stdout:
                    self._failed_start_owned_proc = None
                if self._stop_requested_run_id == run_id_to_mark:
                    self._stop_requested_run_id = None
                    self._stop_requested_mode = None
                already_exited = (
                    returncode_to_mark,
                    run_id_to_mark,
                    pid_to_mark,
                    getattr(self, "_shutdown_control_path", None),
                )
            else:
                proc_to_stop = self.proc
                run_id_to_stop = self.run_id or ""
                pid_to_stop = proc_to_stop.pid
                redirected_runtime = self.supports_graceful and self._windows_launch_images(proc_to_stop) is not None
                control_path_to_stop = getattr(
                    self, "_shutdown_control_path", None
                )
                if self._stop_requested_run_id == run_id_to_stop:
                    previous_stop_mode = self._stop_requested_mode
                if (
                    self._stop_requested_run_id == run_id_to_stop
                    and self._stop_requested_mode == CLOSE_POSITIONS
                    and control_mode != CLOSE_POSITIONS
                ):
                    raise RuntimeError(
                        "close-position shutdown is already pending; "
                        "preserve-position stop rejected"
                    )
                budget = getattr(self, "_stop_wait_budget", None)
                if (budget is None or budget[0] is not proc_to_stop or budget[1] != run_id_to_stop
                        or close_scope is not None and time.monotonic() >= budget[3]):
                    started = time.monotonic()
                    budget = (proc_to_stop, run_id_to_stop, started,
                              started + self._GRACEFUL_TIMEOUT_SEC)
                    self._stop_wait_budget = budget
                stop_deadline = budget[3]
                self._stop_requested_run_id = run_id_to_stop
                self._stop_requested_mode = control_mode
                if close_scope is not None:
                    self._stop_close_scope = (run_id_to_stop, close_scope)
                scoped_run = getattr(self, "_stop_close_scope", None)
                scoped_stop = scoped_run is not None and scoped_run[0] == run_id_to_stop
        if already_exited is not None:
            (
                returncode_to_mark,
                run_id_to_mark,
                pid_to_mark,
                control_path_to_mark,
            ) = already_exited
            if close_failed_start_stdout:
                self._close_process_stdout(proc_to_mark)
            self._cleanup_shutdown_control(control_path_to_mark)
            self._mark_runtime_stopped(
                returncode_to_mark,
                expected_run_id=run_id_to_mark,
                expected_pid=pid_to_mark,
            )
            return pid_to_mark

        # Publish the authoritative run-bound request before attempting the
        # optional console signal. Hidden Windows children can acknowledge
        # CTRL_BREAK without ever receiving it; the control record is the
        # reliable path and is consumed by the bot's main thread.
        control_ok = False
        if self.supports_graceful:
            try:
                control_ok = self._request_shutdown_control(
                    proc_to_stop,
                    run_id_to_stop,
                    control_mode,
                )
            except Exception as exc:
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            "[BotProcess] shutdown control request failed: "
                            f"{_bounded_exception_summary(exc)}\n"
                        )
                    except Exception:
                        pass

        redirector_exited = redirected_runtime and proc_to_stop.poll() is not None
        if scoped_stop and not control_ok and not redirector_exited:
            raise RuntimeError("scoped shutdown control unavailable; bot process left running")
        if redirected_runtime and not control_ok and not redirector_exited:
            if not graceful_close:
                with self._lifecycle_lock:
                    if (self._stop_requested_run_id == run_id_to_stop
                            and self._stop_requested_mode == PRESERVE_POSITIONS):
                        self._stop_requested_run_id = None
                        self._stop_requested_mode = None
            raise RuntimeError("shutdown control unavailable for Windows interpreter; bot process left running")

        # Send the signal OUTSIDE the lock only as a fallback when publishing
        # the authoritative run-bound request failed. Hidden ``pythonw``
        # children commonly have no usable Windows console handle; attempting
        # CTRL_BREAK after a successful control publication only creates a
        # misleading WinError 6 while adding no shutdown guarantee.
        signal_ok = control_ok or redirector_exited
        if (
            graceful_close
            and not scoped_stop
            and not redirector_exited
            and self.supports_graceful
            and (
                not control_ok
                or previous_stop_mode == PRESERVE_POSITIONS
            )
        ):
            try:
                if sys.platform == "win32":
                    # CTRL_BREAK_EVENT works only with CREATE_NEW_PROCESS_GROUP.
                    # Best-effort wakeup only. The run-bound control request
                    # remains authoritative if the console handle is invalid
                    # or Windows reports success without delivering the event.
                    proc_to_stop.send_signal(signal.CTRL_BREAK_EVENT)
                    signal_ok = True
                else:
                    proc_to_stop.send_signal(signal.SIGTERM)
                    signal_ok = True
            except Exception as e:
                stdout = sys.stdout
                if stdout is not None:
                    try:
                        stdout.write(
                            "[BotProcess] graceful signal unavailable: "
                            f"{_bounded_exception_summary(e)} "
                            + (
                                "- shutdown control remains active\n"
                                if control_ok
                                else "- using terminate()\n"
                            )
                        )
                    except Exception:
                        pass

        if not graceful_close and self.supports_graceful and not signal_ok:
            with self._lifecycle_lock:
                if self._stop_requested_run_id == run_id_to_stop:
                    self._stop_requested_run_id = None
                    self._stop_requested_mode = None
            raise RuntimeError(
                "preserve-position shutdown control unavailable; "
                "bot process left running"
            )

        if signal_ok:
            # Signal sent  give the bot time to clean up gracefully.
            try:
                remaining = max(0.0, stop_deadline - time.monotonic())
                proc_to_stop.wait(timeout=remaining)
            except Exception as exc:
                if not graceful_close and control_ok:
                    raise RuntimeError(
                        "preserve-position shutdown did not finish; "
                        "bot process left running"
                    ) from exc
                if (scoped_stop or redirected_runtime) and proc_to_stop.poll() is None:
                    raise RuntimeError(
                        "close-position shutdown remains incomplete; bot process left running"
                    ) from exc
                retention_decision: bool | None = False
                if graceful_close and self.bot_name:
                    retention_decision = None
                    try:
                        from core.runtime_status import read_runtime_status
                        from launcher.config.settings import BOT_META

                        log_dir = BOT_META.get(self.bot_name, {}).get("log_dir")
                        if log_dir:
                            retention_decision = (
                                _fresh_runtime_status_requires_close_retention(
                                    read_runtime_status(log_dir),
                                    expected_run_id=run_id_to_stop,
                                    expected_pid=pid_to_stop,
                                )
                            )
                    except Exception:
                        retention_decision = None
                if retention_decision is not False and proc_to_stop.poll() is None:
                    raise RuntimeError(
                        "close-position shutdown remains incomplete; "
                        "bot process left running"
                    ) from exc
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            f"[BotProcess] graceful close did not finish after "
                            f"{self._GRACEFUL_TIMEOUT_SEC}s "
                            f"({_bounded_exception_summary(exc)})  force kill\n"
                        )
                    except Exception:
                        pass
        else:
            # Signal failed or not requested  hard terminate immediately.
            terminate_sent = False
            try:
                proc_to_stop.terminate()
                terminate_sent = True
            except Exception as exc:
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            "[BotProcess] terminate failed "
                            f"({_bounded_exception_summary(exc)})  force kill\n"
                        )
                    except Exception:
                        pass
            if terminate_sent and proc_to_stop.poll() is None:
                try:
                    proc_to_stop.wait(timeout=5)
                except Exception:
                    pass

        if proc_to_stop.poll() is None:
            try:
                proc_to_stop.kill()
            except Exception as exc:
                stderr = sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            "[BotProcess] force kill failed: "
                            f"{_bounded_exception_summary(exc)}\n"
                        )
                    except Exception:
                        pass
            try:
                proc_to_stop.wait(timeout=self._FORCE_KILL_TIMEOUT_SEC)
            except Exception:
                pass

        #  Mark dead under the lock 
        if proc_to_stop.poll() is None:
            raise RuntimeError(
                f"bot process {pid_to_stop} is still running after stop escalation"
            )
        with self._lifecycle_lock:
            # Only clear if we're still pointing at the proc we just stopped
            #  a concurrent start() shouldn't be clobbered.
            if self.proc is proc_to_stop:
                if self._windows_runtime_unsettled(proc_to_stop, run_id_to_stop):
                    raise RuntimeError("Windows runtime exit could not be verified")
                self.proc = None
            self._clear_stop_wait_budget(proc_to_stop, run_id_to_stop)
            if self._stop_requested_run_id == run_id_to_stop:
                self._stop_requested_run_id = None
                self._stop_requested_mode = None
            close_failed_start_stdout = (
                self._failed_start_owned_proc is proc_to_stop
            )
            if close_failed_start_stdout:
                self._failed_start_owned_proc = None
        if close_failed_start_stdout:
            self._close_process_stdout(proc_to_stop)
        self._cleanup_shutdown_control(control_path_to_stop)
        self._mark_runtime_stopped(
            proc_to_stop.poll(),
            expected_run_id=run_id_to_stop,
            expected_pid=pid_to_stop,
        )
        return pid_to_stop

    def current_running_identity(self) -> tuple[int, str] | bool | None:
        """Return child identity, None if absent, or False if it cannot be proved."""
        if getattr(self, '_research_serving_run', None) is not None:
            from research_serving import bound_bot_identity
            return bound_bot_identity(self)
        proc = self.proc
        run_id = self.run_id
        if proc is None:
            return None
        if not isinstance(run_id, str) or not run_id or run_id != run_id.strip():
            return False
        try:
            pid = proc.pid
            if type(pid) is not int or pid <= 0:
                return False
            exit_code = proc.poll()
        except Exception:
            return False
        if self.proc is not proc or self.run_id != run_id:
            return False
        launch = self._windows_launch
        if self.bot_name == "FUTREND" and launch is not None and launch[0] is proc:
            # Finance reads use the interpreter incarnation already bound by
            # lifecycle verification. This poll must never select a new peer.
            owner = self._windows_runtime_owner
            if owner is None or owner[0] is not proc or owner[1] != run_id:
                return False
            try:
                runtime_pid = owner[2].pid
                runtime_alive = owner[2].is_running()
                redirector_alive = proc.poll() is None
            except Exception:
                return False
            if (self.proc is not proc or self.run_id != run_id or self._windows_launch is not launch
                    or self._windows_runtime_owner is not owner):
                return False
            if not redirector_alive and runtime_alive is False:
                return None
            if not redirector_alive or runtime_alive is not True or type(runtime_pid) is not int or runtime_pid <= 0:
                return False
            return runtime_pid, run_id
        if exit_code is not None:
            return None
        return pid, run_id

    def is_running(self) -> bool:
        if getattr(self, '_research_serving_run', None) is not None:
            return True  # Ownership is live until cooperative stop confirms tree/reader closure.
        # Lock-free read by design  Python's GIL makes the attribute load
        # atomic, and Popen.poll() is documented as thread-safe. This lets
        # the launcher's polling loop check status while a slow stop() is
        # still mid-wait, without deadlocking against the lifecycle lock.
        proc = self.proc
        if proc is None:
            return False
        try:
            return proc.poll() is None or self._windows_runtime_unsettled(proc, self.run_id)
        except Exception:
            # An invalid/transient Windows process handle is an unknown
            # lifecycle state, never proof of exit. Keep the bot owned and
            # block duplicate start/stop decisions until a later probe can
            # determine the real state.
            return True

    def close_shutdown_pending(self) -> bool:
        """Return whether the current run owns an unresolved close request."""
        with self._lifecycle_lock:
            return bool(
                self.run_id
                and self._stop_requested_run_id == self.run_id
                and self._stop_requested_mode == CLOSE_POSITIONS
            )

    def idle_for_launcher_close(self) -> bool:
        """Prove this controller owns no process or pending terminal cleanup."""
        if not self._lifecycle_lock.acquire(blocking=False):
            return False
        try:
            reader = self._reader_state
            return (
                self.proc is None
                and self._failed_start_owned_proc is None
                and self._research_serving_run is None
                and self._shutdown_control_path is None
                and self._stop_requested_run_id is None
                and not self._stop_close_operation_active
                and (reader is None or reader["done"].is_set())
            )
        finally:
            self._lifecycle_lock.release()

    #  Stdout reader 

    def _enqueue_log_line(
        self,
        line: str,
        *,
        expected_run_id: str | None = None,
    ) -> None:
        """Queue one line without ever blocking the bot process."""
        self._enqueue_redacted_log_line(
            _redact_ui_log_line(line),
            expected_run_id=expected_run_id,
        )

    def _enqueue_redacted_log_line(
        self,
        line: str,
        *,
        expected_run_id: str | None = None,
    ) -> None:
        """Queue text that already crossed the subprocess redaction boundary."""
        if expected_run_id is not None and self.run_id != expected_run_id:
            return
        try:
            self.log_queue.put_nowait(line)
        except queue.Full:
            try:
                self.log_queue.get_nowait()
                self.log_queue.put_nowait(line)
            except (queue.Empty, queue.Full):
                pass

    def _reader(
        self,
        proc: subprocess.Popen,
        expected_run_id: str | None = None,
        expected_control_path: str | None = None,
        require_owned_exit: bool = False,
        *,
        research_run=None,
    ) -> None:
        if not proc or not proc.stdout:
            return
        if expected_run_id is None:
            expected_run_id = self.run_id
        stdout = proc.stdout
        compactor = RepeatedLogCompactor()
        pipe_error_reported = False
        try:
            reader = _BoundedStdoutLineReader(stdout)
            while self.run_id == expected_run_id:
                try:
                    line, line_truncated = reader.read()
                except StopIteration:
                    break
                except OSError as exc:
                    try:
                        process_alive = proc.poll() is None
                    except Exception:
                        process_alive = True
                    if not process_alive:
                        break
                    if not pipe_error_reported:
                        self._enqueue_log_line(
                            "WARN [launcher] "
                            f"{self.bot_name or 'bot'} stdout read interrupted "
                            f"({type(exc).__name__}); retrying",
                            expected_run_id=expected_run_id,
                        )
                        pipe_error_reported = True
                    # A transient Windows pipe read error must not abandon the
                    # live child's only consumer. Retain the same iterator and
                    # run generation, with a bounded retry cadence so a broken
                    # handle cannot spin one CPU core.
                    time.sleep(0.1)
                    continue
                if self.run_id != expected_run_id:
                    break
                line = line.rstrip("\n").rstrip("\r")
                if line and "\r" not in line:
                    if line_truncated:
                        line += _UI_LOG_LINE_TRUNCATED
                    line = _redact_ui_log_line(line)
                    # Enqueue without waiting for the UI consumer.
                    for output_line in compactor.push(line):
                        self._enqueue_redacted_log_line(
                            output_line,
                            expected_run_id=expected_run_id,
                        )
        finally:
            if self.run_id == expected_run_id:
                for output_line in compactor.flush():
                    self._enqueue_redacted_log_line(
                        output_line,
                        expected_run_id=expected_run_id,
                    )
            try:
                stdout.close()
            except Exception:
                pass
            # EOF normally means the owned child exited.  Publish that fact
            # immediately instead of leaving its last ``ready`` heartbeat for
            # the next launcher session to diagnose as a stale live PID.  A
            # non-Research process is cleared only when the opener and run
            # generation are current. Research stop owns resource retirement.
            returncode = None
            with self._lifecycle_lock:
                retain_exit_watch = (
                    self.proc is proc
                    and self.run_id == expected_run_id
                    and getattr(self, "_stop_requested_run_id", None)
                    == expected_run_id
                )
            while retain_exit_watch and (
                self.proc is proc and self.run_id == expected_run_id
            ):
                try:
                    returncode = proc.poll()
                except Exception:
                    returncode = None
                if returncode is not None:
                    break
                time.sleep(max(0.01, float(_PROCESS_EXIT_POLL_INTERVAL_SEC)))
            if not retain_exit_watch:
                try:
                    returncode = proc.poll()
                    if returncode is None:
                        try:
                            returncode = proc.wait(timeout=1.0)
                        except subprocess.TimeoutExpired:
                            returncode = None
                except Exception:
                    returncode = None
            if returncode is not None:
                owned_exit = False
                expected_stop = False
                expected_stop_mode = None
                with self._lifecycle_lock:
                    if self.proc is proc and self.run_id == expected_run_id:
                        if getattr(self, "_research_serving_run", None) is not research_run:
                            raise RuntimeError("Research stdout reader owner changed")
                        if research_run is not None:
                            if (research_run.spawn.proc is not proc
                                    or research_run.run_id != expected_run_id):
                                raise RuntimeError("Research stdout reader subject mismatch")
                            # Research stop still owns the Job and reader. An
                            # opener exit alone cannot publish its terminal marker.
                        else:
                            if self._windows_runtime_unsettled(proc, expected_run_id):
                                raise RuntimeError("Windows runtime exit could not be verified")
                            expected_stop = (
                                getattr(self, "_stop_requested_run_id", None)
                                == expected_run_id
                            )
                            if expected_stop:
                                expected_stop_mode = getattr(
                                    self,
                                    "_stop_requested_mode",
                                    None,
                                )
                            self.proc = None
                            self._clear_stop_wait_budget(proc, expected_run_id)
                            if expected_stop:
                                self._stop_requested_run_id = None
                                self._stop_requested_mode = None
                            if self._failed_start_owned_proc is proc:
                                self._failed_start_owned_proc = None
                            owned_exit = True
                if owned_exit:
                    self._cleanup_shutdown_control(expected_control_path)
                    report_exit = not expected_stop or (
                        self.supports_graceful
                        and returncode != 0
                        and expected_stop_mode
                        in {CLOSE_POSITIONS, PRESERVE_POSITIONS}
                    )
                    if report_exit:
                        context = (
                            "during launcher stop"
                            if expected_stop
                            else "unexpectedly"
                        )
                        self._enqueue_log_line(
                            "ERROR [launcher] "
                            f"{self.bot_name or 'bot'} process exited {context} "
                            f"(returncode={returncode})",
                            expected_run_id=expected_run_id,
                        )
                    self._mark_runtime_stopped(
                        returncode,
                        expected_run_id=expected_run_id,
                        expected_pid=getattr(proc, "pid", 0),
                        stopped_by=(
                            "launcher" if expected_stop else "process_exit"
                        ),
                    )
            elif require_owned_exit:
                with self._lifecycle_lock:
                    owned_live_process = (
                        self.proc is proc and self.run_id == expected_run_id
                    )
                if owned_live_process:
                    raise RuntimeError(
                        "stdout reader reached EOF while its owned child "
                        "process is still running"
                    )


# Source-born private read selection, not a financial/row/capture capability.
_READ_SUBJECT_SEAL = object()


class _RuntimeReadSubject:
    __slots__ = ('owner', 'proc', 'run', 'pid', 'run_id', 'log_dir', 'db_path')

    def __init__(self, seal, values):
        if seal is not _READ_SUBJECT_SEAL:
            raise TypeError('original BotProcess read subject required')
        (self.owner, self.proc, self.run, self.pid, self.run_id,
         self.log_dir, self.db_path) = values


def _subject_values_match(subject, values):
    return (subject.owner is values[0] and subject.proc is values[1] and subject.run is values[2]
        and type(subject.pid) is int and subject.pid == values[3]
        and all(type(value) is str for value in (subject.run_id, subject.log_dir, subject.db_path))
        and (subject.run_id, subject.log_dir, subject.db_path) == values[4:])


_SUBJECT_OWNER = BotProcess
_SUBJECT_TYPE = _RuntimeReadSubject
_SUBJECT_CTOR = _RuntimeReadSubject.__init__
_SUBJECT_CTOR_CODE = _SUBJECT_CTOR.__code__
_SUBJECT_CTOR_GLOBALS = _SUBJECT_CTOR.__globals__
_SUBJECT_SLOTS = tuple((_RuntimeReadSubject.__dict__[name], name)
                      for name in _RuntimeReadSubject.__slots__)
_SUBJECT_PROVIDER = BotProcess.current_runtime_read_subject
_SUBJECT_PROVIDER_CODE = _SUBJECT_PROVIDER.__code__
_SUBJECT_PROVIDER_GLOBALS = _SUBJECT_PROVIDER.__globals__
_SUBJECT_IDENTITY = BotProcess.current_running_identity
_SUBJECT_IDENTITY_CODE = _SUBJECT_IDENTITY.__code__
_SUBJECT_IDENTITY_GLOBALS = _SUBJECT_IDENTITY.__globals__


def _subject_provider_current():
    return (BotProcess is _SUBJECT_OWNER and _RuntimeReadSubject is _SUBJECT_TYPE
        and type(_SUBJECT_TYPE) is type
        and _SUBJECT_TYPE.__getattribute__ is object.__getattribute__
        and _SUBJECT_TYPE.__setattr__ is object.__setattr__
        and _SUBJECT_TYPE.__new__ is object.__new__
        and _SUBJECT_TYPE.__dict__.get('__init__') is _SUBJECT_CTOR
        and type(_SUBJECT_CTOR) is FunctionType
        and _SUBJECT_CTOR.__code__ is _SUBJECT_CTOR_CODE
        and _SUBJECT_CTOR.__globals__ is _SUBJECT_CTOR_GLOBALS
        and _SUBJECT_CTOR.__defaults__ is None and _SUBJECT_CTOR.__kwdefaults__ is None
        and _SUBJECT_CTOR.__closure__ is None
        and all(_SUBJECT_TYPE.__dict__.get(name) is slot for slot, name in _SUBJECT_SLOTS)
        and type(_SUBJECT_PROVIDER) is FunctionType
        and _SUBJECT_PROVIDER.__code__ is _SUBJECT_PROVIDER_CODE
        and _SUBJECT_PROVIDER.__globals__ is _SUBJECT_PROVIDER_GLOBALS
        and _SUBJECT_PROVIDER.__defaults__ is None and _SUBJECT_PROVIDER.__kwdefaults__ is None
        and _SUBJECT_PROVIDER.__closure__ is None
        and BotProcess.__dict__.get('current_runtime_read_subject') is _SUBJECT_PROVIDER
        and type(_SUBJECT_IDENTITY) is FunctionType
        and _SUBJECT_IDENTITY.__code__ is _SUBJECT_IDENTITY_CODE
        and _SUBJECT_IDENTITY.__globals__ is _SUBJECT_IDENTITY_GLOBALS
        and _SUBJECT_IDENTITY.__defaults__ is None and _SUBJECT_IDENTITY.__kwdefaults__ is None
        and _SUBJECT_IDENTITY.__closure__ is None
        and BotProcess.__dict__.get('current_running_identity') is _SUBJECT_IDENTITY)


def read_runtime_subject_provider(provider):
    """Reject an unowned provider before invoking any supplied callback."""
    if (type(provider) is not MethodType or type(provider.__self__) is not BotProcess
            or provider.__func__ is not _SUBJECT_PROVIDER or not _subject_provider_current()):
        return False
    return _SUBJECT_PROVIDER(provider.__self__)


def runtime_read_subject_paths(subject):
    """Only the currently retained original owner can select a different DB."""
    if type(subject) is not _RuntimeReadSubject or not _subject_provider_current():
        raise ValueError('original retained runtime read subject required')
    owner = subject.owner
    if type(owner) is not BotProcess or owner._runtime_read_subject is not subject:
        raise ValueError('runtime read subject retired')
    if _SUBJECT_PROVIDER(owner) is not subject:
        raise ValueError('runtime read subject changed')
    if subject.run is not None:
        from research_runtime import _resolve_without_reparse
        for raw_path in (subject.log_dir, subject.db_path):
            candidate = Path(raw_path)
            # Missing child logs/DB stay missing; never select the GUI's files.
            # Validate the existing ancestor chain without creating anything.
            while not candidate.exists() and not candidate.is_symlink():
                parent = candidate.parent
                if parent == candidate:
                    raise ValueError('runtime read path has no retained root')
                candidate = parent
            _resolve_without_reparse(candidate)
    return subject.log_dir, subject.db_path


def runtime_read_subject_identity(subject):
    runtime_read_subject_paths(subject)
    return subject.pid, subject.run_id
