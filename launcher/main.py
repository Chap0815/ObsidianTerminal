"""
Entry point for the Obsidian Trading Terminal.

The project bootstrap ``launcher.pyw`` imports this module. It can also be
invoked with ``python -m launcher.main``.

Responsibilities:

1. Run the first-time setup wizard if there is no ``.env`` file yet.
2. Initialize the SQLite schema (idempotent, safe to call on every start).
3. Construct the :class:`ObsidianApp` and enter its Tk main loop.
"""

from __future__ import annotations

from collections import deque
import io
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading

_PREIMPORT_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PREIMPORT_PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PREIMPORT_PROJECT_ROOT)

from update_barrier import (  # noqa: E402 - pre-import root bootstrap above
    UpdateInProgressError,
    assert_process_start_allowed,
    process_start_guard,
    update_lifecycle_lock,
)
from env_setup_files import (  # noqa: E402 - pre-import root bootstrap above
    cleanup_stale_env_temps,
)

try:
    assert_process_start_allowed(_PREIMPORT_PROJECT_ROOT)
except UpdateInProgressError as exc:
    raise SystemExit(str(exc)) from exc

from core.constants import LAUNCHER_STDIO_MAX_BYTES  # noqa: E402 - barrier above
from launcher.config.settings import (  # noqa: E402 - barrier above
    DB_PATH,
    PROJECT_ROOT,
    _get_python_exe,
)
from launcher.supervisor import _HIDDEN_CONSOLE_OPTION, launcher_command  # noqa: E402


class _BoundedTextStream:
    """Line-buffered UTF-8 stream with in-session size rotation.

    The open handle is truncated after copying its contents to ``.1``. This
    avoids Windows rename failures caused by trying to rotate our own open
    stdout/stderr handle.
    """

    encoding = "utf-8"
    errors = "replace"

    def __init__(self, path, *, max_bytes: int = LAUNCHER_STDIO_MAX_BYTES):
        self.name = os.fspath(path)
        self.mode = "a"
        self._max_bytes = max(1, int(max_bytes))
        self._lock = threading.RLock()
        self._fh = open(
            self.name,
            self.mode,
            buffering=1,
            encoding=self.encoding,
            errors=self.errors,
        )
        try:
            self._size = os.path.getsize(self.name)
        except OSError:
            self._size = 0

    @property
    def closed(self) -> bool:
        return self._fh.closed

    def _rotate_open_file(self) -> None:
        try:
            self._fh.flush()
        except OSError:
            pass
        try:
            shutil.copyfile(self.name, self.name + ".1")
        except OSError:
            pass
        try:
            self._fh.seek(0)
            self._fh.truncate(0)
            self._size = 0
        except OSError:
            try:
                self._size = os.path.getsize(self.name)
            except OSError:
                pass

    def write(self, value: str) -> int:
        if not isinstance(value, str):
            raise TypeError(f"write() argument must be str, not {type(value).__name__}")
        requested_chars = len(value)
        encoded = value.encode(self.encoding, errors=self.errors)
        truncated = len(encoded) > self._max_bytes
        if truncated:
            start = len(encoded) - self._max_bytes
            # Move to the next UTF-8 code-point boundary. Retaining the newest
            # complete suffix keeps the sink bounded without creating an
            # undecodable log file.
            while start < len(encoded) and encoded[start] & 0xC0 == 0x80:
                start += 1
            encoded = encoded[start:]
            value = encoded.decode(self.encoding)
        encoded_size = len(encoded)
        with self._lock:
            if self._size and self._size + encoded_size > self._max_bytes:
                self._rotate_open_file()
            try:
                written = self._fh.write(value)
                self._size += encoded_size
                return requested_chars if truncated else written
            except OSError:
                # A diagnostic sink must not crash the launcher on a full or
                # temporarily locked volume.
                return requested_chars

    def flush(self) -> None:
        with self._lock:
            try:
                self._fh.flush()
            except OSError:
                pass

    def close(self) -> None:
        with self._lock:
            if not self._fh.closed:
                try:
                    self._fh.close()
                except OSError:
                    pass

    def fileno(self) -> int:
        return self._fh.fileno()

    def isatty(self) -> bool:
        return False

    def readable(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return False


class _BoundedMemoryTextStream:
    """Last-resort text sink that retains only a bounded UTF-8 suffix."""

    encoding = "utf-8"
    errors = "replace"
    _COALESCE_MAX_BYTES = 64 * 1024

    def __init__(self, *, max_bytes: int = LAUNCHER_STDIO_MAX_BYTES):
        self._max_bytes = max(1, int(max_bytes))
        self._lock = threading.RLock()
        self._chunks: deque[bytes] = deque()
        self._size = 0
        self._closed = False

    @staticmethod
    def _complete_utf8_suffix(encoded: bytes, max_bytes: int) -> bytes:
        start = max(0, len(encoded) - max_bytes)
        while start < len(encoded) and encoded[start] & 0xC0 == 0x80:
            start += 1
        return encoded[start:]

    def write(self, value: str) -> int:
        if not isinstance(value, str):
            raise TypeError(f"write() argument must be str, not {type(value).__name__}")
        requested_chars = len(value)
        encoded = value.encode(self.encoding, errors=self.errors)
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed file")
            if len(encoded) >= self._max_bytes:
                retained = self._complete_utf8_suffix(encoded, self._max_bytes)
                self._chunks.clear()
                if retained:
                    self._chunks.append(retained)
                self._size = len(retained)
                return requested_chars
            if encoded:
                if (
                    self._chunks
                    and len(self._chunks[-1]) + len(encoded)
                    <= self._COALESCE_MAX_BYTES
                ):
                    self._chunks[-1] += encoded
                else:
                    self._chunks.append(encoded)
                self._size += len(encoded)
            while self._size > self._max_bytes and self._chunks:
                excess = self._size - self._max_bytes
                oldest = self._chunks[0]
                if excess >= len(oldest):
                    self._chunks.popleft()
                    self._size -= len(oldest)
                    continue
                cut = excess
                while cut < len(oldest) and oldest[cut] & 0xC0 == 0x80:
                    cut += 1
                if cut >= len(oldest):
                    self._chunks.popleft()
                else:
                    self._chunks[0] = oldest[cut:]
                self._size -= cut
        return requested_chars

    def getvalue(self) -> str:
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed file")
            return b"".join(self._chunks).decode(self.encoding)

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    def flush(self) -> None:
        with self._lock:
            if self._closed:
                raise ValueError("I/O operation on closed file")

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._chunks.clear()
            self._size = 0

    def fileno(self) -> int:
        raise io.UnsupportedOperation("fileno")

    def isatty(self) -> bool:
        return False

    def readable(self) -> bool:
        return False

    def writable(self) -> bool:
        return not self.closed

    def seekable(self) -> bool:
        return False


def _ensure_std_streams() -> None:
    """Ensure ``sys.stdout``/``sys.stderr`` exist and cap the stdio log.

    Under ``pythonw.exe`` there is no console, so ``sys.stderr`` and
    ``sys.stdout`` are ``None``  any later ``sys.stderr.write(...)`` would
    crash. This runs BEFORE anything else that might log and points both
    streams at ``logs/launcher_stdio.log``. Startup rotation handles an old
    oversized file; the bounded stream also rotates during the same process,
    so one long-running launcher cannot grow the file indefinitely.
    """
    log_dir = os.path.join(PROJECT_ROOT, "logs")
    try:
        os.makedirs(log_dir, exist_ok=True)
    except Exception:
        log_dir = PROJECT_ROOT  # fallback if logs/ can't be created
    log_path = os.path.join(log_dir, "launcher_stdio.log")

    # rotate if oversized (keep one backup)
    try:
        if (
            os.path.exists(log_path)
            and os.path.getsize(log_path) > LAUNCHER_STDIO_MAX_BYTES
        ):
            backup = log_path + ".1"
            try:
                if os.path.exists(backup):
                    os.remove(backup)
            except OSError:
                pass
            try:
                os.rename(log_path, backup)
            except OSError:
                # Windows: file may still be held by an old python process.
                # Truncate instead of rename as a fallback.
                try:
                    with open(log_path, "w"):
                        pass
                except OSError:
                    pass
    except OSError:
        pass

    def _open_fallback():
        try:
            return _BoundedTextStream(log_path)
        except Exception:
            return _BoundedMemoryTextStream()

    # Hidden python.exe exposes console handles, but no operator can see
    # them. Keep the same bounded diagnostic stream as the pythonw entry.
    hidden_console = sys._xoptions.get(_HIDDEN_CONSOLE_OPTION) is True
    if hidden_console or sys.stderr is None or sys.stdout is None:
        # One shared handle avoids Windows rotation/truncation races between
        # independently opened stdout and stderr streams.
        fallback = _open_fallback()
        if hidden_console or sys.stderr is None:
            sys.stderr = fallback
        if hidden_console or sys.stdout is None:
            sys.stdout = fallback


def _relaunch_windowless() -> bool:
    """Give direct Windows launches the same hidden console as the supervisor.

    A supervised UI must remain the child observed by the supervisor.
    OBSIDIAN_NO_REEXEC=1 keeps a direct debugging session attached.
    """
    supervised = os.environ.pop("OBSIDIAN_SUPERVISED", None) == "1"
    if sys.platform != "win32":
        return False
    if (
        supervised
        or sys._xoptions.get(_HIDDEN_CONSOLE_OPTION) is True
        or os.environ.get("OBSIDIAN_NO_REEXEC") == "1"
    ):
        return False
    exe = sys.executable or ""
    if os.path.basename(exe).lower() not in {"python.exe", "pythonw.exe"}:
        return False
    command = launcher_command(Path(PROJECT_ROOT))
    if os.path.basename(command[0]).lower() != "python.exe" or not os.path.isfile(command[-1]):
        return False  # No usable console interpreter or launcher entry point.
    spawned = None
    try:
        with process_start_guard(PROJECT_ROOT):
            spawned = subprocess.Popen(
                command, cwd=PROJECT_ROOT,
                creationflags=subprocess.CREATE_NO_WINDOW, close_fds=True,
            )
        return True
    except UpdateInProgressError:
        # The updater can claim its lifecycle lock after the module-level
        # check.  Continuing the console parent here would bypass that late
        # barrier and start a launcher while product files are changing.
        raise
    except Exception:
        # If Popen succeeded but releasing the lifecycle lock failed, the
        # console parent must still exit. Continuing would leave two launchers.
        return spawned is not None


def _cleanup_setup_env_temps(project_root: str) -> None:
    """Recover secret setup temps even when a complete .env already exists."""
    with update_lifecycle_lock(project_root, timeout=15.0):
        cleanup_stale_env_temps(project_root)


def _initialize_database_for_launcher() -> None:
    """Prepare the schema without starting bot-owned DB worker threads."""
    from core.database import init_db as _init_db  # type: ignore
    _init_db(start_background_workers=False)
    from core.runtime_status import cleanup_runtime_status_temps
    try:
        cleanup_runtime_status_temps()
    except Exception as exc:
        print(f"[launcher] runtime status temp cleanup failed: {exc}")


def _arm_fresh_database_retry(app) -> None:
    """Let a later card start recover a failed first-time database bootstrap."""
    retry_lock = threading.Lock()

    def retry(cancelled=None) -> None:
        from core.database import close_thread_local_conn

        with retry_lock:
            if app._retry_database_init is None:
                return
            with process_start_guard(PROJECT_ROOT):
                if cancelled is not None and cancelled.is_set():
                    return
                try:
                    _initialize_database_for_launcher()
                    app._retry_database_init = None
                finally:
                    closed = close_thread_local_conn()
                if not closed:
                    raise RuntimeError("launcher database retry connection did not close")

    app._retry_database_init = retry


def _setup_wizard_is_running(wizard_path: str, *, process_iter=None) -> bool:
    """Prove whether this runtime root already owns a setup wizard."""
    if process_iter is None:
        try:
            import psutil  # type: ignore
        except Exception as exc:
            raise RuntimeError("setup wizard process scan unavailable") from exc
        process_iter = psutil.process_iter

    expected_script = os.path.normcase(os.path.abspath(wizard_path))
    expected_root = os.path.normcase(os.path.dirname(expected_script))
    current_pid = os.getpid()
    saw_current = False
    scan_incomplete = False
    current_owner = ""
    incomplete_candidate_owners: list[str] = []
    found = False

    def normalized_owner(value) -> str:
        try:
            return str(value or "").strip().casefold()
        except Exception:
            return ""

    try:
        processes = process_iter(
            ["pid", "name", "exe", "cmdline", "cwd", "username"]
        )
        for proc in processes:
            try:
                info = proc.info
                pid = int(info.get("pid") or 0)
                if pid == current_pid:
                    saw_current = True
                    current_owner = normalized_owner(info.get("username"))
                    continue
                if pid <= 0:
                    if pid < 0:
                        scan_incomplete = True
                    continue
                raw_cmdline = info.get("cmdline")
                executable_names = [info.get("name"), info.get("exe")]
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    executable_names.append(raw_cmdline[0])
                python_like = any(
                    re.fullmatch(
                        r"python(?:w|[0-9.]*)?(?:\.exe)?",
                        os.path.basename(str(value or "")).lower(),
                    )
                    for value in executable_names
                )
                if not isinstance(raw_cmdline, (list, tuple)) or not raw_cmdline:
                    identity_known = any(
                        str(value or "").strip()
                        for value in executable_names
                    )
                    if python_like or not identity_known:
                        incomplete_candidate_owners.append(
                            normalized_owner(info.get("username"))
                        )
                    continue
                if not python_like:
                    continue
                raw_cwd = info.get("cwd")
                script_token = None
                token_index = 1
                while token_index < len(raw_cmdline):
                    token = str(raw_cmdline[token_index] or "").strip('"\'')
                    if token in {"-m", "-c"}:
                        break
                    if token == "--":
                        token_index += 1
                        if token_index < len(raw_cmdline):
                            script_token = raw_cmdline[token_index]
                        break
                    if token.startswith("-"):
                        token_index += 2 if token in {"-W", "-X"} else 1
                        continue
                    script_token = raw_cmdline[token_index]
                    break
                script_tokens = (
                    () if script_token is None else (script_token,)
                )
                for raw_token in script_tokens:
                    token = str(raw_token or "")
                    if not token:
                        continue
                    absolute_script_token = os.path.isabs(token)
                    if absolute_script_token:
                        candidate = os.path.normcase(os.path.abspath(token))
                    elif os.path.basename(token).lower() == "setup_wizard.pyw":
                        if not raw_cwd:
                            incomplete_candidate_owners.append(
                                normalized_owner(info.get("username"))
                            )
                            continue
                        candidate = os.path.normcase(
                            os.path.abspath(os.path.join(str(raw_cwd), token))
                        )
                    else:
                        continue
                    if candidate == expected_script:
                        # An exact absolute script token proves the root on its
                        # own. Relative invocation additionally requires an
                        # observed, exact working directory above.
                        if absolute_script_token or os.path.normcase(
                            os.path.abspath(str(raw_cwd))
                        ) == expected_root:
                            found = True
                            break
            except Exception:
                scan_incomplete = True
    except Exception:
        scan_incomplete = True

    if found:
        return True
    if any(
        not current_owner or not owner or owner == current_owner
        for owner in incomplete_candidate_owners
    ):
        scan_incomplete = True
    if scan_incomplete or not saw_current:
        raise RuntimeError("setup wizard process scan incomplete")
    return False


def main() -> None:
    # Direct starts may need to acquire the hidden console used by the supervisor.
    if _relaunch_windowless():
        return

    # Must run BEFORE anything else that might log.
    _ensure_std_streams()

    # Anchor cwd to the project root so any legacy code that expects
    # `os.getcwd()` to be the launcher dir keeps working. The new
    # modules all use PROJECT_ROOT explicitly, so this is just belt &
    # braces for back-compat with the bots themselves.
    os.chdir(PROJECT_ROOT)

    try:
        _cleanup_setup_env_temps(PROJECT_ROOT)
    except Exception as exc:
        print(f"[launcher] private setup temp cleanup failed: {exc}")
        raise SystemExit(1) from exc

    env_path = os.path.join(PROJECT_ROOT, ".env")
    wizard_path = os.path.join(PROJECT_ROOT, "setup_wizard.pyw")

    if not os.path.lexists(env_path) and os.path.exists(wizard_path):
        kw = {}
        if sys.platform == "win32":
            kw["creationflags"] = subprocess.CREATE_NO_WINDOW
        setup_process = None
        try:
            with process_start_guard(PROJECT_ROOT):
                if (
                    not os.path.lexists(env_path)
                    and not _setup_wizard_is_running(wizard_path)
                ):
                    setup_process = subprocess.Popen(
                        [_get_python_exe(), wizard_path],
                        cwd=PROJECT_ROOT,
                        **kw,
                    )
        except BaseException:
            if setup_process is None:
                raise
            print(
                "[launcher] setup wizard spawned; lifecycle guard release "
                "failed; parent exits"
            )
        sys.exit(0)

    # Ensure the DB schema exists BEFORE the UI queries it. get_bot_stats()
    # and the dashboard read bot_open_positions / trades / daily_pnl; if no
    # bot has started yet AND the DB doesn't exist those reads return empty.
    # init_db() is idempotent + schema-locked, safe to call at startup.
    new_database = not os.path.lexists(DB_PATH)
    retry_fresh_database = False
    try:
        _initialize_database_for_launcher()
    except Exception as _e:
        # The launcher stays available while a fresh bootstrap can be retried
        # before the ordinary read-only check on the next card start.
        retry_fresh_database = new_database
        print(f"[launcher] init_db at startup failed (non-fatal): {_e}")

    # Import the app last  it transitively imports customtkinter, which
    # has nontrivial startup cost and is unnecessary if we bail out
    # above into the setup wizard.
    from launcher.ui.app import ObsidianApp

    try:
        from core.runtime_status import get_build_info
        from trading.futures_sim_close_build import bind_launcher_futures_sim_booking_build

        bind_launcher_futures_sim_booking_build(PROJECT_ROOT, get_build_info())
    except Exception:
        pass  # Optional booking evidence cannot prevent launcher startup.
    app = ObsidianApp()
    if retry_fresh_database:
        _arm_fresh_database_retry(app)
    app.mainloop()
    if not bool(getattr(app, "_clean_shutdown_completed", False)):
        raise SystemExit(
            "launcher mainloop ended without verified clean shutdown"
        )


if __name__ == "__main__":
    main()
