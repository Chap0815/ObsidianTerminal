"""External launcher for private Git updates.

The GUI cannot safely update files that it is currently importing from. This
small runner is started by the launcher, waits until the launcher process has
exited, runs the real updater, writes a user-readable log, and starts the
launcher again after a successful update.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from bot_utils.subprocess_capture import (  # noqa: E402
    cim_inventory_count, process_inventory_wrapper_python, run_bounded_capture,
)
from bot_utils.runtime_threads import (  # noqa: E402
    thread_definitely_never_started,
)

from update_barrier import (  # noqa: E402 - root bootstrap above
    process_start_guard,
    update_marker_exists,
)

try:
    from core.constants import UPDATE_LOG_BACKUPS, UPDATE_LOG_MAX_BYTES
except Exception:
    # Keep the external updater self-contained during partial/legacy updates.
    UPDATE_LOG_MAX_BYTES = 10 * 1024 * 1024
    UPDATE_LOG_BACKUPS = 2

LOG_DIR = ROOT / "logs"
LOG_PATH = LOG_DIR / "update_last.log"
STATUS_PATH = LOG_DIR / "update_status.json"
UPDATE_MARKER = ROOT / ".update_in_progress"
UPDATE_STATUS_JSON_MAX_BYTES = 1024 * 1024
_CIM_SCAN_TIMEOUT_SEC = 8
_CIM_SCAN_MAX_OUTPUT_BYTES = 256 * 1024
_CIM_SCAN_ATTEMPTS = 2
_TASKLIST_SCAN_TIMEOUT_SEC = 5
_LAUNCHER_RESTART_READY_TIMEOUT_SEC = 20.0
_TASKLIST_SCAN_MAX_OUTPUT_BYTES = 64 * 1024
_UPDATE_LOG_LOCK = threading.Lock()
_STDLIB_THREAD_TYPE = threading.Thread


class _IncompleteLauncherScan(RuntimeError):
    """The process inventory returned an unidentified candidate."""

    def __init__(self, message, *, confirmed=(), unreadable_python_only=False):
        super().__init__(message)
        self.confirmed = tuple(confirmed)
        self.unreadable_python_only = unreadable_python_only


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _redact_text(value: object) -> str:
    try:
        from core.logger import redact
        return redact(str(value))
    except Exception:
        import re
        text = str(value)
        text = re.sub(
            r"((?:authorization|proxy-authorization)\s*[:=]\s*bearer\s+)"
            r"([A-Za-z0-9._~+/=\-]{8,})",
            r"\1***REDACTED***", text, flags=re.IGNORECASE)
        text = re.sub(
            r"(api[_-]?key|secret|passphrase|password|token)"
            r"(['\"]?\s*[:=]\s*['\"]?)([^\s'\"&,}]{6,})",
            r"\1\2***REDACTED***", text, flags=re.IGNORECASE)
        text = re.sub(r"(://[^:/\s]+:)([^@/\s]{3,})(@)",
                      r"\1***REDACTED***\3", text)
        return text


def _append_log_fallback(line: str) -> bool:
    """Keep updater diagnostics available while product modules are replaced."""
    try:
        payload = str(line).encode("utf-8", errors="replace")
        limit = max(1, int(UPDATE_LOG_MAX_BYTES))
        backups = max(0, int(UPDATE_LOG_BACKUPS))
        if len(payload) > limit:
            payload = payload[-limit:]
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        current_size = LOG_PATH.stat().st_size if LOG_PATH.is_file() else 0
        if current_size + len(payload) > limit:
            if backups:
                for index in range(backups, 0, -1):
                    source = (
                        LOG_PATH
                        if index == 1
                        else Path(f"{LOG_PATH}.{index - 1}")
                    )
                    target = Path(f"{LOG_PATH}.{index}")
                    if not source.is_file():
                        continue
                    target.unlink(missing_ok=True)
                    os.replace(source, target)
            else:
                LOG_PATH.unlink(missing_ok=True)
        with LOG_PATH.open("ab") as stream:
            stream.write(payload)
            stream.flush()
        return LOG_PATH.stat().st_size <= limit
    except (OSError, TypeError, ValueError, OverflowError):
        return False


def _append_log(message: str) -> None:
    """Append a bounded diagnostic record without blocking the update path."""
    try:
        line = f"[{_now()}] {_redact_text(message)}\n"
        try:
            from core.logger import _append_rotating_text
        except Exception:
            _append_rotating_text = None
        with _UPDATE_LOG_LOCK:
            LOG_DIR.mkdir(parents=True, exist_ok=True)
            if _append_rotating_text is not None:
                _append_rotating_text(
                    str(LOG_PATH),
                    line,
                    UPDATE_LOG_MAX_BYTES,
                    UPDATE_LOG_BACKUPS,
                )
            else:
                _append_log_fallback(line)
    except Exception:
        # Status JSON remains the authoritative UI signal if logging is not
        # writable (read-only install, full disk, antivirus lock, etc.).
        return


def _sync_status_directory(path: Path) -> None:
    directory = path.resolve(strict=True)
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.LPVOID,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        flush_file_buffers = kernel32.FlushFileBuffers
        flush_file_buffers.argtypes = [wintypes.HANDLE]
        flush_file_buffers.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = create_file(
            str(directory),
            0x40000000,  # GENERIC_WRITE
            0x00000007,  # FILE_SHARE_READ | WRITE | DELETE
            None,
            3,  # OPEN_EXISTING
            0x02000000,  # FILE_FLAG_BACKUP_SEMANTICS
            None,
        )
        invalid_handle = ctypes.c_void_p(-1).value
        if not handle or int(handle) == invalid_handle:
            raise ctypes.WinError(ctypes.get_last_error())
        primary_error: BaseException | None = None
        try:
            if not flush_file_buffers(handle):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException as exc:
            primary_error = exc
            raise
        finally:
            close_error: BaseException | None = None
            try:
                if not close_handle(handle):
                    close_error = ctypes.WinError(ctypes.get_last_error())
            except BaseException as exc:
                close_error = exc
            if close_error is not None:
                if primary_error is None:
                    raise close_error
                try:
                    primary_error.add_note(
                        "close update-status directory after sync failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        return

    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    directory_fd = os.open(str(directory), flags)
    primary_error: BaseException | None = None
    try:
        os.fsync(directory_fd)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        try:
            os.close(directory_fd)
        except BaseException as close_error:
            if primary_error is None:
                raise
            try:
                primary_error.add_note(
                    "update-status directory close failed: "
                    f"{type(close_error).__name__}: {close_error}"
                )
            except BaseException:
                pass


def _write_status(
    status: str,
    message: str = "",
    returncode: int | None = None,
    *,
    remote: str = "",
    branch: str = "",
    snapshot=None,
) -> dict | None:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    try:
        previous, preimage = _read_status_snapshot() if snapshot is None else snapshot
    except (OSError, ValueError, RuntimeError):
        return None
    payload = {
        "status": status,
        "message": _redact_text(message)[:1200],
    }
    for key, value in (("remote", remote), ("branch", branch)):
        value = _redact_text(value or previous.get(key) or "").strip()
        if value:
            payload[key] = value
    if status == "running":
        payload["started_at"] = (
            previous.get("started_at")
            if previous.get("status") == "running" and previous.get("started_at")
            else _now()
        )
    else:
        payload["finished_at"] = _now()
    if returncode is not None:
        payload["returncode"] = returncode
    _publish_status(payload, preimage=preimage)
    return payload


def _publish_status(payload: dict, *, preimage: tuple) -> None:
    encoded = (
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    ).encode("utf-8")
    tmp = STATUS_PATH.with_name(
        f".{STATUS_PATH.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp"
    )
    tmp_owned = False
    tmp_identity: tuple[int, int] | None = None
    primary_error: BaseException | None = None
    try:
        handle = tmp.open("xb")
        tmp_owned = True
        write_primary: BaseException | None = None
        try:
            tmp_stat = os.fstat(handle.fileno())
            if not stat.S_ISREG(tmp_stat.st_mode):
                raise ValueError("update-status temporary must be regular")
            tmp_identity = (tmp_stat.st_dev, tmp_stat.st_ino)
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException as exc:
            write_primary = exc
            raise
        finally:
            try:
                handle.close()
            except BaseException as close_error:
                if write_primary is None:
                    raise
                try:
                    write_primary.add_note(
                        "close update-status temporary after write failure: "
                        f"{type(close_error).__name__}: {close_error}"
                    )
                except BaseException:
                    pass
        for attempt in range(8):
            try:
                if _read_status_snapshot()[1] != preimage:
                    raise RuntimeError("Update-status preimage changed before publication")
                os.replace(tmp, STATUS_PATH)
                tmp_owned = False
                break
            except PermissionError as replace_error:
                if attempt >= 7:
                    raise
                time.sleep(0.05)
                try:
                    current = tmp.stat(follow_symlinks=False)
                    same_generation = (
                        stat.S_ISREG(current.st_mode)
                        and not tmp.is_symlink()
                        and tmp_identity is not None
                        and (current.st_dev, current.st_ino) == tmp_identity
                    )
                except FileNotFoundError:
                    raise replace_error
                except BaseException as validation_error:
                    try:
                        replace_error.add_note(
                            "update-status temp revalidation failed: "
                            f"{type(validation_error).__name__}: "
                            f"{validation_error}"
                        )
                    except BaseException:
                        pass
                    raise replace_error
                if not same_generation:
                    raise replace_error
        for attempt in range(8):
            try:
                _sync_status_directory(STATUS_PATH.parent)
                break
            except PermissionError:
                if attempt >= 7:
                    raise
                time.sleep(0.05)
    except BaseException as exc:
        primary_error = exc
        raise
    finally:
        cleanup_error: BaseException | None = None
        same_generation = False
        if tmp_owned and tmp_identity is not None:
            try:
                current = tmp.stat(follow_symlinks=False)
                same_generation = (
                    stat.S_ISREG(current.st_mode)
                    and not tmp.is_symlink()
                    and (current.st_dev, current.st_ino) == tmp_identity
                )
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if same_generation:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass
            except BaseException as exc:
                cleanup_error = exc
        if cleanup_error is not None:
            if primary_error is None:
                raise cleanup_error
            try:
                primary_error.add_note(
                    "update-status owned temporary cleanup failed: "
                    f"{type(cleanup_error).__name__}: {cleanup_error}"
                )
            except BaseException:
                pass


def _hidden_kwargs() -> dict:
    if sys.platform != "win32":
        return {}
    startupinfo = subprocess.STARTUPINFO()
    startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startupinfo.wShowWindow = subprocess.SW_HIDE
    return {
        "creationflags": subprocess.CREATE_NO_WINDOW,
        "startupinfo": startupinfo,
    }


def _python_console() -> str:
    venv = ROOT / ".venv" / "Scripts" / "python.exe"
    if venv.exists():
        return str(venv)
    portable = ROOT / "python" / "python.exe"
    if portable.exists():
        return str(portable)
    exe = Path(sys.executable)
    if exe.name.lower() == "pythonw.exe":
        candidate = exe.with_name("python.exe")
        if candidate.exists():
            return str(candidate)
    return str(exe)


def _is_reparse_path(path: Path, path_stat: os.stat_result | None = None) -> bool:
    """Return whether *path* is a symlink, junction, or other reparse point."""
    try:
        if path.is_symlink() or (
            hasattr(path, "is_junction") and path.is_junction()
        ):
            return True
        path_stat = path_stat or path.lstat()
        attributes = getattr(path_stat, "st_file_attributes", 0)
        reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
        return bool(attributes & reparse_flag)
    except OSError as exc:
        raise RuntimeError(f"Cannot inspect update runtime path: {path}") from exc


def _runtime_entry_ignored(name: str, *, is_dir: bool) -> bool:
    return name == "__pycache__" if is_dir else name.lower().endswith((".pyc", ".pyo"))


def _runtime_stat_matches(left: os.stat_result, right: os.stat_result) -> bool:
    if (left.st_size, left.st_mtime_ns, stat.S_IFMT(left.st_mode)) != (
        right.st_size,
        right.st_mtime_ns,
        stat.S_IFMT(right.st_mode),
    ):
        return False
    return not (left.st_ino and right.st_ino) or (
        left.st_dev,
        left.st_ino,
    ) == (right.st_dev, right.st_ino)


def _hash_regular_file(path: Path, expected: os.stat_result) -> tuple[int, str]:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            opened = os.fstat(handle.fileno())
            if not stat.S_ISREG(opened.st_mode):
                raise RuntimeError(f"Update runtime contains a non-regular file: {path}")
            if not _runtime_stat_matches(opened, expected):
                raise RuntimeError(f"Update runtime changed during validation: {path}")
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    except RuntimeError:
        raise
    except OSError as exc:
        raise RuntimeError(f"Cannot read update runtime file: {path}") from exc
    try:
        current = path.lstat()
    except OSError as exc:
        raise RuntimeError(f"Update runtime changed during validation: {path}") from exc
    if _is_reparse_path(path, current) or not _runtime_stat_matches(current, expected):
        raise RuntimeError(f"Update runtime changed during validation: {path}")
    return opened.st_size, digest.hexdigest()


def _build_runtime_manifest(root: Path) -> dict[str, tuple[str, int, str]]:
    """Build an exact content manifest without following filesystem links."""
    try:
        root_stat = root.lstat()
    except OSError as exc:
        raise RuntimeError(f"Cannot inspect bundled update runtime: {root}") from exc
    if _is_reparse_path(root, root_stat) or not stat.S_ISDIR(root_stat.st_mode):
        raise RuntimeError(f"Bundled update runtime is a link or non-directory: {root}")

    manifest: dict[str, tuple[str, int, str]] = {}

    def visit(directory: Path, relative: Path) -> None:
        try:
            with os.scandir(directory) as scanner:
                entries = sorted(scanner, key=lambda entry: entry.name)
        except OSError as exc:
            raise RuntimeError(f"Cannot inspect bundled update runtime: {directory}") from exc
        for entry in entries:
            path = Path(entry.path)
            rel = relative / entry.name
            try:
                entry_stat = entry.stat(follow_symlinks=False)
            except OSError as exc:
                raise RuntimeError(f"Cannot inspect update runtime path: {path}") from exc
            if _is_reparse_path(path, entry_stat):
                raise RuntimeError(f"Update runtime contains a link or reparse point: {path}")
            if stat.S_ISDIR(entry_stat.st_mode):
                if _runtime_entry_ignored(entry.name, is_dir=True):
                    continue
                manifest[rel.as_posix()] = ("dir", 0, "")
                visit(path, rel)
            elif stat.S_ISREG(entry_stat.st_mode):
                if _runtime_entry_ignored(entry.name, is_dir=False):
                    continue
                size, file_hash = _hash_regular_file(path, entry_stat)
                manifest[rel.as_posix()] = ("file", size, file_hash)
            else:
                raise RuntimeError(f"Update runtime contains a non-regular path: {path}")

    visit(root, Path())
    return manifest


def _path_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _validate_external_runtime_location(
    temp_root: Path,
    expected_root: Path,
    candidate: Path,
) -> None:
    """Revalidate the external target boundary before every write stage."""
    try:
        temp_stat = temp_root.lstat()
    except OSError as exc:
        raise RuntimeError("Cannot inspect external update runtime target") from exc
    if _is_reparse_path(temp_root, temp_stat) or not stat.S_ISDIR(temp_stat.st_mode):
        raise RuntimeError("External update runtime target is a link or non-directory")
    try:
        current_root = temp_root.resolve(strict=True)
        candidate_absolute = candidate.absolute()
        relative = candidate_absolute.relative_to(temp_root.absolute())
        candidate_resolved = candidate.resolve(strict=False)
    except (OSError, ValueError) as exc:
        raise RuntimeError("External update runtime target escaped its root") from exc
    app_root = ROOT.resolve()
    if current_root != expected_root or not _path_within(candidate_resolved, expected_root):
        raise RuntimeError("External update runtime target changed or escaped its root")
    if _path_within(candidate_resolved, app_root):
        raise RuntimeError("External update runtime target resolved inside application root")

    current = temp_root
    for part in relative.parts:
        current /= part
        try:
            current_stat = current.lstat()
        except FileNotFoundError:
            break
        except OSError as exc:
            raise RuntimeError("Cannot inspect external update runtime target") from exc
        if _is_reparse_path(current, current_stat):
            raise RuntimeError("External update runtime target contains a reparse point")


def _copy_runtime_tree(
    source: Path,
    target: Path,
    *,
    temp_root: Path,
    expected_root: Path,
) -> None:
    """Copy a validated runtime while rechecking every source entry."""
    _validate_external_runtime_location(temp_root, expected_root, target)
    try:
        target.mkdir()
    except OSError as exc:
        raise RuntimeError(f"Cannot create external update runtime: {target}") from exc

    def copy_directory(source_dir: Path, target_dir: Path) -> None:
        _validate_external_runtime_location(temp_root, expected_root, target_dir)
        try:
            source_dir_stat = source_dir.lstat()
            if _is_reparse_path(source_dir, source_dir_stat) or not stat.S_ISDIR(
                source_dir_stat.st_mode
            ):
                raise RuntimeError(
                    f"Update runtime contains a link or non-directory: {source_dir}"
                )
            with os.scandir(source_dir) as scanner:
                entries = sorted(scanner, key=lambda entry: entry.name)
        except RuntimeError:
            raise
        except OSError as exc:
            raise RuntimeError(f"Cannot inspect bundled update runtime: {source_dir}") from exc
        for entry in entries:
            source_path = Path(entry.path)
            target_path = target_dir / entry.name
            try:
                entry_stat = entry.stat(follow_symlinks=False)
            except OSError as exc:
                raise RuntimeError(f"Cannot inspect update runtime path: {source_path}") from exc
            if _is_reparse_path(source_path, entry_stat):
                raise RuntimeError(
                    f"Update runtime contains a link or reparse point: {source_path}"
                )
            if stat.S_ISDIR(entry_stat.st_mode):
                if _runtime_entry_ignored(entry.name, is_dir=True):
                    continue
                _validate_external_runtime_location(
                    temp_root,
                    expected_root,
                    target_path,
                )
                try:
                    target_path.mkdir()
                except OSError as exc:
                    raise RuntimeError(
                        f"Cannot create external update runtime: {target_path}"
                    ) from exc
                copy_directory(source_path, target_path)
            elif stat.S_ISREG(entry_stat.st_mode):
                if _runtime_entry_ignored(entry.name, is_dir=False):
                    continue
                # The exact source tree is hash-bound both before and after
                # this copy, and the copied tree is hash-bound afterwards.
                # Re-read/rehash every source file here as well would add a
                # fourth full-runtime pass without strengthening those proofs.
                _validate_external_runtime_location(
                    temp_root,
                    expected_root,
                    target_path,
                )
                try:
                    shutil.copy2(source_path, target_path, follow_symlinks=False)
                except OSError as exc:
                    raise RuntimeError(
                        f"Cannot copy bundled update runtime file: {source_path}"
                    ) from exc
                current = source_path.lstat()
                if _is_reparse_path(source_path, current) or not _runtime_stat_matches(
                    current, entry_stat
                ):
                    raise RuntimeError(
                        f"Update runtime changed during copy: {source_path}"
                    )
            else:
                raise RuntimeError(
                    f"Update runtime contains a non-regular path: {source_path}"
                )

    copy_directory(source, target)


def _prepare_external_runtime_root(temp_root: Path) -> Path:
    root_resolved = ROOT.resolve()
    temp_resolved = temp_root.resolve()
    try:
        temp_resolved.relative_to(root_resolved)
    except ValueError:
        pass
    else:
        raise RuntimeError("External update runtime must be outside the application root")
    if temp_root.exists():
        temp_stat = temp_root.lstat()
        if _is_reparse_path(temp_root, temp_stat) or not stat.S_ISDIR(temp_stat.st_mode):
            raise RuntimeError("External update runtime target is a link or non-directory")
        try:
            if next(temp_root.iterdir(), None) is not None:
                raise RuntimeError("External update runtime target must be empty")
        except OSError as exc:
            raise RuntimeError("Cannot inspect external update runtime target") from exc
    else:
        try:
            temp_root.mkdir(parents=True)
        except OSError as exc:
            raise RuntimeError("Cannot create external update runtime target") from exc
        temp_stat = temp_root.lstat()
        if _is_reparse_path(temp_root, temp_stat) or not stat.S_ISDIR(temp_stat.st_mode):
            raise RuntimeError("External update runtime target is a link or non-directory")
    resolved = temp_root.resolve(strict=True)
    if _path_within(resolved, ROOT.resolve()):
        raise RuntimeError("External update runtime target resolved inside application root")
    return resolved


def _external_venv_console() -> Path | None:
    prefix = Path(sys.prefix).resolve()
    executable = Path(sys.executable).resolve()
    if (sys.prefix != sys.base_prefix and not _path_within(prefix, ROOT.resolve())
            and _path_within(executable, prefix)):
        return executable
    return None


def _external_update_python(temp_root: Path) -> tuple[str, Path | None]:
    """Return a Python executable that is outside ROOT when possible.

    Dependency updates may need to mutate ROOT/python. Running the updater from
    that same interpreter makes rollback impossible on Windows, so portable
    installs use a temporary copy of the bundled runtime.
    """
    source = ROOT / "python"
    try:
        source.lstat()
    except FileNotFoundError:
        executable = _external_venv_console()
        if executable is not None and (ROOT / ".venv" / "Scripts" / "python.exe").is_file():
            return str(executable), None
        return _python_console(), None
    except OSError as exc:
        raise RuntimeError(f"Cannot inspect bundled update runtime: {source}") from exc

    source_manifest = _build_runtime_manifest(source)
    console_name = os.path.normcase("python.exe")
    if not any(os.path.normcase(name) == console_name and entry[0] == "file"
               for name, entry in source_manifest.items()):
        raise RuntimeError("Bundled update runtime requires a regular python.exe")

    expected_root = _prepare_external_runtime_root(temp_root)
    runtime_copy = temp_root / "python"
    if runtime_copy.exists():
        raise RuntimeError("External update runtime target already exists")
    _copy_runtime_tree(
        source,
        runtime_copy,
        temp_root=temp_root,
        expected_root=expected_root,
    )
    if _build_runtime_manifest(source) != source_manifest:
        raise RuntimeError("Bundled update runtime changed during copy")
    if _build_runtime_manifest(runtime_copy) != source_manifest:
        raise RuntimeError("External update runtime failed integrity verification")
    copied_python = runtime_copy / "python.exe"
    _validate_external_runtime_location(temp_root, expected_root, copied_python)
    copied_python_stat = copied_python.lstat()
    if _is_reparse_path(copied_python, copied_python_stat) or not stat.S_ISREG(
        copied_python_stat.st_mode
    ):
        raise RuntimeError("External update Python is a link or non-regular file")
    return str(copied_python), runtime_copy


_CLEANUP_VENV_AFTER_PROCESS = """
import _winapi, shutil, stat, sys
from pathlib import Path

handle = int(sys.argv[1])
stage = Path(sys.argv[2])
identity = int(sys.argv[3]), int(sys.argv[4])
try:
    result = _winapi.WaitForSingleObject(handle, _winapi.INFINITE)
finally:
    _winapi.CloseHandle(handle)
if result == _winapi.WAIT_OBJECT_0:
    try:
        row = stage.lstat()
        if ((row.st_dev, row.st_ino) == identity and stat.S_ISDIR(row.st_mode)
                and not row.st_file_attributes & stat.FILE_ATTRIBUTE_REPARSE_POINT
                and stage.resolve(strict=True) == stage):
            shutil.rmtree(stage)
    except FileNotFoundError:
        pass
"""


def _cleanup_when_venv_runner_exits(base: Path, stage: Path, ownership: os.stat_result, process) -> None:
    """Pass an exact Windows process handle, independent of PID reuse."""
    import _winapi

    own_process = _winapi.GetCurrentProcess()
    handle = _winapi.DuplicateHandle(
        own_process, int(process._handle), own_process, 0, True, _winapi.DUPLICATE_SAME_ACCESS,
    )
    try:
        kwargs = _hidden_kwargs()
        kwargs["startupinfo"].lpAttributeList = {"handle_list": [handle]}
        subprocess.Popen(
            [str(base), "-I", "-S", "-B", "-c", _CLEANUP_VENV_AFTER_PROCESS,
             str(handle), str(stage), str(ownership.st_dev), str(ownership.st_ino)],
            cwd=str(ROOT), close_fds=True, **kwargs,
        )
    finally:
        _winapi.CloseHandle(handle)


def _running_from_update_venv() -> bool:
    return (sys.platform == "win32" and not (ROOT / "python" / "python.exe").exists()
            and _path_within(Path(sys.executable).resolve(), (ROOT / ".venv").resolve()))


def _handoff_venv_runner(args: argparse.Namespace) -> None:
    from tools.dependency_projection import file_tree, verified_system_base

    base = verified_system_base(Path(sys._base_executable), Path(sys.base_prefix))
    if _path_within(base, ROOT.resolve()):
        raise RuntimeError("The update runner's CPython base is inside the installation")
    stage = Path(tempfile.mkdtemp(prefix="obsidian_update_venv_")).resolve(strict=True)
    expected_root = _prepare_external_runtime_root(stage)
    owned = stage.lstat()
    transferred = False
    try:
        runtime = stage / "runner"
        proof = stage / "projection.json"
        _write_status("running", "Sichere externe Update-Runtime wird aufgebaut")
        result = run_bounded_capture(
            [str(base), "-I", "-S", "-B", str(ROOT / "tools/dependency_projection.py"),
             "--bootstrap-runner", "--root", str(runtime), "--lock", str(stage / "bootstrap.lock"),
             "--projection-proof", str(proof),
             "--pip-bootstrap-helper", str(ROOT / "tools/install_locked_dependencies.py")],
            cwd=str(ROOT), timeout=900, wrapper_python=str(base), **_hidden_kwargs(),
        )
        if result.returncode != 0:
            raise RuntimeError("Externe Update-Runtime konnte nicht verifiziert werden. "
                               + (result.stderr or result.stdout or "")[-600:])
        with proof.open("rb") as stream:
            raw = stream.read(UPDATE_STATUS_JSON_MAX_BYTES + 1)
        if len(raw) > UPDATE_STATUS_JSON_MAX_BYTES:
            raise RuntimeError("External update projection proof exceeds its size limit")
        _validate_external_runtime_location(stage, expected_root, runtime)
        actual = {path.relative_to(runtime).as_posix(): digest.hex()
                  for path, digest in file_tree(runtime).values()}
        if json.loads(raw) != actual:
            raise RuntimeError("External update runner differs from its approved file projection")
        interpreter = runtime / "Scripts" / "python.exe"
        _validate_external_runtime_location(stage, expected_root, interpreter)
        cmd = [str(interpreter), "-I", "-B", str(ROOT / "tools/update_launcher.py"),
               "--parent-pid", str(os.getpid()), "--remote", args.remote, "--branch", args.branch]
        if args.restart:
            cmd.append("--restart")
        if getattr(args, "progress_ui", False):
            cmd.append("--progress-ui")
        if getattr(args, "require_install_lease", False):
            cmd.append("--require-install-lease")
        successor = subprocess.Popen(cmd, cwd=str(ROOT), **_hidden_kwargs())
        transferred = True
        try:
            _append_log(f"Externer Update-Runner gestartet, pid={successor.pid}, parent pid={os.getpid()}")
            _cleanup_when_venv_runner_exits(base, stage, owned, successor)
        except Exception:
            try:
                _append_log(f"WARN: externe Update-Runtime bleibt zur sicheren Bereinigung erhalten: {stage}")
            except Exception:
                pass
    finally:
        if not transferred:
            _validate_external_runtime_location(stage, expected_root, stage)
            current = stage.lstat()
            if (current.st_dev, current.st_ino) == (owned.st_dev, owned.st_ino):
                shutil.rmtree(stage)


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        import psutil  # type: ignore

        return psutil.pid_exists(pid)
    except Exception:
        try:
            result = run_bounded_capture(
                ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
                cwd=str(ROOT),
                timeout=_TASKLIST_SCAN_TIMEOUT_SEC,
                max_output_bytes=_TASKLIST_SCAN_MAX_OUTPUT_BYTES,
                wrapper_python=sys.executable,
                **_hidden_kwargs(),
            )
        except Exception:
            # Parent death is a prerequisite for mutation. An unavailable
            # fallback scan therefore means "possibly alive", never "dead".
            return True
        if result.returncode != 0 or (result.stderr or "").strip():
            return True
        return re.search(
            rf"(?<![0-9]){re.escape(str(pid))}(?![0-9])",
            result.stdout or "",
        ) is not None


def _launcher_processes() -> list[str]:
    try:
        import psutil  # type: ignore
    except Exception:
        return _launcher_processes_via_cim()
    current = os.getpid()
    out: list[str] = []
    scan_incomplete = False
    saw_current_pid = False
    try:
        for proc in psutil.process_iter(
            ["pid", "name", "exe", "cmdline", "cwd"]
        ):
            try:
                pid = int(proc.info.get("pid") or 0)
                if pid == current:
                    saw_current_pid = True
                    continue
                if pid < 0:
                    scan_incomplete = True
                    continue
                if pid == 0:
                    continue
                raw_name = proc.info.get("name")
                raw_exe = proc.info.get("exe")
                raw_cmdline = proc.info.get("cmdline")
                raw_cwd = proc.info.get("cwd")
                name = str(raw_name or "").lower()
                exe_name = Path(str(raw_exe or "")).name.lower()
                cmd_exe_name = ""
                if isinstance(raw_cmdline, (list, tuple)) and raw_cmdline:
                    cmd_exe_name = Path(str(raw_cmdline[0])).name.lower()
                python_like = any(
                    re.fullmatch(r"python(?:w|[0-9.]*)?\.exe", value)
                    for value in (name, exe_name, cmd_exe_name)
                )
                if not isinstance(raw_cmdline, (list, tuple)):
                    if python_like or not (name or exe_name):
                        scan_incomplete = True
                    continue
                if not raw_cmdline and python_like:
                    scan_incomplete = True
                    continue
                cmdline = " ".join(raw_cmdline)
            except Exception:
                scan_incomplete = True
                continue
            if python_like and _cmdline_is_launcher(cmdline.lower(), raw_cwd):
                out.append(f"pid {pid}")
    except Exception:
        scan_incomplete = True
    if not saw_current_pid:
        scan_incomplete = True
    if scan_incomplete:
        try:
            fallback = _launcher_processes_via_cim()
        except _IncompleteLauncherScan as exc:
            exc.confirmed = tuple(dict.fromkeys((*out, *exc.confirmed)))
            raise
        return list(dict.fromkeys((*out, *fallback)))
    return out


def _cmdline_is_launcher(cmdline_lower: str, cwd: object = None) -> bool:
    compact = " ".join(cmdline_lower.replace("\\", "/").split())
    root_text = str(ROOT).replace("\\", "/").lower().rstrip("/") + "/"
    launcher_like = (
        "launcher.pyw" in compact
        or "setup_wizard.pyw" in compact
        or "-m launcher.main" in compact
        or "-m launcher/main" in compact
        or "-m launcher.supervisor" in compact
        or "-m launcher/supervisor" in compact
    )
    if not launcher_like:
        return False
    if root_text in compact:
        return True
    cwd_text = str(cwd or "").replace("\\", "/").lower().rstrip("/")
    root_dir = root_text.rstrip("/")
    if cwd_text != root_dir:
        return False
    return bool(
        "-m launcher.main" in compact
        or "-m launcher/main" in compact
        or "-m launcher.supervisor" in compact
        or "-m launcher/supervisor" in compact
        or re.search(r"(?:^|\s)[\"']?(?:launcher|setup_wizard)\.pyw(?:[\"']?(?:\s|$))", compact)
    )


def _launcher_processes_via_cim() -> list[str]:
    root = (
        str(ROOT).replace("\\", "/").lower().rstrip("/") + "/"
    ).replace("'", "''")
    script = (
        "$ErrorActionPreference='Stop'; "
        "$ProgressPreference='SilentlyContinue'; "
        f"$root='{root}'; "
        f"$current={os.getpid()}; "
        "$scanPid=$PID; "
        "$all=@(Get-CimInstance -ClassName Win32_Process "
        "-Property ProcessId,ParentProcessId,Name,CommandLine); "
        "$capturePid=[int](($all | Where-Object { "
        "$_.ProcessId -eq $scanPid } | Select-Object -First 1).ParentProcessId); "
        "if (-not ($all.ProcessId -contains $current) -or "
        "-not ($all.ProcessId -contains $scanPid) -or "
        "$capturePid -le 0 -or -not ($all.ProcessId -contains $capturePid)) { "
        "throw 'runtime process scan missing process-table anchor' }; "
        "$all | Where-Object { $_.ProcessId -gt 0 -and "
        "$_.ProcessId -ne $current -and $_.ProcessId -ne $scanPid -and "
        "$_.ProcessId -ne $capturePid } | "
        "ForEach-Object { "
        "$name=[string]$_.Name; $line=[string]$_.CommandLine; "
        "$nameLow=$name.ToLower(); "
        "$pythonLike=($nameLow -match '^python(?:w|[0-9.]*)?\\.exe$'); "
        "if (-not $name) { "
        "'runtime process scan unknown (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and [string]::IsNullOrWhiteSpace($line)) { "
        "'runtime process scan python unreadable (pid ' + $_.ProcessId + ')' "
        "} elseif ($pythonLike -and "
        "-not [string]::IsNullOrWhiteSpace($line)) { "
        "$norm=$line.ToLower().Replace('\\','/'); "
        "$launcherLike=($norm.Contains('launcher.pyw') -or "
        "$norm.Contains('setup_wizard.pyw') -or "
        "$norm.Contains('-m launcher.main') -or "
        "$norm.Contains('-m launcher.supervisor')); "
        "if ($launcherLike) { if ($norm.Contains($root)) { "
        "'pid ' + $_.ProcessId } else { "
        "'runtime process scan unknown (pid ' + $_.ProcessId + ')' } } } }; "
        "'runtime process scan ok (count ' + $all.Count + ')'"
    )
    try:
        result = _run_cim_process_scan(script)
    except Exception as exc:
        raise RuntimeError("launcher scan unavailable") from exc
    if result.returncode != 0:
        raise RuntimeError(
            f"launcher scan failed (returncode {result.returncode})"
        )
    if (result.stderr or "").strip():
        raise RuntimeError("launcher scan unavailable")
    lines = [
        line.strip()
        for line in (result.stdout or "").splitlines()
        if line.strip()
    ]
    count = cim_inventory_count(lines, footer="runtime process scan ok")
    if count is None:
        raise RuntimeError("launcher scan returned malformed CIM output")
    out: list[str] = []
    seen: set[int] = set()
    current = os.getpid()
    incomplete = False
    unreadable = set()
    for text in lines[:-1]:
        if re.fullmatch(
            r"runtime process scan unknown \(pid [1-9][0-9]*\)",
            text,
        ):
            incomplete = True
            continue
        gap = re.fullmatch(r"runtime process scan python unreadable \(pid ([1-9][0-9]*)\)", text)
        if gap:
            pid = int(gap.group(1))
            if pid == current or pid > 0xFFFFFFFF or pid in seen or pid in unreadable:
                raise RuntimeError("launcher scan returned malformed CIM output")
            unreadable.add(pid)
            continue
        match = re.fullmatch(r"pid ([1-9][0-9]*)", text)
        if match is None:
            raise RuntimeError("launcher scan returned malformed CIM output")
        pid = int(match.group(1))
        if pid == current or pid > 0xFFFFFFFF or pid in unreadable:
            raise RuntimeError("launcher scan returned malformed CIM output")
        if pid not in seen:
            seen.add(pid)
            out.append(text)
    if incomplete or unreadable:
        if unreadable and len(seen) + len(unreadable) + 3 > count:
            raise RuntimeError("launcher scan returned malformed CIM output")
        raise _IncompleteLauncherScan("launcher scan returned incomplete CIM output",
                                      confirmed=out, unreadable_python_only=not incomplete)
    return out


def _run_cim_process_scan(script: str) -> subprocess.CompletedProcess[str]:
    """Retry a failed capture or a scan that did not finish its inventory."""
    last_result: subprocess.CompletedProcess[str] | None = None
    last_error: BaseException | None = None
    for _attempt in range(_CIM_SCAN_ATTEMPTS):
        try:
            result = run_bounded_capture(
                ["powershell", "-NoProfile", "-Command", script],
                cwd=str(ROOT),
                timeout=_CIM_SCAN_TIMEOUT_SEC,
                max_output_bytes=_CIM_SCAN_MAX_OUTPUT_BYTES,
                wrapper_python=process_inventory_wrapper_python(),
                **_hidden_kwargs(),
            )
        except Exception as exc:
            last_error = exc
            continue
        last_result = result
        if result.returncode == 0 and not (result.stderr or "").strip():
            lines = (result.stdout or "").rstrip().splitlines()
            if cim_inventory_count(lines, footer="runtime process scan ok") is not None:
                return result
    if last_result is not None:
        return last_result
    assert last_error is not None
    raise last_error


def _wait_for_launcher_exit(parent_pid: int, timeout: float = 45.0, *, cross_setup=False) -> bool:
    """Return whether the updater must prove exclusion under its lifecycle lock."""
    deadline = time.monotonic() + timeout
    incomplete = None
    observed = set()
    require_install_lease = False
    while time.monotonic() < deadline:
        if not _pid_alive(parent_pid):
            try:
                active = _launcher_processes()
            except _IncompleteLauncherScan as exc:
                incomplete = exc
                active = exc.confirmed
                require_install_lease |= exc.unreadable_python_only
            else:
                incomplete = None
            # A previously identified direct launcher or wizard must actually
            # exit, even if its command line becomes unreadable.
            observed = {pid for pid in observed if _pid_alive(pid)}
            observed.update(int(item.removeprefix("pid ")) for item in active)
            if not active and not observed and time.monotonic() < deadline:
                if incomplete is None:
                    return require_install_lease
                if incomplete.unreadable_python_only:
                    if cross_setup:
                        raise incomplete
                    return True
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.5, remaining))
    if incomplete is not None and not incomplete.unreadable_python_only:
        raise incomplete
    raise RuntimeError(
        "Launcher wurde nicht vollstaendig beendet. Update abgebrochen; bitte Launcher schliessen."
    )


def _launcher_restart_command() -> list[str]:
    base = Path(sys._base_executable)
    for executable in (ROOT / "python/pythonw.exe", ROOT / ".venv/Scripts/pythonw.exe",
                       base.with_name("pythonw.exe"), base):
        if executable.is_file():
            return [str(executable), "-m", "launcher.supervisor"]
    raise RuntimeError("Kein Launcher-Interpreter gefunden.")


def _responsive_launcher_child(supervisor, children: dict[int, float]) -> int | None:
    import psutil
    import pywintypes
    import win32con
    import win32gui
    import win32process

    from core.version import APP_NAME
    responsive = []

    def inspect_window(window, _unused):
        try:
            _, pid = win32process.GetWindowThreadProcessId(window)
            if (pid in children and win32gui.IsWindowVisible(window)
                    and win32gui.GetWindowText(window).startswith(f"{APP_NAME} v")):
                win32gui.SendMessageTimeout(window, win32con.WM_NULL, 0, 0, win32con.SMTO_ABORTIFHUNG, 150)
                child = psutil.Process(pid)
                if (win32process.GetWindowThreadProcessId(window)[1] == pid
                        and child.create_time() == children[pid]
                        and any(parent == supervisor for parent in child.parents())):
                    responsive.append(pid)
        except (OSError, psutil.Error, pywintypes.error):
            pass
        return True

    win32gui.EnumWindows(inspect_window, None)
    return responsive[0] if responsive else None


def _restart_launcher(*, cross_setup_parent=None, update_parent=None) -> dict:
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    env.pop("PYTHONHOME", None)
    env["PYTHONNOUSERSITE"] = "1"
    process = None
    try:
        with process_start_guard(ROOT):
            parent = cross_setup_parent if cross_setup_parent is not None else update_parent
            if parent is not None:
                if _pid_alive(parent):
                    raise RuntimeError("Der bisherige Launcher läuft noch.")
                try:
                    active = _launcher_processes()
                except _IncompleteLauncherScan as exc:
                    if not exc.unreadable_python_only or exc.confirmed:
                        raise
                    if cross_setup_parent is not None:
                        from tools.reset_cross_risk_epoch import _first_live_install_lease as lease
                    else:
                        from tools.update_from_git import verified_install_lease as lease
                    # Release before the supervisor takes its shared handle.
                    # Keep the ordinary start guard through Popen.
                    with lease(ROOT):
                        active = []
                if active:
                    raise RuntimeError("Ein Launcher dieser Installation läuft bereits.")
            process = subprocess.Popen(_launcher_restart_command(), cwd=str(ROOT), env=env, **_hidden_kwargs())
        return _observe_launcher_restart(process)
    except Exception as exc:
        if process is None:
            raise
        return {"state": "unconfirmed", "supervisor_pid": process.pid,
                "message": f"Launcher-Neustart konnte nicht bestaetigt werden ({type(exc).__name__})."}


def _observe_launcher_restart(process) -> dict:
    import psutil

    result = {"supervisor_pid": process.pid}
    deadline = time.monotonic() + _LAUNCHER_RESTART_READY_TIMEOUT_SEC
    expected = ROOT / "launcher.pyw"
    candidate_pid = None
    previous_ready = None
    while time.monotonic() < deadline:
        code = process.poll()
        if code is not None:
            if candidate_pid is not None:
                result["launcher_pid"] = candidate_pid
            return {**result, "state": "failed", "exit_code": code,
                    "message": f"Launcher-Neustart beendet (Code {code})."}
        candidates = {}
        try:
            supervisor = psutil.Process(process.pid)
            for child in supervisor.children(recursive=True):
                try:
                    if any(Path(arg) == expected for arg in child.cmdline()[1:]):
                        candidates[child.pid] = child.create_time()
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
        except psutil.NoSuchProcess:
            continue
        ready = None
        if candidates:
            candidate_pid = next(iter(candidates))
            ready_pid = _responsive_launcher_child(supervisor, candidates)
            if ready_pid is not None:
                ready = ready_pid, candidates[ready_pid]
        if ready is not None and ready == previous_ready and process.poll() is None:
            return {**result, "state": "ready", "launcher_pid": ready[0],
                    "launcher_started_at": ready[1], "message": "Launcher neu gestartet."}
        previous_ready = ready
        time.sleep(0.1)
    if candidate_pid is not None:
        result["launcher_pid"] = candidate_pid
    return {**result, "state": "unconfirmed",
            "message": "Launcher-Neustart konnte noch nicht bestaetigt werden."}


def _record_restart(args: argparse.Namespace, outcome: dict, install_status: dict | None) -> None:
    args._progress_status = {**args._progress_status, "restart": outcome}
    try:
        if install_status is not None:
            current, preimage = _read_status_snapshot()
            if {key: value for key, value in current.items() if key != "restart"} == install_status:
                _publish_status({**current, "restart": outcome}, preimage=preimage)
        _append_log(outcome["message"])
    except Exception as exc:
        try:
            _append_log(f"Launcher-Neustartstatus konnte nicht gespeichert werden ({type(exc).__name__}).")
        except Exception:
            pass


def _run_update(*, require_install_lease=False) -> int:
    _write_status("running", "Sichere Update-Runtime wird vorbereitet")
    with tempfile.TemporaryDirectory(
        prefix="obsidian_update_python_",
        ignore_cleanup_errors=True,
    ) as tmp:
        update_python, runtime_copy = _external_update_python(Path(tmp))
        if runtime_copy is not None:
            _append_log(f"Nutze externe temporaere Update-Runtime: {runtime_copy}")
        _write_status("running", "Update wird installiert und verifiziert")
        external_venv = runtime_copy is None and _external_venv_console() == Path(update_python)
        flags = ["-I", "-B"] if external_venv else []
        cmd = [update_python, *flags, str(ROOT / "tools" / "update_from_git.py")]
        if require_install_lease:
            cmd.append("--require-install-lease")
        _append_log("Starte Update: " + " ".join(cmd))
        proc = run_bounded_capture(
            cmd,
            cwd=str(ROOT),
            timeout=7200,
            wrapper_python=update_python,
            **_hidden_kwargs(),
        )
    if Path(tmp).exists():
        _append_log(
            "WARN: temporaere Update-Runtime konnte nach dem verifizierten "
            "Update nicht vollstaendig entfernt werden; der installierte "
            "Produktstand bleibt gueltig."
        )
    if proc.stdout:
        _append_log("STDOUT:\n" + proc.stdout.rstrip())
    if proc.stderr:
        _append_log("STDERR:\n" + proc.stderr.rstrip())
    _append_log(f"Update-Prozess beendet mit Code {proc.returncode}")
    return int(proc.returncode)


def _read_status_snapshot() -> tuple[dict, tuple]:
    try:
        before = STATUS_PATH.lstat()
    except FileNotFoundError:
        return {}, (None, None)
    if not stat.S_ISREG(before.st_mode) or _is_reparse_path(STATUS_PATH, before):
        raise ValueError("update status is not a regular file")
    with STATUS_PATH.open("rb") as stream:
        opened = os.fstat(stream.fileno())
        raw = stream.read(UPDATE_STATUS_JSON_MAX_BYTES + 1)
        finished = os.fstat(stream.fileno())
    after = STATUS_PATH.lstat()
    if not all(_runtime_stat_matches(before, row) for row in (opened, finished, after)):
        raise RuntimeError("update status changed during read")
    if len(raw) > UPDATE_STATUS_JSON_MAX_BYTES:
        raise ValueError("update status JSON exceeds size limit")
    if len(raw) != before.st_size:
        raise RuntimeError("update status read did not contain the complete file")

    def unique_fields(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate update status field")
        return result

    def invalid_constant(value):
        raise ValueError(f"invalid update status constant {value}")

    data = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=unique_fields,
                      parse_constant=invalid_constant)
    status = data.get("status") if isinstance(data, dict) else None
    if not isinstance(status, str) or status not in {"running", "success", "failed"}:
        raise ValueError("invalid update status record")
    identity = (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
    return data, (identity, raw)


def _read_status() -> dict:
    try:
        return _read_status_snapshot()[0]
    except (OSError, ValueError, RuntimeError):
        return {}


def _finish_install_status(rc: int, before_update: tuple | None = None) -> dict | None:
    try:
        current, preimage = _read_status_snapshot()
        status = "success" if rc == 0 else "failed"
        if current.get("status") == status:
            if preimage == before_update:
                return None
            return {key: value for key, value in current.items() if key != "restart"}
        if current and current.get("status") != "running":
            return None
        message = "Update abgeschlossen" if rc == 0 else (
            f"Update fehlgeschlagen, Code {rc}. Siehe logs/update_last.log"
        )
        return _write_status(status, message, rc, snapshot=(current, preimage))
    except (OSError, ValueError, RuntimeError):
        # The updater's return code remains authoritative when disk status is unavailable.
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Obsidian update outside the launcher process.")
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--restart", action="store_true")
    parser.add_argument("--progress-ui", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--require-install-lease", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--remote", default="", help=argparse.SUPPRESS)
    parser.add_argument("--branch", default="", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.progress_ui:
        return _run_with_progress_window(args)
    return _main_impl(args)


def _main_impl(args: argparse.Namespace) -> int:
    launcher_exited = False
    handed_off = False
    install_status = None
    args._progress_status = {}
    try:
        _write_status(
            "running",
            "Update wird vorbereitet",
            remote=args.remote,
            branch=args.branch,
        )
        _append_log("=" * 72)
        _append_log(f"Runner gestartet, pid={os.getpid()}, parent pid={args.parent_pid}")
        if _wait_for_launcher_exit(args.parent_pid):
            args.require_install_lease = True
        launcher_exited = True
        if _running_from_update_venv():
            _handoff_venv_runner(args)
            handed_off = True
            return 0
        try:
            before_update = _read_status_snapshot()[1]
        except (OSError, ValueError, RuntimeError):
            before_update = None
        rc = (_run_update(require_install_lease=True)
              if getattr(args, "require_install_lease", False) else _run_update())
        if before_update is not None:
            install_status = _finish_install_status(rc, before_update)
        args._progress_status = install_status or {"status": "success" if rc == 0 else "failed"}
        return rc
    except Exception as exc:
        _append_log(f"FEHLER: {exc}")
        try:
            install_status = _write_status("failed", str(exc), 1)
        except Exception as status_exc:
            _append_log(
                "Fehlerstatus konnte nicht geschrieben werden: "
                f"{type(status_exc).__name__}: {status_exc}"
            )
        args._progress_status = install_status or {"status": "failed", "message": _redact_text(str(exc))}
        return 1
    finally:
        restart = args.restart and not handed_off
        marker_retained = True
        recovery_message = "Launcher-Neustart wegen Update-Recovery ausgesetzt."
        try:
            marker_retained = update_marker_exists(UPDATE_MARKER.parent)
        except Exception:
            recovery_message = "Launcher-Neustart ausgesetzt. Update-Marker ist nicht sicher pruefbar."
        if restart and launcher_exited and not marker_retained:
            _record_restart(args, {"state": "starting", "message": "Launcher startet neu."}, install_status)
            try:
                outcome = (_restart_launcher(update_parent=args.parent_pid)
                           if getattr(args, "require_install_lease", False) else _restart_launcher())
            except Exception as exc:
                outcome = {"state": "failed", "message": _redact_text(f"Launcher-Neustart fehlgeschlagen ({exc}).")}
            _record_restart(args, outcome, install_status)
        elif restart and not launcher_exited:
            _record_restart(args, {"state": "skipped", "message": "Der bisherige Launcher laeuft noch."},
                            install_status)
        elif restart:
            _record_restart(args, {"state": "skipped", "message": recovery_message}, install_status)


def _status_text(data: dict | None = None) -> str:
    data = _read_status() if data is None else data
    status = str(data.get("status") or "").strip()
    msg = str(data.get("message") or "").strip() or {
        "running": "Update laeuft ...",
        "success": "Update abgeschlossen.",
        "failed": "Update fehlgeschlagen.",
    }.get(status, "Update wird vorbereitet ...")
    restart = data.get("restart")
    if isinstance(restart, dict) and restart.get("message"):
        return f"{msg.rstrip('.')}. {restart['message']}"
    return msg


def _run_with_progress_window(args: argparse.Namespace) -> int:
    try:
        import queue
        import threading
        import tkinter as tk
        from tkinter import ttk
    except Exception:
        return _main_impl(args)

    done: "queue.Queue[tuple[int, dict | None]]" = queue.Queue(maxsize=1)
    completed_result: tuple[int, dict | None] | None = None
    generation = {
        "thread": None,
        "entered": globals()["threading"].Event(),
        "done": globals()["threading"].Event(),
        "result": None,
        "worker_error": None,
        "start_error": None,
    }

    def drain_generation(primary_error: BaseException | None = None):
        """Wait through secondary interruptions until worker ownership ends."""
        first_secondary = None
        noted: set[tuple[str, str, str]] = set()

        def record(context: str, error: BaseException) -> None:
            nonlocal first_secondary
            if first_secondary is None:
                first_secondary = error
            signature = (context, type(error).__name__, str(error)[:240])
            if primary_error is None or signature in noted or len(noted) >= 8:
                return
            noted.add(signature)
            try:
                primary_error.add_note(
                    f"{context}: {type(error).__name__}: {error}"
                )
            except BaseException:
                pass

        while not generation["done"].is_set():
            try:
                generation["done"].wait(timeout=0.25)
            except BaseException as exc:
                record("progress worker completion wait", exc)

        owned_thread = generation.get("thread")
        if type(owned_thread) is _STDLIB_THREAD_TYPE:
            while True:
                try:
                    owned_thread.join(timeout=0.25)
                except BaseException as exc:
                    record("progress worker final join", exc)
                    continue
                try:
                    if not owned_thread.is_alive():
                        break
                except BaseException as exc:
                    record("progress worker liveness check", exc)
        return first_secondary
    win = None
    try:
        win = tk.Tk()
        win.title("Obsidian Update")
        win.resizable(False, False)
        win.configure(bg="#10101a")

        width, height = 420, 130
        try:
            x = int((win.winfo_screenwidth() - width) / 2)
            y = int((win.winfo_screenheight() - height) / 2)
            win.geometry(f"{width}x{height}+{x}+{y}")
        except Exception:
            win.geometry(f"{width}x{height}")

        title = tk.Label(
            win,
            text="Obsidian wird aktualisiert",
            fg="#f4f2ff",
            bg="#10101a",
            font=("Segoe UI", 12, "bold"),
        )
        title.pack(anchor="w", padx=18, pady=(16, 6))
        label = tk.Label(
            win,
            text="Update wird vorbereitet ...",
            fg="#a9a3c8",
            bg="#10101a",
            font=("Segoe UI", 9),
            wraplength=380,
            justify="left",
        )
        label.pack(anchor="w", padx=18)
        bar = ttk.Progressbar(
            win,
            orient="horizontal",
            mode="indeterminate",
            length=380,
        )
        bar.pack(padx=18, pady=(14, 6))
        bar.start(12)
        update_done = {"value": False}
    except Exception as exc:
        if win is not None:
            try:
                win.destroy()
            except Exception:
                pass
        _append_log(
            "Progress-Fenster nicht verfuegbar; Update laeuft ohne UI weiter: "
            f"{type(exc).__name__}"
        )
        return _main_impl(args)

    def on_close() -> None:
        if not update_done["value"]:
            try:
                win.iconify()
            except Exception:
                pass
            return
        win.destroy()

    win.protocol("WM_DELETE_WINDOW", on_close)

    def worker() -> None:
        nonlocal completed_result
        rc = 1
        generation["entered"].set()
        try:
            rc = _main_impl(args)
        except BaseException as exc:
            generation["worker_error"] = exc
        finally:
            # Keep the authoritative result outside the notification queue as
            # well. Queue delivery is only a wakeup mechanism and must not be
            # the sole copy of a completed update outcome.
            completed_result = (int(rc), getattr(args, "_progress_status", None))
            generation["result"] = int(rc)
            try:
                done.put_nowait(completed_result)
            except Exception:
                pass
            generation["done"].set()

    def tick() -> None:
        try:
            completed = done.get_nowait()
        except queue.Empty:
            completed = completed_result
            if completed is None:
                try:
                    label.configure(text=_status_text(getattr(args, "_progress_status", None) or None))
                    win.after(400, tick)
                except Exception as exc:
                    _append_log(
                        "Progress-Fenster waehrend Updateanzeige ausgefallen: "
                        f"{type(exc).__name__}; Worker laeuft ohne UI weiter."
                    )
                    try:
                        win.destroy()
                    except Exception:
                        try:
                            win.quit()
                        except Exception:
                            pass
                return
        update_done["value"] = True
        try:
            bar.stop()
            _, progress_status = completed
            final_status = progress_status or _read_status()
            label.configure(text=_status_text(final_status))
            restart = final_status.get("restart")
            needs_notice = isinstance(restart, dict) and restart.get("state") in {"failed", "unconfirmed", "skipped"}
            win.after(6500 if needs_notice else 1200, win.destroy)
        except Exception as exc:
            _append_log(
                "Progress-Fenster nach Updateende ausgefallen: "
                f"{type(exc).__name__}; Ergebnis bleibt erhalten."
            )
            try:
                win.destroy()
            except Exception:
                try:
                    win.quit()
                except Exception:
                    pass

    try:
        worker_thread = threading.Thread(target=worker, daemon=False)
    except BaseException as constructor_error:
        generation["start_error"] = constructor_error
        try:
            win.destroy()
        except Exception:
            pass
        if generation["done"].is_set():
            if not isinstance(constructor_error, Exception):
                raise
            return int(generation["result"])
        if (
            isinstance(constructor_error, Exception)
            and threading.Thread is _STDLIB_THREAD_TYPE
        ):
            return _main_impl(args)
        drain_generation(constructor_error)
        if isinstance(constructor_error, Exception):
            return int(generation["result"])
        raise
    generation["thread"] = worker_thread
    try:
        worker_thread.start()
    except BaseException as start_error:
        generation["start_error"] = start_error
        if thread_definitely_never_started(worker_thread):
            generation["done"].set()
            try:
                win.destroy()
            except Exception:
                pass
            if isinstance(start_error, Exception):
                return _main_impl(args)
            raise
        if not isinstance(start_error, Exception):
            drain_generation(start_error)
            try:
                win.destroy()
            except Exception:
                pass
            raise
        _append_log(
            "Updateworker-Start meldete einen ambigen Fehler; "
            "warte auf das autoritative Worker-Ergebnis: "
            f"{type(start_error).__name__}"
        )
    win.after(200, tick)
    try:
        win.mainloop()
    except Exception:
        pass
    if generation["result"] is not None:
        return int(generation["result"])
    try:
        return done.get_nowait()[0]
    except Exception:
        # A broken/destroyed progress window does not stop a non-daemon update
        # worker. Wait explicitly for its authoritative result instead of
        # returning a stale status from an earlier update attempt.
        _append_log(
            "Progress-Fenster vor Updateende beendet; warte ohne UI auf "
            "den laufenden Updateprozess."
        )
        join_error = None
        try:
            worker_thread.join()
        except BaseException as exc:
            join_error = exc
        secondary = drain_generation(join_error)
        if join_error is not None and not isinstance(join_error, Exception):
            raise join_error
        if (
            join_error is None
            and secondary is not None
            and not isinstance(secondary, Exception)
        ):
            raise secondary
        if generation["result"] is not None:
            return int(generation["result"])
        data = _read_status()
        return 0 if data.get("status") == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
