"""Cross-process barrier between application starts and release updates."""

from __future__ import annotations

import os
import math
import stat
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import portalocker

UPDATE_MARKER_NAME = ".update_in_progress"
UPDATE_LOCK_RELATIVE = Path("logs") / ".update_lifecycle.lock"
DIRECT_ENTRYPOINT_WAIT_SEC = 5.0
INSTALL_LOCK_RELATIVE = Path("logs") / ".install_lifecycle.lock"
_RUNTIME_INSTALL_LOCK_HANDLES: dict[str, int] = {}
_RUNTIME_INSTALL_LOCK_GUARD = threading.Lock()


class UpdateInProgressError(RuntimeError):
    """Raised when an application start would overlap an update."""


def _path_is_reparse(path: Path) -> bool:
    try:
        if path.is_symlink() or path.is_junction():
            return True
        attributes = getattr(path.lstat(), "st_file_attributes", 0)
    except FileNotFoundError:
        return False
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(reparse_flag and attributes & reparse_flag)


def _assert_real_directory(path: Path, *, label: str) -> os.stat_result:
    try:
        info = path.lstat()
    except FileNotFoundError as exc:
        raise UpdateInProgressError(f"{label} fehlt: {path}") from exc
    if _path_is_reparse(path) or not stat.S_ISDIR(info.st_mode):
        raise UpdateInProgressError(
            f"{label} ist ein Link, Reparsepunkt oder kein Verzeichnis: {path}"
        )
    return info


def prepare_root_bound_lock_path(
    project_root: str | Path,
    relative_path: str | Path,
) -> Path:
    """Prepare one lock path without following links outside the runtime root."""
    root = Path(os.path.abspath(project_root))
    target = Path(os.path.abspath(root / Path(relative_path)))
    try:
        relative_parent = target.parent.relative_to(root)
    except ValueError as exc:
        raise UpdateInProgressError("Lock-Pfad verlaesst den Runtime-Root.") from exc
    _assert_real_directory(root, label="Runtime-Root")
    current = root
    for part in relative_parent.parts:
        current = current / part
        try:
            current.lstat()
        except FileNotFoundError:
            break
        _assert_real_directory(current, label="Lock-Verzeichnis")
    target.parent.mkdir(parents=True, exist_ok=True)
    current = root
    for part in relative_parent.parts:
        current = current / part
        _assert_real_directory(current, label="Lock-Verzeichnis")
    try:
        target.parent.resolve(strict=True).relative_to(root.resolve(strict=True))
    except (OSError, ValueError) as exc:
        raise UpdateInProgressError(
            "Lock-Verzeichnis liegt ausserhalb des Runtime-Roots."
        ) from exc
    try:
        target_info = target.lstat()
    except FileNotFoundError:
        return target
    if _path_is_reparse(target) or not stat.S_ISREG(target_info.st_mode):
        raise UpdateInProgressError(
            "Lock-Datei ist ein Link, Reparsepunkt oder keine regulaere Datei."
        )
    return target


def assert_root_bound_lock_handle(
    project_root: str | Path,
    relative_path: str | Path,
    handle,
) -> None:
    """Prove the acquired handle still names the validated root-bound file."""
    target = prepare_root_bound_lock_path(project_root, relative_path)
    try:
        opened = os.fstat(handle.fileno())
        current = target.stat(follow_symlinks=False)
    except (AttributeError, OSError) as exc:
        raise UpdateInProgressError(
            "Geoeffnete Lock-Datei konnte nicht identifiziert werden."
        ) from exc
    opened_identity = (opened.st_dev, opened.st_ino)
    current_identity = (current.st_dev, current.st_ino)
    if (
        opened_identity != current_identity
        or opened.st_ino == 0
        or not stat.S_ISREG(current.st_mode)
    ):
        raise UpdateInProgressError(
            "Lock-Pfad wurde waehrend des Acquire ausgetauscht."
        )


def _open_windows_install_presence(path: Path, *, exclusive: bool = False, create_missing: bool = False) -> int:
    from ctypes import POINTER, Structure, WinDLL, WinError, byref, c_void_p, get_last_error
    from ctypes import wintypes as win

    class FileInformation(Structure):
        _fields_ = [
            ('attributes', win.DWORD),
            ('created', win.FILETIME), ('accessed', win.FILETIME), ('written', win.FILETIME),
            ('volume', win.DWORD), ('size_high', win.DWORD), ('size_low', win.DWORD),
            ('links', win.DWORD), ('index_high', win.DWORD), ('index_low', win.DWORD),
        ]

    kernel = WinDLL('kernel32', use_last_error=True)
    open_file = kernel.CreateFileW
    open_file.argtypes = (win.LPCWSTR, win.DWORD, win.DWORD, win.LPVOID,
                          win.DWORD, win.DWORD, win.HANDLE)
    open_file.restype = win.HANDLE
    file_information = kernel.GetFileInformationByHandle
    file_information.argtypes = (win.HANDLE, POINTER(FileInformation))
    file_information.restype = win.BOOL
    close = kernel.CloseHandle
    close.argtypes = (win.HANDLE,)
    close.restype = win.BOOL

    directories = ((path.parent.parent, 'Runtime-Root'), (path.parent, 'Lock-Verzeichnis'))
    before = [_assert_real_directory(directory, label=label) for directory, label in directories]
    # GENERIC_READ + FILE_SHARE_READ allows other runtimes, but no exclusive
    # Setup/Uninstall opener. OPEN_ALWAYS inherits the installation's file ACL.
    # OPEN_REPARSE_POINT prevents the last path component from redirecting us.
    # With incomplete inventory, maintenance must find the existing runtime
    # file. An updater with complete inventory can create the shared lock
    # location for old installations, as the installer does.
    handle = open_file(str(path), 0x80000000, 0 if exclusive else 0x1,
                       None, 3 if exclusive and not create_missing else 4, 0x00200080, None)
    if handle in {None, c_void_p(-1).value}:
        raise WinError(get_last_error())
    try:
        info = FileInformation()
        if not file_information(handle, byref(info)):
            raise WinError(get_last_error())
        if info.attributes & 0x410 or info.links != 1:
            raise UpdateInProgressError('Installationssperre ist keine eindeutige regulaere Datei.')
        for (directory, label), expected in zip(directories, before):
            current_directory = _assert_real_directory(directory, label=label)
            if (not expected.st_ino
                    or (expected.st_dev, expected.st_ino) != (current_directory.st_dev, current_directory.st_ino)):
                raise UpdateInProgressError(f'{label} wurde beim Öffnen der Installationssperre ausgetauscht.')
        current = path.stat(follow_symlinks=False)
        index = (info.index_high << 32) | info.index_low
        # BY_HANDLE_FILE_INFORMATION carries only the low DWORD of the
        # 64-bit NTFS volume serial reported by Python 3.12.
        if not index or (current.st_dev & 0xffffffff, current.st_ino) != (info.volume, index):
            raise UpdateInProgressError('Installationssperre wurde beim Öffnen ausgetauscht.')
    except BaseException:
        close(handle)
        raise
    return handle


@contextmanager
def exclusive_install_presence(project_root: str | Path, *, create_missing: bool = False) -> Iterator[None]:
    """Exclude every Windows runtime holding the shared installation file."""
    if sys.platform != "win32":
        raise UpdateInProgressError("Windows-Installationssperre nicht verfügbar.")
    import _winapi

    try:
        path = prepare_root_bound_lock_path(project_root, INSTALL_LOCK_RELATIVE)
        handle = _open_windows_install_presence(path, exclusive=True, create_missing=create_missing)
    except OSError as exc:
        raise UpdateInProgressError("Installationssperre belegt oder nicht verfügbar.") from exc
    try:
        yield
    finally:
        _winapi.CloseHandle(handle)


def ensure_runtime_install_lock(project_root: str | Path) -> int | None:
    """Hold shared Windows runtime presence for the installation until exit."""
    if sys.platform != 'win32':
        return None
    try:
        root = Path(project_root).resolve(strict=True)
        key = str(root)
        with _RUNTIME_INSTALL_LOCK_GUARD:
            if key not in _RUNTIME_INSTALL_LOCK_HANDLES:
                path = prepare_root_bound_lock_path(root, INSTALL_LOCK_RELATIVE)
                _RUNTIME_INSTALL_LOCK_HANDLES[key] = _open_windows_install_presence(path)
            return _RUNTIME_INSTALL_LOCK_HANDLES[key]
    except OSError as exc:
        if getattr(exc, "winerror", None) == 32:
            raise UpdateInProgressError(
                'Setup oder Deinstallation laeuft; Runtime-Start wurde abgebrochen.'
            ) from exc
        raise UpdateInProgressError(
            'Installationssperre konnte nicht sicher erworben werden.'
        ) from exc


def update_marker_path(project_root: str | Path) -> Path:
    return Path(project_root) / UPDATE_MARKER_NAME


def update_marker_exists(project_root: str | Path) -> bool:
    """Check marker presence without treating access failures as absence."""
    marker = update_marker_path(project_root)
    try:
        marker.lstat()
    except FileNotFoundError:
        return False
    except OSError as exc:
        raise UpdateInProgressError(
            "Update-Marker ist nicht sicher pruefbar; Prozessstart abgebrochen."
        ) from exc
    return True


@contextmanager
def update_lifecycle_lock(
    project_root: str | Path,
    *,
    fail_when_locked: bool = False,
    timeout: float = 5.0,
) -> Iterator[None]:
    """Serialize update claims with the final process-spawn boundary."""
    if type(fail_when_locked) is not bool:
        raise UpdateInProgressError("Ungueltiger fail_when_locked-Parameter.")
    if type(timeout) not in (int, float):
        raise UpdateInProgressError("Ungueltiger timeout-Parameter.")
    try:
        timeout_value = float(timeout)
    except (ValueError, OverflowError) as exc:
        raise UpdateInProgressError("Ungueltiger timeout-Parameter.") from exc
    if not math.isfinite(timeout_value):
        raise UpdateInProgressError("Ungueltiger timeout-Parameter.")
    root = Path(project_root)
    lock: portalocker.Lock | None = None
    try:
        lock_path = prepare_root_bound_lock_path(root, UPDATE_LOCK_RELATIVE)
        lock = portalocker.Lock(
            str(lock_path),
            mode="a+",
            timeout=max(0.0, timeout_value),
            check_interval=0.05,
            fail_when_locked=fail_when_locked,
        )
        handle = lock.acquire()
        assert_root_bound_lock_handle(root, UPDATE_LOCK_RELATIVE, handle)
    except (portalocker.LockException, OSError, UpdateInProgressError) as exc:
        if lock is not None:
            try:
                lock.release()
            except (portalocker.LockException, OSError) as release_exc:
                raise UpdateInProgressError(
                    "Unsichere Lock-Datei konnte nicht freigegeben werden."
                ) from release_exc
        raise UpdateInProgressError(
            "Update-/Start-Sperre ist belegt oder nicht sicher verfuegbar."
        ) from exc
    try:
        yield
    finally:
        if lock is not None:
            lock.release()


@contextmanager
def process_start_guard(project_root: str | Path) -> Iterator[None]:
    """Hold the lifecycle lock from marker validation through process spawn."""
    root = Path(project_root)
    if update_marker_exists(root):
        raise UpdateInProgressError(
            "Update laeuft oder erfordert Recovery; Prozessstart abgebrochen."
        )
    with update_lifecycle_lock(
        root,
        fail_when_locked=True,
        timeout=0.0,
    ):
        if update_marker_exists(root):
            raise UpdateInProgressError(
                "Update laeuft oder erfordert Recovery; Prozessstart abgebrochen."
            )
        yield


def assert_process_start_allowed(project_root: str | Path) -> None:
    """Validate a child entrypoint, allowing its parent's brief spawn lock."""
    root = Path(project_root)
    if update_marker_exists(root):
        raise UpdateInProgressError(
            "Update laeuft oder erfordert Recovery; Prozessstart abgebrochen."
        )
    ensure_runtime_install_lock(root)
    with update_lifecycle_lock(
        root,
        fail_when_locked=False,
        timeout=DIRECT_ENTRYPOINT_WAIT_SEC,
    ):
        if update_marker_exists(root):
            raise UpdateInProgressError(
                "Update laeuft oder erfordert Recovery; Prozessstart abgebrochen."
            )
