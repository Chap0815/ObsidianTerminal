"""Read-only SQLite acquisition for observed SIM workers."""

from contextlib import nullcontext
import json
import os
import sqlite3
import sys
from tempfile import TemporaryDirectory
import time

from trading.file_paths import checked_path, io_path


MANAGED_SNAPSHOT_WORKSPACE_ENV = "TRADINGBOT_MANAGED_SIM_SNAPSHOT_WORKSPACE"
MANAGED_SNAPSHOT_WORKSPACE_PREFIX = ".observed-sim-worker-"
SNAPSHOT_COPY_DIRECTORY_PREFIX = ".observed-sim-snapshot-"


def local_snapshot_workspace(workspace):
    """Accept the launcher's scratch directory only after it owns the child."""
    if os.environ.get(MANAGED_SNAPSHOT_WORKSPACE_ENV) != "1":
        return workspace, None
    raw = sys.stdin.buffer.readline(65537)
    if not raw.endswith(b"\n"):
        raise ValueError("Managed SIM worker did not receive a scratch directory")
    path, identity = json.loads(raw)
    scratch = checked_path(path, label="managed SIM snapshot workspace")
    if (scratch.parent != workspace or not scratch.name.startswith(MANAGED_SNAPSHOT_WORKSPACE_PREFIX)
            or not io_path(scratch).is_dir() or type(identity) is not list or len(identity) != 2
            or any(type(part) is not int for part in identity)):
        raise ValueError("Managed SIM snapshot workspace must be a dedicated directory in the selected workspace")
    return scratch, tuple(identity)


def read_local_sim_snapshot(installation, workspace, consume, *, workspace_identity=None):
    """Call a SIM reader with a temporary committed installation snapshot."""
    from sqlite_snapshot import _identity, _owned_windows_delete_handle, _windows_file_lease, copy_sqlite_snapshot

    source = checked_path(installation / "data" / "trading_bot.db", label="installation journal")
    if not io_path(source).is_file():
        return {"state": "snapshot_unavailable"}

    def file_identity(info):
        if info.st_nlink != 1:
            raise ValueError("installation journal files must not be hard links")
        return _identity(info)

    def check_sidecars():
        for suffix in ("-wal", "-shm", "-journal"):
            try:
                info = io_path(source.with_name(source.name + suffix)).lstat()
            except FileNotFoundError:
                continue
            file_identity(info)

    workspace_guard = (nullcontext() if workspace_identity is None else
                       _owned_windows_delete_handle(workspace, workspace_identity, directory=True, remove=False))
    with workspace_guard, TemporaryDirectory(prefix=SNAPSHOT_COPY_DIRECTORY_PREFIX, dir=io_path(workspace)) as directory:
        root = checked_path(directory, label="local observed SIM snapshot")
        data = root / "data"
        io_path(data).mkdir()
        copy_timeout = 30.0
        copy_deadline = None
        try:
            expected = file_identity(io_path(source).lstat())
            with _windows_file_lease(source, access=0x80, share=3, creation=3) as lease:
                if file_identity(os.fstat(lease.fileno())) != expected:
                    return {"state": "snapshot_changed"}
                check_sidecars()
                copy_deadline = time.monotonic() + copy_timeout
                copy_sqlite_snapshot(source, data / "trading_bot.db", timeout=copy_timeout)
                if file_identity(io_path(source).lstat()) != expected:
                    return {"state": "snapshot_changed"}
                check_sidecars()
        except FileNotFoundError:
            if not io_path(source).is_file():
                return {"state": "snapshot_unavailable"}
            raise
        except TimeoutError:
            return {"state": "snapshot_read_budget", "limit_kind": "time"}
        except sqlite3.DatabaseError as exc:
            code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
            if code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                return {"state": "snapshot_busy"}
            if code in (sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB):
                return {"state": "snapshot_invalid"}
            if (code == sqlite3.SQLITE_INTERRUPT and copy_deadline is not None
                    and time.monotonic() >= copy_deadline):
                return {"state": "snapshot_read_budget", "limit_kind": "time"}
            if code == sqlite3.SQLITE_CANTOPEN and not io_path(source).is_file():
                return {"state": "snapshot_unavailable"}
            raise
        except OSError as exc:
            if getattr(exc, "winerror", None) in (32, 33):
                return {"state": "snapshot_busy"}
            raise
        return consume(root)
