"""Connection-local SQLite safeguards; safe to import from recovery tools."""
from __future__ import annotations

import sqlite3
import math
import os
from pathlib import Path
import stat
import time
from urllib.parse import parse_qs, urlsplit
from urllib.request import url2pathname


class SQLiteWritePolicyError(sqlite3.OperationalError):
    """A handle cannot satisfy the supported original write policy."""


class SQLiteMigrationRequired(SQLiteWritePolicyError):
    """An existing WAL database needs a separate authorized migration."""


def sqlite_wal_reset_affected(version=None) -> bool:
    """Known release families only; this check does not patch the engine."""
    parts = sqlite3.sqlite_version_info if version is None else version
    if (type(parts) is not tuple or len(parts) != 3
            or any(type(value) is not int or value < 0 for value in parts)):
        raise SQLiteWritePolicyError('SQLite engine version is unavailable')
    if parts < (3, 7, 0) or parts >= (3, 51, 3):
        return False
    return not ((3, 44, 6) <= parts < (3, 45, 0)
                or (3, 50, 7) <= parts < (3, 51, 0))


def remaining_sqlite_timeout(deadline: float) -> float:
    if type(deadline) not in (int, float) or not math.isfinite(deadline):
        raise ValueError('invalid SQLite monotonic deadline')
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('SQLite operation deadline exhausted')
    return remaining


def apply_remaining_busy_timeout(connection, deadline: float, *, busy_timeout_cap=None) -> None:
    remaining = remaining_sqlite_timeout(deadline)
    if busy_timeout_cap is not None:
        if (type(busy_timeout_cap) not in (int, float)
                or not math.isfinite(busy_timeout_cap) or busy_timeout_cap <= 0):
            raise ValueError('invalid SQLite busy-timeout cap')
        remaining = min(remaining, busy_timeout_cap)
    milliseconds = min(2**31 - 1, int(remaining * 1000))
    connection.execute(f'PRAGMA busy_timeout={milliseconds}')
    remaining_sqlite_timeout(deadline)


def execute_sqlite_before_deadline(connection, deadline, statement, parameters=()):
    apply_remaining_busy_timeout(connection, deadline)
    cursor = connection.execute(statement, parameters)
    remaining_sqlite_timeout(deadline)
    return cursor


def commit_sqlite_before_deadline(connection, deadline):
    apply_remaining_busy_timeout(connection, deadline)
    connection.commit()
    remaining_sqlite_timeout(deadline)


def retry_sqlite_busy_before_deadline(connection, deadline, operation, *, in_transaction,
                                      check_completion_deadline=True):
    """Retry exact SQLITE_BUSY, optionally returning an irreversible success first."""
    if type(check_completion_deadline) is not bool:
        raise SQLiteWritePolicyError('invalid SQLite completion deadline policy')
    remaining_sqlite_timeout(deadline)
    if connection.in_transaction != in_transaction:
        raise SQLiteWritePolicyError('SQLite operation has unexpected transaction state')
    # Native busy sleeps can cumulatively overshoot a short caller budget.
    connection.execute('PRAGMA busy_timeout=0')
    while True:
        remaining_sqlite_timeout(deadline)
        try:
            result = operation()
        except sqlite3.OperationalError as error:
            if (getattr(error, 'sqlite_errorcode', None) != sqlite3.SQLITE_BUSY
                    or connection.in_transaction != in_transaction):
                raise
            time.sleep(min(0.025, remaining_sqlite_timeout(deadline)))
        else:
            if check_completion_deadline:
                remaining_sqlite_timeout(deadline)
            return result


def rollback_sqlite_without_wait(connection):
    """Release this owned transaction without starting a fresh lock wait."""
    errors = []
    # Preparation faults must not skip the actual rollback of an owned writer.
    for action in (lambda: connection.set_progress_handler(None, 0),
                   lambda: connection.execute('PRAGMA busy_timeout=0'),
                   connection.rollback):
        try:
            action()
        except BaseException as error:
            errors.append(error)
    if errors:
        primary = errors.pop(0)
        for error in errors:
            primary.add_note('SQLite rollback cleanup: ' + type(error).__name__)
        raise primary


def _write_database_path(database, uri):
    value = os.fspath(database)
    if type(value) is not str or not value or value == ':memory:':
        raise SQLiteWritePolicyError('SQLite write policy requires a persistent file')
    if not uri or not value.startswith('file:'):
        return Path(value)
    parsed = urlsplit(value)
    params = parse_qs(parsed.query, strict_parsing=True)
    keys = set(params)
    if (parsed.scheme != 'file' or parsed.netloc or parsed.fragment
            or keys not in ({'mode'}, {'mode', 'vfs'})
            or params.get('mode') not in (['rw'], ['rwc'])
            or 'vfs' in params and (os.name != 'nt' or params['vfs'] != ['win32-longpath'])):
        raise SQLiteWritePolicyError('unsupported SQLite write URI')
    return Path(url2pathname(parsed.path))


def _preflight_write_file(path: Path, deadline: float) -> None:
    """Bounded admission, never checkpoint or rewrite an existing WAL file."""
    remaining_sqlite_timeout(deadline)
    try:
        info = path.lstat()
    except FileNotFoundError:
        info = None
    if info is not None and (not stat.S_ISREG(info.st_mode) or path.is_symlink()
            or getattr(info, 'st_file_attributes', 0) & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0)):
        raise SQLiteWritePolicyError('SQLite write target is not a regular file')
    if info is not None and info.st_nlink != 1:
        raise SQLiteWritePolicyError('SQLite write target has an unexpected hard link count')
    header = b''
    if info is not None:
        with path.open('rb') as stream:
            header = stream.read(100)
    remaining_sqlite_timeout(deadline)
    if header:
        if len(header) < 20 or header[:16] != b'SQLite format 3\x00':
            raise SQLiteWritePolicyError('SQLite write target has no supported header')
        if header[18] == 2 or header[19] == 2:
            raise SQLiteMigrationRequired('existing SQLite WAL requires separate migration')
    for suffix in ('-journal', '-wal', '-shm'):
        candidate = path.with_name(path.name + suffix)
        try:
            sidecar = candidate.lstat()
        except FileNotFoundError:
            continue
        if (not stat.S_ISREG(sidecar.st_mode) or candidate.is_symlink()
                or getattr(sidecar, 'st_file_attributes', 0) & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0)):
            raise SQLiteWritePolicyError('SQLite journal sidecar is not a regular file')
        if sidecar.st_nlink != 1:
            raise SQLiteWritePolicyError('SQLite journal sidecar has an unexpected hard link count')
        if suffix != '-journal' and sidecar.st_size:
            raise SQLiteMigrationRequired('existing SQLite WAL sidecars require separate migration')
    remaining_sqlite_timeout(deadline)


def _close_write_failure(connection, primary):
    try:
        connection.close()
    except BaseException as cleanup:
        try:
            primary.add_note('close SQLite write-policy handle failed: ' + type(cleanup).__name__)
        except BaseException:
            pass


def _read_policy_pragma(connection, statement, deadline, retry_busy, busy_timeout_cap=None):
    if retry_busy:
        return retry_sqlite_busy_before_deadline(
            connection, deadline, lambda: connection.execute(statement).fetchone(),
            in_transaction=False,
        )
    if deadline is not None:
        if busy_timeout_cap is None:
            apply_remaining_busy_timeout(connection, deadline)
        else:
            apply_remaining_busy_timeout(connection, deadline, busy_timeout_cap=busy_timeout_cap)
    return connection.execute(statement).fetchone()


def require_sqlite_rw_policy(connection, *, deadline=None, close_on_failure=True,
                             busy_timeout_cap=None, retry_busy=False):
    """Require DELETE/EXTRA without converting a pre-existing journal mode.

    The caller's actual SQLite/VFS/OS remain responsible for synchronization.
    This is not an engine upgrade or a universal power-loss guarantee.
    An explicit busy cap is independent of, and never renews, the deadline.
    """
    try:
        if busy_timeout_cap is not None and deadline is None:
            raise ValueError('SQLite busy-timeout cap requires an absolute deadline')
        if retry_busy and deadline is None:
            raise ValueError('SQLite busy retry requires an absolute deadline')
        if connection.in_transaction:
            raise SQLiteWritePolicyError('SQLite write policy requires an idle handle')
        row = _read_policy_pragma(
            connection, 'PRAGMA main.journal_mode', deadline, retry_busy, busy_timeout_cap,
        )
        mode = row[0] if row is not None else None
        if mode == 'wal':
            raise SQLiteMigrationRequired('existing SQLite WAL requires separate migration')
        if mode != 'delete':
            raise SQLiteWritePolicyError('SQLite write policy requires DELETE journal mode')
        row = _read_policy_pragma(
            connection, 'PRAGMA main.synchronous', deadline, retry_busy, busy_timeout_cap,
        )
        if row is None or type(row[0]) is not int or not 0 <= row[0] <= 3:
            raise SQLiteWritePolicyError('SQLite synchronous setting is unavailable')
        if row[0] != 3:
            if retry_busy:
                retry_sqlite_busy_before_deadline(
                    connection, deadline, lambda: connection.execute('PRAGMA main.synchronous=EXTRA'),
                    in_transaction=False,
                )
            else:
                connection.execute('PRAGMA main.synchronous=EXTRA')
        if deadline is not None:
            remaining_sqlite_timeout(deadline)
        confirmed = _read_policy_pragma(
            connection, 'PRAGMA main.synchronous', deadline if retry_busy else None, retry_busy,
        )
        if confirmed is None or type(confirmed[0]) is not int or confirmed[0] != 3:
            raise SQLiteWritePolicyError('SQLite EXTRA synchronous mode could not be confirmed')
    except BaseException as primary:
        if close_on_failure:
            _close_write_failure(connection, primary)
        raise
    return connection


def _connection_safety_options():
    return (
        (sqlite3.SQLITE_DBCONFIG_DEFENSIVE, True),
        (sqlite3.SQLITE_DBCONFIG_TRUSTED_SCHEMA, False),
    )


def verify_sqlite_connection_hardening(connection):
    """Check connection-local safeguards without running SQL or changing the handle."""
    for option, expected in _connection_safety_options():
        if connection.getconfig(option) is not expected:
            raise SQLiteWritePolicyError("SQLite handle lost required connection hardening")


def verify_sqlite_rw_policy(connection, *, deadline=None, retry_busy=False):
    """Check a retained handle without changing an active transaction."""
    if deadline is not None or retry_busy:
        remaining_sqlite_timeout(deadline)
    verify_sqlite_connection_hardening(connection)
    row = _read_policy_pragma(connection, 'PRAGMA main.journal_mode', deadline, retry_busy)
    mode = row[0] if row is not None else None
    if mode == 'wal':
        raise SQLiteMigrationRequired('existing SQLite WAL requires separate migration')
    if mode != 'delete':
        raise SQLiteWritePolicyError('SQLite write policy requires DELETE journal mode')
    row = _read_policy_pragma(connection, 'PRAGMA main.synchronous', deadline, retry_busy)
    if row is None or type(row[0]) is not int or row[0] != 3:
        raise SQLiteWritePolicyError('SQLite write handle lost EXTRA synchronous mode')
    if deadline is not None:
        remaining_sqlite_timeout(deadline)
    return mode, row[0]


def open_sqlite_rw(database, *, timeout=5.0, uri=False, check_same_thread=True, deadline=None,
                   on_open=None, close_on_failure=True, setup_timeout=None, retry_busy=False):
    """Open one native RW handle under the bounded DELETE/EXTRA policy.

    Opt-in setup_timeout bounds this setup once while timeout remains a separate
    lock-wait cap. It cannot be combined with an explicit deadline. Without this
    option the existing timeout/deadline behavior is unchanged. Deadline checks
    are cooperative; they do not interrupt a blocking filesystem/native call.

    Lifecycle owners may register the native handle before setup and retain
    cleanup responsibility, as with harden_sqlite_connection(close_on_failure=False).
    With retry_busy, policy statements retry contention on this same idle
    handle under the setup deadline.
    """
    if (type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
            or type(uri) is not bool or type(check_same_thread) is not bool
            or type(retry_busy) is not bool
            or type(close_on_failure) is not bool or on_open is not None and not callable(on_open)
            or not close_on_failure and on_open is None
            or setup_timeout is not None and (type(setup_timeout) not in (int, float)
                or not math.isfinite(setup_timeout) or setup_timeout <= 0 or deadline is not None)):
        raise ValueError('invalid SQLite write opener options')
    if deadline is None:
        deadline = time.monotonic() + (timeout if setup_timeout is None else setup_timeout)
    remaining_sqlite_timeout(deadline)
    path = _write_database_path(database, uri)
    _preflight_write_file(path, deadline)
    connection = sqlite3.connect(database, timeout=min(timeout, remaining_sqlite_timeout(deadline)),
        uri=uri, check_same_thread=check_same_thread)
    try:
        if on_open is not None:
            on_open(connection)
        harden_sqlite_connection(connection, close_on_failure=False)
        if retry_busy:
            require_sqlite_rw_policy(connection, deadline=deadline, close_on_failure=False,
                                     retry_busy=True)
        elif setup_timeout is None:
            require_sqlite_rw_policy(connection, deadline=deadline, close_on_failure=False)
        else:
            require_sqlite_rw_policy(connection, deadline=deadline, close_on_failure=False,
                                     busy_timeout_cap=timeout)
            remaining_sqlite_timeout(deadline)
    except BaseException as primary:
        if close_on_failure:
            _close_write_failure(connection, primary)
        raise
    return connection


def harden_sqlite_connection(
    connection: sqlite3.Connection, *, close_on_failure: bool = True
) -> sqlite3.Connection:
    """Harden a newly opened handle before SQL, or close it and fail closed.

    These settings reduce unsafe SQL/schema capabilities. They do not patch
    SQLite itself or make an attacker-supplied database safe to open. Existing
    lifecycle owners may retain cleanup responsibility with close_on_failure=False.
    """
    try:
        for option, expected in _connection_safety_options():
            connection.setconfig(option, expected)
            if connection.getconfig(option) is not expected:
                raise sqlite3.OperationalError("SQLite connection safety setting was not applied")
    except BaseException as setup_error:
        if not close_on_failure:
            raise
        try:
            connection.close()
        except BaseException as close_error:
            try:
                setup_error.add_note(
                    "close SQLite handle after safety setup failure: "
                    f"{type(close_error).__name__}"
                )
            except BaseException:
                # Even a failing exception annotation must preserve setup_error.
                pass
        raise
    return connection


def open_sqlite_schema_reference() -> sqlite3.Connection:
    """Open a private, hardened in-memory database for reference DDL."""
    return harden_sqlite_connection(sqlite3.connect(":memory:"))
