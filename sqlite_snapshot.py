"""Fresh private SQLite snapshots; never migrate a pre-existing WAL database.

The native copy may copy a source WAL header. Only this builder's newly created,
unpublished, exclusively locked destination may normalize that copied format.
Historical source facts and witnesses are never changed or upgraded.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import math
import os
import sqlite3
import stat
import time
from uuid import uuid4

from sqlite_safety import (
    SQLiteWritePolicyError, harden_sqlite_connection, open_sqlite_rw,
    verify_sqlite_rw_policy, remaining_sqlite_timeout, execute_sqlite_before_deadline,
    commit_sqlite_before_deadline,
)
from trading.file_paths import checked_path, io_path, sqlite_file_uri


def _identity(info, *, directory=False):
    valid_type = stat.S_ISDIR if directory else stat.S_ISREG
    if (not valid_type(info.st_mode) or not info.st_ino
            or getattr(info, 'st_file_attributes', 0)
               & getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)):
        kind = 'directory' if directory else 'file'
        raise SQLiteWritePolicyError(f'snapshot needs a regular owned {kind} identity')
    return info.st_dev, info.st_ino


def _same_path_identity(path, expected):
    if _identity(io_path(path).lstat()) != expected:
        raise SQLiteWritePolicyError('new snapshot file identity changed')


def _require_empty_target_namespace(target, *, include_main=True):
    """Foreign recovery files are occupied names, including empty files/links."""
    for suffix in (('',) if include_main else ()) + ('-wal', '-shm', '-journal'):
        path = io_path(target.with_name(target.name + suffix))
        try:
            path.lstat()
        except FileNotFoundError:
            continue
        if not suffix:
            raise FileExistsError('snapshot target already exists')
        raise SQLiteWritePolicyError('snapshot target has pre-existing recovery material')


def _windows_file_lease(path, *, access, share, creation):
    import ctypes
    from ctypes import wintypes
    import msvcrt
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    handle = create(str(io_path(path)), access, share, None, creation, 0x00200000, None)
    if not handle or int(handle) == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        descriptor = msvcrt.open_osfhandle(int(handle), os.O_RDONLY)
    except BaseException as primary:
        close = kernel.CloseHandle
        close.argtypes = [wintypes.HANDLE]
        close.restype = wintypes.BOOL
        if not close(handle):
            primary.add_note('snapshot lease handle close failed')
        raise
    try:
        return os.fdopen(descriptor, 'rb', buffering=0)
    except BaseException as primary:
        try:
            os.close(descriptor)
        except BaseException as cleanup:
            primary.add_note('snapshot descriptor close: ' + type(cleanup).__name__)
        raise


def _digest_file(handle, deadline):
    result = hashlib.sha256()
    handle.seek(0)
    while True:
        remaining_sqlite_timeout(deadline)
        block = handle.read(1024 * 1024)
        if not block:
            return result.digest()
        result.update(block)


@contextmanager
def _owned_windows_delete_handle(path, expected, *, directory=False, remove=True, links=None,
                                 remove_on_error=True):
    """Bind the native object and optionally delete it through that same handle."""
    import ctypes
    from ctypes import wintypes
    import msvcrt

    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                       wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    disposition = kernel.SetFileInformationByHandle
    disposition.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
    disposition.restype = wintypes.BOOL
    close = kernel.CloseHandle
    close.argtypes = [wintypes.HANDLE]
    close.restype = wintypes.BOOL
    # Do not share deletion/replacement. Directories permit ordinary child I/O.
    flags = 0x02200000 if directory else 0x00200000
    handle = create(str(io_path(path)), 0x80010080, 3 if directory else 1, None, 3, flags, None)
    if not handle or int(handle) == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    descriptor, owned, primary = None, False, None
    try:
        descriptor = msvcrt.open_osfhandle(int(handle), os.O_RDONLY)
        info = os.fstat(descriptor)
        if (_identity(info, directory=directory) != expected
                or (links is not None and info.st_nlink != links)):
            kind = 'directory' if directory else 'file'
            raise SQLiteWritePolicyError(f'snapshot cleanup refuses a substituted {kind}')
        owned = True
        yield descriptor
    except BaseException as error:
        primary = error
        raise
    finally:
        errors = []
        if owned and remove and (primary is None or (remove_on_error and not directory)):
            delete = wintypes.BOOL(True)
            if not disposition(handle, 4, ctypes.byref(delete), ctypes.sizeof(delete)):
                errors.append(ctypes.WinError(ctypes.get_last_error()))
        try:
            if descriptor is not None:
                os.close(descriptor)
            elif not close(handle):
                raise ctypes.WinError(ctypes.get_last_error())
        except BaseException as error:
            errors.append(error)
        if errors:
            if primary is None:
                primary = errors.pop(0)
                for error in errors:
                    primary.add_note('snapshot handle cleanup: ' + type(error).__name__)
                raise primary
            for error in errors:
                primary.add_note('snapshot handle cleanup: ' + type(error).__name__)


def copy_sqlite_snapshot(source_path, destination_path, *, timeout=30.0):
    """Copy a true RO source to a verified closed no-clobber new destination.

    Current publication ownership is qualified on the supported Windows host.
    An unsupported platform cannot fall back to a racy stat/unlink protocol.
    Progress observes time only and never accesses the destination connection.
    """
    if os.name != 'nt':
        raise SQLiteWritePolicyError('snapshot publication ownership requires the supported Windows lease')
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 120:
        raise ValueError('invalid native snapshot deadline')
    deadline = time.monotonic() + timeout
    source_path = checked_path(source_path, label='snapshot source')
    target = checked_path(destination_path, label='new snapshot target')
    _require_empty_target_namespace(target)
    if not io_path(source_path).is_file():
        raise FileNotFoundError('snapshot source is unavailable')
    temporary = target.with_name('.sqlite-copy-' + uuid4().hex + '.tmp')
    lease = guard = source = destination = reader = None
    expected, primary, stage_deleted = None, None, False
    published = False
    try:
        # Attribute-only CREATE_NEW lease blocks replacement while allowing the
        # sole native SQLite writer. It need not retain ordinary WRITE access.
        lease = _windows_file_lease(temporary, access=0x80, share=3, creation=1)
        expected = _identity(os.fstat(lease.fileno()))
        if expected == _identity(io_path(source_path).stat()):
            raise SQLiteWritePolicyError('snapshot source and new destination alias')
        _same_path_identity(temporary, expected)
        destination = open_sqlite_rw(sqlite_file_uri(temporary, mode='rw'), uri=True,
            timeout=min(timeout, remaining_sqlite_timeout(deadline)), deadline=deadline)
        if execute_sqlite_before_deadline(destination, deadline,
                'PRAGMA locking_mode=EXCLUSIVE').fetchone() != ('exclusive',):
            raise SQLiteWritePolicyError('new snapshot exclusive locking is unavailable')
        execute_sqlite_before_deadline(destination, deadline, 'BEGIN EXCLUSIVE')
        execute_sqlite_before_deadline(destination, deadline,
            'CREATE TABLE _new_snapshot_ownership_probe(value INTEGER)')
        commit_sqlite_before_deadline(destination, deadline)
        if destination.in_transaction:
            raise SQLiteWritePolicyError('native backup destination is not idle')
        verify_sqlite_rw_policy(destination, deadline=deadline)
        source = harden_sqlite_connection(sqlite3.connect(sqlite_file_uri(source_path, mode='ro'),
            uri=True, timeout=min(timeout, remaining_sqlite_timeout(deadline))))
        source.execute('PRAGMA query_only=ON')
        source.execute('PRAGMA busy_timeout=25')
        destination.execute('PRAGMA busy_timeout=25')
        if source.execute('PRAGMA query_only').fetchone() != (1,):
            raise SQLiteWritePolicyError('snapshot source is not query-only')

        def progress(_status, _remaining, _total):
            remaining_sqlite_timeout(deadline)

        # No destination API may run until this native backup call has finished.
        source.backup(destination, pages=128, progress=progress, sleep=.005)
        remaining_sqlite_timeout(deadline)
        # Backup has finished. The verification scans may now use destination
        # callbacks, without violating the native backup API's destination ban.
        destination.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        _same_path_identity(temporary, expected)
        if (destination.in_transaction
                or destination.execute('PRAGMA locking_mode').fetchone() != ('exclusive',)
                or destination.execute('PRAGMA synchronous').fetchone() != (3,)):
            raise SQLiteWritePolicyError('fresh snapshot lost its original ownership or EXTRA setting')
        mode = destination.execute('PRAGMA journal_mode').fetchone()
        if mode == ('wal',):
            # This is not the ordinary RW opener. The sole handle owns a new,
            # private copy and retains its actually acquired exclusive lock.
            mode = execute_sqlite_before_deadline(destination, deadline,
                'PRAGMA journal_mode=DELETE').fetchone()
        if mode != ('delete',):
            raise SQLiteWritePolicyError('new snapshot DELETE format is unavailable')
        verify_sqlite_rw_policy(destination, deadline=deadline)
        if destination.execute('PRAGMA integrity_check(1)').fetchall() != [('ok',)]:
            raise SQLiteWritePolicyError('new snapshot integrity check failed')
        with io_path(temporary).open('rb') as committed_bytes:
            committed_digest = _digest_file(committed_bytes, deadline)
        destination.close()
        destination = None
        source.close()
        source = None
        guard = _windows_file_lease(temporary, access=0x80000080, share=1, creation=3)
        if (_identity(os.fstat(guard.fileno())) != expected
                or _digest_file(guard, deadline) != committed_digest):
            raise SQLiteWritePolicyError('new snapshot bytes changed after SQLite close')
        reader = harden_sqlite_connection(sqlite3.connect(sqlite_file_uri(temporary, mode='ro'),
            uri=True, timeout=min(timeout, remaining_sqlite_timeout(deadline))))
        reader.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        reader.execute('PRAGMA query_only=ON')
        if (reader.execute('PRAGMA journal_mode').fetchone() != ('delete',)
                or reader.execute('PRAGMA integrity_check(1)').fetchall() != [('ok',)]):
            raise SQLiteWritePolicyError('closed new snapshot could not be verified')
        reader.close()
        reader = None
        _same_path_identity(temporary, expected)
        guard.close()
        guard = None
        lease.close()
        lease = None
        with _owned_windows_delete_handle(temporary, expected) as descriptor:
            with os.fdopen(os.dup(descriptor), 'rb', buffering=0) as publishing_bytes:
                if _digest_file(publishing_bytes, deadline) != committed_digest:
                    raise SQLiteWritePolicyError('new snapshot bytes changed before publication')
            remaining_sqlite_timeout(deadline)
            _require_empty_target_namespace(target)
            os.link(io_path(temporary), io_path(target))
            published = True
            _same_path_identity(target, expected)
            _require_empty_target_namespace(target, include_main=False)
        stage_deleted = True
        from bot_utils.atomic_publish import _sync_directory
        _sync_directory(io_path(target.parent))
        with _windows_file_lease(target, access=0x80000080, share=1, creation=3) as final_bytes:
            info = os.fstat(final_bytes.fileno())
            if (_identity(info) != expected or info.st_nlink != 1
                    or _digest_file(final_bytes, deadline) != committed_digest):
                raise SQLiteWritePolicyError('snapshot changed after publication')
            _require_empty_target_namespace(target, include_main=False)
        remaining_sqlite_timeout(deadline)
        return {'kind': 'new_sqlite_snapshot_v1', 'journal_mode': 'delete',
                'destination_sqlite_synchronous': 3, 'source_readonly': True,
                'historical_witnesses_upgraded': False}
    except BaseException as error:
        primary = error
        raise
    finally:
        cleanup = []
        for handle in (reader, destination, source, guard, lease):
            if handle is not None:
                try:
                    handle.close()
                except BaseException as error:
                    cleanup.append(error)
        if expected is not None and not stage_deleted:
            try:
                if io_path(temporary).exists():
                    with _owned_windows_delete_handle(temporary, expected):
                        pass
            except BaseException as error:
                cleanup.append(error)
        if primary is not None and published:
            try:
                # A concurrent replacement or write may already own this
                # name. Remove only our unchanged, single-linked copy.
                with _owned_windows_delete_handle(target, expected, links=1, remove_on_error=False) as descriptor:
                    with os.fdopen(os.dup(descriptor), 'rb', buffering=0) as published_bytes:
                        digest = _digest_file(published_bytes, max(deadline, time.monotonic() + 1.0))
                    if digest != committed_digest:
                        raise SQLiteWritePolicyError('snapshot changed after publication')
                from bot_utils.atomic_publish import _sync_directory

                _sync_directory(io_path(target.parent))
            except BaseException as error:
                cleanup.append(error)
        if cleanup:
            if primary is None:
                primary = cleanup.pop(0)
                for error in cleanup:
                    primary.add_note('new snapshot cleanup: ' + type(error).__name__)
                raise primary
            for error in cleanup:
                primary.add_note('new snapshot cleanup: ' + type(error).__name__)
