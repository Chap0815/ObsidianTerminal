"""Separate offline SQLite format operation, never an ordinary-opener bypass.

Only the official updater may supply operational approval and fresh process
quiescence. Hashes, this journal and native locks are not account authority.
Failure keeps the start barrier and original backups; no automatic restoration,
manual sidecar deletion, historical ACK promotion or process restart occurs.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from uuid import uuid4

import portalocker

from bot_utils.atomic_publish import _sync_directory, prepare_publication_directory
from sqlite_offline_migration import (
    SQLiteStoragePlanError, _Budget, _canonical, _family, _hash_family,
    _identity, _logical, _regular, _registered_schema, _select,
    decode_sqlite_storage_inspection,
)
from sqlite_safety import (
    harden_sqlite_connection, open_sqlite_rw, remaining_sqlite_timeout,
    execute_sqlite_before_deadline,
)
from sqlite_snapshot import copy_sqlite_snapshot, _windows_file_lease, _owned_windows_delete_handle
from trading.file_paths import checked_path, io_path, sqlite_file_uri
from update_barrier import (
    UPDATE_LOCK_RELATIVE, prepare_root_bound_lock_path, assert_root_bound_lock_handle,
)

KIND = 'sqlite_offline_storage_operation_v1'
_PENDING_CLEANUP = []
_PHASES = {'PREPARED', 'RAW_VERIFIED', 'SNAPSHOT_VERIFIED', 'MUTATION_POSSIBLE',
           'OWNED_VERIFIED', 'MODE_CHANGED', 'REOPEN_VERIFIED', 'TARGET_COMPLETE',
           'RECOVERY_REQUIRED', 'COMPLETE'}
_STAGE = re.compile(r'\.storage-stage-([0-9a-f]{32})-(\.update_in_progress|inspection\.json|event-[0-9]{3}\.json|raw-(?:main|wal|journal))-([0-9a-f]{32})\.tmp\Z')
_BUILD = re.compile(r'\.storage-build-[0-9a-f]{32}\Z')


class SQLiteStorageOperationError(SQLiteStoragePlanError):
    """An offline operation requires explicit recovery, without a clean ACK."""


class _Owner:
    def __init__(self):
        self.active, self.lock = [], None
        self.directories, self.namespaces = {}, {}
        self.operation_id, self.budget, self.orphans = None, None, set()
        self.orphan_groups = set()

    def own(self, handle):
        self.active.append(handle)
        return handle

    def release(self, handle):
        handle.close()
        self.active.remove(handle)

    def close(self, primary=None):
        errors = []
        for handle in list(reversed(self.active)):
            try:
                self.release(handle)
            except BaseException as error:
                errors.append(error)
        # Retain lifecycle ownership until every resource has acknowledged close.
        if not self.active and self.lock is not None:
            try:
                self.lock.release()
            except BaseException as error:
                errors.append(error)
            else:
                self.lock = None
        if self.active or self.lock is not None:
            if self not in _PENDING_CLEANUP:
                _PENDING_CLEANUP.append(self)
        elif self in _PENDING_CLEANUP:
            _PENDING_CLEANUP.remove(self)
        if errors:
            if primary is None:
                raise SQLiteStorageOperationError('offline storage ownership remains unclosed') from errors[0]
            for error in errors:
                primary.add_note('offline storage cleanup: ' + type(error).__name__)


def retry_sqlite_storage_cleanup():
    """Retry retained native handles, leaving the durable recovery barrier set."""
    for owner in list(_PENDING_CLEANUP):
        owner.close()
    return not _PENDING_CLEANUP


class _DirectoryHandle:
    def __init__(self, descriptor):
        self.descriptor = descriptor

    def fileno(self):
        return self.descriptor

    def close(self):
        if self.descriptor is not None:
            os.close(self.descriptor)
            self.descriptor = None


class _NamespaceLock:
    def __init__(self, lock):
        self.lock = lock

    def close(self):
        self.lock.release()


def _directory_lease(path):
    """Hold an actual directory against replacement for this owned namespace."""
    import ctypes
    from ctypes import wintypes
    import msvcrt
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    native = create(str(io_path(path)), 0x80, 3, None, 3, 0x02200000, None)
    if not native or int(native) == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        descriptor = msvcrt.open_osfhandle(int(native), os.O_RDONLY)
    except BaseException:
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle(native)
        raise
    return _DirectoryHandle(descriptor)


def _hold_directory(path, owner):
    checked_path(path, label='offline storage owned directory')
    before = io_path(path).stat(follow_symlinks=False)
    if path in owner.directories:
        if owner.directories[path] != _identity(before):
            raise SQLiteStorageOperationError('previously owned directory identity changed')
        return owner.directories[path]
    handle = owner.own(_directory_lease(path))
    if _identity(os.fstat(handle.fileno())) != _identity(before) or not io_path(path).is_dir():
        raise SQLiteStorageOperationError('offline storage directory changed')
    owner.directories[path] = _identity(before)
    return owner.directories[path]


def _open_publication_stage(path):
    """CREATE_NEW actual read/write/delete handle; no foreign writer or rename."""
    import ctypes
    from ctypes import wintypes
    import msvcrt
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    native = create(str(io_path(path)), 0xC0010080, 1, None, 1, 0x00200000, None)
    if not native or int(native) == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        descriptor = msvcrt.open_osfhandle(int(native), os.O_RDWR)
    except BaseException:
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle(native)
        raise
    try:
        return os.fdopen(descriptor, 'w+b', buffering=0)
    except BaseException:
        os.close(descriptor)
        raise


def _rename_publication_stage(handle, target):
    """Rename the still-owned native object; never close->path-rename or replace."""
    import ctypes
    from ctypes import wintypes
    import msvcrt
    class Rename(ctypes.Structure):
        _fields_ = [('ReplaceIfExists', wintypes.BOOLEAN), ('RootDirectory', wintypes.HANDLE),
                    ('FileNameLength', wintypes.DWORD), ('FileName', wintypes.WCHAR * 1)]
    encoded = str(io_path(target)).encode('utf-16-le')
    if not 0 < len(encoded) <= 65532:
        raise SQLiteStorageOperationError('native publication target path exceeds bound')
    buffer = ctypes.create_string_buffer(ctypes.sizeof(Rename) + len(encoded))
    info = Rename.from_buffer(buffer)
    info.ReplaceIfExists, info.RootDirectory, info.FileNameLength = False, None, len(encoded)
    ctypes.memmove(ctypes.addressof(buffer) + Rename.FileName.offset, encoded, len(encoded))
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    rename = kernel.SetFileInformationByHandle
    rename.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    rename.restype = wintypes.BOOL
    if not rename(msvcrt.get_osfhandle(handle.fileno()), 3, buffer, len(buffer)):
        raise ctypes.WinError(ctypes.get_last_error())


def _publish_stream(path, chunks, owner, expected_bytes, expected_sha256):
    budget = owner.budget
    checked_path(path, label='offline storage no-clobber publication')
    stage = path.with_name(f'.storage-stage-{owner.operation_id}-{path.name}-{uuid4().hex}.tmp')
    output = owner.own(_open_publication_stage(stage))
    identity = _identity(os.fstat(output.fileno()))
    count, digest = 0, hashlib.sha256()
    for chunk in chunks:
        budget.consume(len(chunk)); count += len(chunk); digest.update(chunk)
        if count > expected_bytes:
            raise SQLiteStorageOperationError('publication source exceeds pinned size')
        remaining = memoryview(chunk)
        while remaining:
            budget.check()
            written = output.write(remaining)
            if type(written) is not int or not 0 < written <= len(remaining):
                raise SQLiteStorageOperationError('native stage write was not acknowledged')
            remaining = remaining[written:]
    if count != expected_bytes or digest.hexdigest() != expected_sha256:
        raise SQLiteStorageOperationError('publication source differs from explicit pin')
    output.flush()
    os.fsync(output.fileno())
    output.seek(0)
    digest, count = hashlib.sha256(), 0
    while True:
        budget.check()
        chunk = output.read(1024 * 1024)
        if not chunk:
            break
        budget.consume(len(chunk)); count += len(chunk); digest.update(chunk)
        if count > expected_bytes:
            raise SQLiteStorageOperationError('owned stage grew before publication')
    if (_identity(os.fstat(output.fileno())) != identity or count != expected_bytes
            or digest.hexdigest() != expected_sha256):
        raise SQLiteStorageOperationError('actual owned stage differs before publication')
    budget.check()
    _rename_publication_stage(output, path)
    if _identity(_regular(path)) != identity:
        raise SQLiteStorageOperationError('actual published generation differs from owned stage')
    _sync_directory(io_path(path.parent))
    owner.release(output)
    guard = owner.own(_windows_file_lease(path, access=0x80000080, share=1, creation=3))
    if _identity(os.fstat(guard.fileno())) != identity:
        raise SQLiteStorageOperationError('published generation changed before read lease')
    # The stream is pinned again after closing the DELETE handle. No path-based
    # move or deletion occurs in that handoff, and no stage is ever reused.
    digest, count = hashlib.sha256(), 0
    while True:
        budget.check()
        chunk = guard.read(1024 * 1024)
        if not chunk:
            break
        budget.consume(len(chunk)); count += len(chunk); digest.update(chunk)
        if count > expected_bytes:
            raise SQLiteStorageOperationError('published generation grew')
    if count != expected_bytes or digest.hexdigest() != expected_sha256:
        raise SQLiteStorageOperationError('published bytes differ after native close')
    return guard


def _new_file(path, raw, owner):
    return _publish_stream(path, (raw,), owner, len(raw), hashlib.sha256(raw).hexdigest())


def _read_file(path, owner, budget, maximum):
    info = _regular(path)
    if info.st_size > maximum:
        raise SQLiteStorageOperationError('offline storage metadata exceeds its bound')
    handle = owner.own(_windows_file_lease(path, access=0x80000080, share=1, creation=3))
    if _identity(os.fstat(handle.fileno())) != _identity(info):
        raise SQLiteStorageOperationError('offline storage metadata changed')
    budget.consume(info.st_size)
    raw = handle.read(maximum + 1)
    if len(raw) != info.st_size:
        raise SQLiteStorageOperationError('offline storage metadata size changed')
    return raw


class _Journal:
    def __init__(self, directory, owner, budget):
        self.directory, self.owner, self.budget = directory, owner, budget
        self.events, self.previous = [], '0' * 64

    def append(self, phase, target=None, evidence=None):
        self.budget.check()
        if phase not in _PHASES or len(self.events) >= 512:
            raise SQLiteStorageOperationError('offline storage journal phase/count refused')
        event = dict(schema_version=1, sequence=len(self.events), previous_sha256=self.previous,
                     phase=phase, target=target, evidence=evidence)
        raw = _canonical(event)
        if len(raw) > 8192:
            raise SQLiteStorageOperationError('offline storage journal event exceeds bound')
        _new_file(self.directory / f'event-{len(self.events):03d}.json', raw, self.owner)
        self.previous = hashlib.sha256(raw).hexdigest()
        self.events.append(event)

    def load(self):
        entries = _visible_names(self.directory, 547, self.owner, self.budget,
            {'inspection.json'} | {f'event-{i:03d}.json' for i in range(512)})
        names = set()
        for name in entries:
            if name == 'inspection.json' or re.fullmatch(r'target-0[0-2][0-9]|target-03[01]', name):
                continue
            if re.fullmatch(r'event-[0-9]{3}\.json', name) is None:
                raise SQLiteStorageOperationError('unknown offline journal member')
            names.add(name)
        for index in range(len(names)):
            name = f'event-{index:03d}.json'
            if name not in names:
                raise SQLiteStorageOperationError('offline journal event gap')
            raw = _read_file(self.directory / name, self.owner, self.budget, 8192)
            event = _decode_json(raw)
            if (set(event) != {'schema_version','sequence','previous_sha256','phase','target','evidence'}
                    or event['schema_version'] != 1 or type(event['schema_version']) is not int
                    or event['sequence'] != index or type(event['sequence']) is not int
                    or event['previous_sha256'] != self.previous or event['phase'] not in _PHASES
                    or (event['target'] is not None and (type(event['target']) is not int
                                                        or not 0 <= event['target'] < 32))):
                raise SQLiteStorageOperationError('offline journal chain changed')
            self.events.append(event)
            self.previous = hashlib.sha256(raw).hexdigest()
        if self.events and self.events[0]['phase'] != 'PREPARED':
            raise SQLiteStorageOperationError('offline journal has no original preparation')


def _decode_json(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise SQLiteStorageOperationError('duplicate offline metadata key')
            result[key] = value
        return result
    try:
        result = json.loads(raw, object_pairs_hook=unique,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite')))
    except (ValueError, UnicodeError, RecursionError) as error:
        raise SQLiteStorageOperationError('invalid offline operation metadata') from error
    if type(result) is not dict:
        raise SQLiteStorageOperationError('offline operation metadata must be an object')
    return result


def _names(directory, maximum):
    result = set()
    with os.scandir(io_path(directory)) as entries:
        for entry in entries:
            if len(result) >= maximum:
                raise SQLiteStorageOperationError('offline directory enumeration exceeds its bound')
            result.add(entry.name)
    return result


def _orphan_stage(path, match, owner, budget, target_limits):
    if match[1] != owner.operation_id or match[2] not in target_limits:
        raise SQLiteStorageOperationError('unknown private storage staging generation')
    info = _regular(path)
    maximum = target_limits[match[2]]
    if info.st_size > maximum:
        raise SQLiteStorageOperationError('unpublished storage stage exceeds original bound')
    if path not in owner.orphans:
        if len(owner.orphan_groups) >= 64:
            raise SQLiteStorageOperationError('unpublished storage stage count exceeds bound')
        owner.orphan_groups.add(path)
        budget.consume(info.st_size)
        handle = owner.own(_windows_file_lease(path, access=0x80, share=1, creation=3))
        if _identity(os.fstat(handle.fileno())) != _identity(info):
            raise SQLiteStorageOperationError('unpublished stage identity changed')
        owner.orphans.add(path)


def _visible_names(directory, maximum, owner, budget, targets, *, builds=False):
    limits = targets if type(targets) is dict else {
        name: 256 * 1024 if name == 'inspection.json' else 8192 for name in targets}
    result = set()
    for name in _names(directory, maximum + 128):
        match = _STAGE.fullmatch(name)
        if match is not None:
            _orphan_stage(directory / name, match, owner, budget, limits)
        elif builds and _BUILD.fullmatch(name):
            _orphan_build(directory / name, owner, budget)
        else:
            result.add(name)
            if len(result) > maximum:
                raise SQLiteStorageOperationError('published storage namespace exceeds bound')
    return result


def _orphan_build(directory, owner, budget):
    """Retain bounded unpublished builders, including a native hardlink pair.

    Nothing in an old builder is opened as SQLite or reused as a snapshot.
    Hardlinks are permitted only as this diagnostic, closed private pair;
    original sources, published backups and journal evidence still need nlink1.
    """
    import stat
    _hold_directory(directory, owner)
    if directory not in owner.orphans:
        if len(owner.orphan_groups) >= 64:
            raise SQLiteStorageOperationError('private staging/build count exceeds bound')
        owner.orphan_groups.add(directory)
        owner.orphans.add(directory)
    pairs = {}
    for name in _names(directory, 12):
        member = directory / name
        if name == 'work-source':
            _hold_directory(member, owner)
            children = _names(member, 4)
            if any(re.fullmatch(r'source\.sqlite(?:-(?:wal|shm|journal))?', item) is None for item in children):
                raise SQLiteStorageOperationError('unknown private work-source member')
            paths = [member / item for item in children]
        elif re.fullmatch(r'(?:result\.sqlite|\.sqlite-copy-[0-9a-f]{32}\.tmp)(?:-(?:wal|shm|journal))?', name):
            paths = [member]
        else:
            raise SQLiteStorageOperationError('unknown unpublished snapshot builder member')
        for path in paths:
            checked_path(path, label='unpublished private builder member')
            info = io_path(path).lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink not in (1, 2)
                    or getattr(info, 'st_file_attributes', 0) & 0x400):
                raise SQLiteStorageOperationError('unknown private builder file identity')
            if info.st_nlink == 2:
                pairs.setdefault((info.st_dev, info.st_ino), []).append(path.name)
            if path not in owner.orphans:
                budget.consume(info.st_size)
                handle = owner.own(_windows_file_lease(path, access=0x80, share=1, creation=3))
                if _identity(os.fstat(handle.fileno())) != _identity(info):
                    raise SQLiteStorageOperationError('private builder identity changed')
                owner.orphans.add(path)
    for names in pairs.values():
        if (len(names) != 2 or 'result.sqlite' not in names
                or sum(re.fullmatch(r'\.sqlite-copy-[0-9a-f]{32}\.tmp', name) is not None for name in names) != 1):
            raise SQLiteStorageOperationError('unpublished native hardlink pair is ambiguous')


def _original_plan_files(plan, budget):
    # Missing preparation is never inferred to mean that no mutation happened.
    # Reconstruct it only after every original physical member still matches
    # the explicit inspection pin, without any native database open.
    temporary, primary = _Owner(), None
    try:
        for target in plan['targets']:
            path, _ = _select(Path(plan['root']), {k: target[k] for k in ('family','path')})
            members = _family(path, temporary)
            _original_family(members, target, budget)
    except BaseException as error:
        primary = error
        raise
    finally:
        temporary.close(primary)


def _marker_stage_exists(root, owner, budget, expected_size):
    found, scanned = False, 0
    with os.scandir(io_path(root)) as entries:
        for entry in entries:
            budget.check(); scanned += 1
            if scanned > 4096:
                raise SQLiteStorageOperationError('root staging recovery namespace exceeds bound')
            match = _STAGE.fullmatch(entry.name)
            if match is not None and match[1] == owner.operation_id and match[2] == '.update_in_progress':
                _orphan_stage(root / entry.name, match, owner, budget, {'.update_in_progress': expected_size})
                found = True
    return found


def _check_quiet(check, root, budget, owner):
    budget.check()
    assert_root_bound_lock_handle(root, UPDATE_LOCK_RELATIVE, owner.lock.fh)
    if check(root, budget.deadline) is not None:
        raise SQLiteStorageOperationError('quiescence callback must raise on failure, never grant by bool')
    budget.check()


def _reader(path, owner, budget):
    connection = owner.own(sqlite3.connect(sqlite_file_uri(path, mode='ro'), uri=True,
        timeout=remaining_sqlite_timeout(budget.deadline)))
    harden_sqlite_connection(connection, close_on_failure=False)
    connection = _track_connection(connection, owner)
    connection.text_factory = bytes
    connection.set_progress_handler(lambda: int(time.monotonic() >= budget.deadline), 1000)
    connection.execute('PRAGMA query_only=ON')
    connection.execute('BEGIN')
    return connection


class _TrackedConnection:
    """Own implicit read cursors too, before any execute can raise control."""
    def __init__(self, raw, owner):
        self.raw, self.owner, self.cursors = raw, owner, []

    def __getattr__(self, name):
        return getattr(self.raw, name)

    @property
    def text_factory(self):
        return self.raw.text_factory

    @text_factory.setter
    def text_factory(self, value):
        self.raw.text_factory = value

    def cursor(self):
        cursor = self.raw.cursor()
        self.cursors.append(cursor)
        return cursor

    def execute(self, sql, parameters=()):
        cursor = self.owner.own(self.cursor())
        return cursor.execute(sql, parameters)

    def close(self):
        for cursor in list(reversed(self.cursors)):
            if cursor in self.owner.active:
                self.owner.release(cursor)
        self.raw.close()


def _track_connection(connection, owner):
    tracked = _TrackedConnection(connection, owner)
    index = owner.active.index(connection)
    owner.active[index] = tracked
    return tracked


def _logical_expected(connection, target, budget):
    facts = _logical(connection, budget)
    if facts != {key: target[key] for key in ('schema_sha256', 'logical_sha256', 'rows')}:
        raise SQLiteStorageOperationError('native storage rows or schema differ from pinned original')
    budget.check()
    if connection.execute('PRAGMA integrity_check(1)').fetchall() != [(b'ok',)]:
        raise SQLiteStorageOperationError('native storage integrity is unverified')
    # Preserve existing FK violations as an explicit baseline; never repair them.
    rows = connection.execute('PRAGMA foreign_key_check').fetchmany(257)
    if len(rows) > 256:
        raise SQLiteStorageOperationError('native foreign-key evidence exceeds bound')
    foreign = hashlib.sha256(_canonical([[v.hex() if type(v) is bytes else v for v in r] for r in rows])).hexdigest()
    metadata = []
    # Native backup assigns its own destination schema cookie; compare logical
    # DDL separately, and preserve the source cookie across the in-place step.
    for name in ('user_version','application_id','page_size','encoding','auto_vacuum'):
        budget.check()
        value = connection.execute('PRAGMA main.' + name).fetchone()[0]
        metadata.append([name, value.hex() if type(value) is bytes else value])
    return dict(foreign_keys_sha256=foreign,
                native_metadata_sha256=hashlib.sha256(_canonical(metadata)).hexdigest())


def _same_snapshot(actual, original):
    return actual == {key: original[key] for key in ('foreign_keys_sha256','native_metadata_sha256')}


def _copy_raw(members, directory, target, owner, budget):
    _original_family(members, target, budget)
    for label, item in members.items():
        if item is None:
            continue
        handle = item[1]
        handle.seek(0)
        path = directory / ('raw-' + label)
        if io_path(path).exists():
            _verify_saved(path, target['source_files'][label], owner, budget)
            continue
        def chunks():
            while True:
                budget.check()
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                yield chunk
        facts = target['source_files'][label]
        _publish_stream(path, chunks(), owner, facts['bytes'], facts['sha256'])
        _verify_saved(path, target['source_files'][label], owner, budget)
    _sync_directory(io_path(directory))
    _original_family(members, target, budget)


def _original_family(members, target, budget):
    if _hash_family(members, budget) != target['source_files']:
        raise SQLiteStorageOperationError('original source bytes changed before mutation')
    path = members['main'][0]
    for label, suffix in (('wal', '-wal'), ('journal', '-journal')):
        if members[label] is None:
            try:
                io_path(path.with_name(path.name + suffix)).lstat()
            except FileNotFoundError:
                continue
            raise SQLiteStorageOperationError('new original-source recovery material appeared')


def _verify_saved(path, facts, owner, budget):
    info = _regular(path)
    if info.st_size != facts['bytes']:
        raise SQLiteStorageOperationError('original raw backup size changed')
    handle = owner.own(_windows_file_lease(path, access=0x80000080, share=1, creation=3))
    if _identity(os.fstat(handle.fileno())) != _identity(info):
        raise SQLiteStorageOperationError('original raw backup was substituted')
    digest, count = hashlib.sha256(), 0
    while True:
        budget.check()
        chunk = handle.read(1024 * 1024)
        if not chunk:
            break
        count += len(chunk); budget.consume(len(chunk)); digest.update(chunk)
        if count > facts['bytes']:
            raise SQLiteStorageOperationError('original raw backup grew')
    if count != facts['bytes'] or digest.hexdigest() != facts['sha256']:
        raise SQLiteStorageOperationError('original raw backup changed')


def _verify_raw(directory, target, owner, budget):
    allowed = {'snapshot.sqlite', 'work-source'} | {'raw-' + key for key, value in target['source_files'].items() if value is not None}
    limits = {'raw-' + key: value['bytes'] for key, value in target['source_files'].items() if value is not None}
    visible = _visible_names(directory, len(allowed), owner, budget, limits, builds=True)
    if visible != allowed - ({'work-source'} if 'work-source' not in visible else set()):
        raise SQLiteStorageOperationError('original backup family is incomplete or has unknown files')
    for key, facts in target['source_files'].items():
        if facts is None:
            continue
        _verify_saved(directory / ('raw-' + key), facts, owner, budget)


def _work_source(directory, target, owner, budget, build):
    # Never give native SQLite a source handle to the original DB during the
    # backup phase. Even mode=ro can create WAL coordination on a WAL-header DB.
    work = build / 'work-source'
    io_path(work).mkdir()
    _hold_directory(work, owner)
    for label, facts in target['source_files'].items():
        if facts is None:
            continue
        saved = directory / ('raw-' + label)
        name = 'source.sqlite' + {'main':'','wal':'-wal','journal':'-journal'}[label]
        result = work / name
        with io_path(saved).open('rb', buffering=0) as source, io_path(result).open('xb', buffering=0) as destination:
            digest = hashlib.sha256()
            count = 0
            while True:
                budget.check()
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                budget.consume(len(chunk)); count += len(chunk); digest.update(chunk)
                destination.write(chunk)
            os.fsync(destination.fileno())
        if count != facts['bytes'] or digest.hexdigest() != facts['sha256']:
            raise SQLiteStorageOperationError('private work copy differs from preserved original')
    _sync_directory(io_path(work))
    _sync_directory(io_path(directory))
    return work / 'source.sqlite'


def _open_snapshot_rename_source(path):
    import ctypes
    from ctypes import wintypes
    import msvcrt
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    create.restype = wintypes.HANDLE
    native = create(str(io_path(path)), 0x80010080, 1, None, 3, 0x00200000, None)
    if not native or int(native) == ctypes.c_void_p(-1).value:
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        descriptor = msvcrt.open_osfhandle(int(native), os.O_RDONLY)
    except BaseException:
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.CloseHandle(native)
        raise
    try:
        return os.fdopen(descriptor, 'rb', buffering=0)
    except BaseException:
        os.close(descriptor)
        raise


def _promote_snapshot(source, target, owner, budget):
    expected = _identity(_regular(source))
    handle = owner.own(_open_snapshot_rename_source(source))
    if _identity(os.fstat(handle.fileno())) != expected:
        raise SQLiteStorageOperationError('finished private snapshot changed before rename ownership')
    digest, size = hashlib.sha256(), 0
    while True:
        budget.check()
        chunk = handle.read(1024 * 1024)
        if not chunk:
            break
        budget.consume(len(chunk)); size += len(chunk); digest.update(chunk)
    _rename_publication_stage(handle, target)
    if _identity(_regular(target)) != expected:
        raise SQLiteStorageOperationError('finished private snapshot changed in native rename')
    _sync_directory(io_path(source.parent))
    _sync_directory(io_path(target.parent))
    owner.release(handle)
    _verify_saved(target, {'bytes': size, 'sha256': digest.hexdigest()}, owner, budget)
    if _identity(_regular(target)) != expected:
        raise SQLiteStorageOperationError('promoted snapshot physical identity changed')


def _build_snapshot(directory, target, owner, budget):
    build = directory / ('.storage-build-' + uuid4().hex)
    io_path(build).mkdir()
    _hold_directory(build, owner)
    _sync_directory(io_path(directory))
    work = _work_source(directory, target, owner, budget, build)
    for label, facts in target['source_files'].items():
        if facts is not None:
            member = work.with_name(work.name + {'main':'','wal':'-wal','journal':'-journal'}[label])
            _verify_saved(member, facts, owner, budget)
    original = _reader(work, owner, budget)
    cookie = original.execute('PRAGMA main.schema_version').fetchone()[0]
    owner.release(original)
    if not io_path(directory / 'snapshot.sqlite').exists():
        result = build / 'result.sqlite'
        copy_sqlite_snapshot(work, result, timeout=min(120., remaining_sqlite_timeout(budget.deadline)))
        _promote_snapshot(result, directory / 'snapshot.sqlite', owner, budget)
    return cookie


def _open_migration_owner(path, owner, budget):
    """Sole nonstandard RW leaf; caller durably records MUTATION_POSSIBLE first."""
    connection = owner.own(sqlite3.connect(sqlite_file_uri(path, mode='rw'), uri=True,
        timeout=remaining_sqlite_timeout(budget.deadline)))
    harden_sqlite_connection(connection, close_on_failure=False)
    connection = _track_connection(connection, owner)
    connection.text_factory = bytes
    connection.set_progress_handler(lambda: int(time.monotonic() >= budget.deadline), 1000)
    _native_rows(connection, owner, budget, 'PRAGMA synchronous=EXTRA')
    if _native_rows(connection, owner, budget, 'PRAGMA locking_mode=EXCLUSIVE') != [(b'exclusive',)]:
        raise SQLiteStorageOperationError('native exclusive storage ownership unavailable')
    _native_rows(connection, owner, budget, 'BEGIN EXCLUSIVE')
    connection.rollback()
    if connection.in_transaction:
        raise SQLiteStorageOperationError('native exclusive owner is not idle')
    return connection


def _native_rows(connection, owner, budget, sql):
    """Own the actual prepared statement before a native effect can occur.

    Connection.execute creates an implicit cursor internally. An exception
    after its native effect can keep that cursor alive in the traceback even
    after sqlite3_close_v2 zombifies the connection. Explicit ownership lets
    us finalize it while preserving that original control exception.
    """
    cursor, primary = owner.own(connection.cursor()), None
    try:
        execute_sqlite_before_deadline(cursor, budget.deadline, sql)
        rows = cursor.fetchmany(2)
        budget.check()
        if len(rows) > 1:
            raise SQLiteStorageOperationError('native storage scalar returned multiple rows')
        return rows
    except BaseException as error:
        primary = error
        raise
    finally:
        try:
            owner.release(cursor)
        except BaseException as error:
            if primary is None:
                raise
            primary.add_note('native storage statement close: ' + type(error).__name__)


def _one_target(root, target, index, operation, journal, owner, budget, check, *, resume):
    path, family = _select(root, {key: target[key] for key in ('family','path')})
    parent = root
    for part in path.parent.relative_to(root).parts:
        parent = parent / part
        _hold_directory(parent, owner)
    if _identity(_regular(path)) != target['identity']:
        raise SQLiteStorageOperationError('storage target physical identity differs from original plan')
    directory = operation / f'target-{index:03d}'
    history = [event for event in journal.events if event['target'] == index]
    possible = any(event['phase'] == 'MUTATION_POSSIBLE' for event in history)
    if not resume or not io_path(directory).exists():
        io_path(directory).mkdir()
        _sync_directory(io_path(operation))
    _hold_directory(directory, owner)
    # Receipt namespace ownership remains the original application's real lease.
    if family == 'receipts' and path.parent not in owner.namespaces:
        lease_path = path.parent / 'namespace.lease'
        lease_info = _regular(lease_path)
        lease = owner.own(io_path(lease_path).open('r+b', buffering=0))
        if _identity(os.fstat(lease.fileno())) != _identity(lease_info):
            raise SQLiteStorageOperationError('receipt namespace lease changed')
        portalocker.lock(lease, portalocker.LOCK_EX | portalocker.LOCK_NB)
        owner.namespaces[path.parent] = lease
    elif family == 'venue':
        venue_root = path.parent.parent if path.parent.name in ('overview','depth','trades','l2_stream') else path.parent
        if venue_root not in owner.namespaces:
            lease_path = checked_path(venue_root / '.capture_partition.lock', label='original venue partition lock')
            if io_path(lease_path).exists():
                _regular(lease_path)
            native_lock = portalocker.Lock(str(io_path(lease_path)), mode='a+',
                timeout=remaining_sqlite_timeout(budget.deadline), check_interval=.025, fail_when_locked=True)
            lease_owner = owner.own(_NamespaceLock(native_lock))
            handle = native_lock.acquire()
            if _identity(os.fstat(handle.fileno())) != _identity(_regular(lease_path)):
                raise SQLiteStorageOperationError('original venue partition lock identity changed')
            owner.own(_windows_file_lease(lease_path, access=0x80, share=3, creation=3))
            owner.namespaces[venue_root] = lease_owner
        _select(root, {key: target[key] for key in ('family','path')})
    members = _family(path, owner)
    main = members['main'][1]
    if not possible:
        allowed = {'snapshot.sqlite', 'work-source'} | {'raw-' + key for key, value in target['source_files'].items() if value is not None}
        limits = {'raw-' + key: value['bytes'] for key, value in target['source_files'].items() if value is not None}
        if not _visible_names(directory, len(allowed), owner, budget, limits, builds=True) <= allowed:
            raise SQLiteStorageOperationError('unknown material in pre-mutation backup namespace')
        _copy_raw(members, directory, target, owner, budget)
        if not any(event['phase'] == 'RAW_VERIFIED' for event in history):
            journal.append('RAW_VERIFIED', index)
        prior = [event for event in history if event['phase'] == 'SNAPSHOT_VERIFIED']
        if not io_path(directory / 'snapshot.sqlite').exists() or not prior:
            cookie = _build_snapshot(directory, target, owner, budget)
        snapshot = _reader(directory / 'snapshot.sqlite', owner, budget)
        if snapshot.execute('PRAGMA main.journal_mode').fetchone() != (b'delete',):
            raise SQLiteStorageOperationError('private consistent snapshot has unknown native mode')
        baseline = _logical_expected(snapshot, target, budget)
        owner.release(snapshot)
        _original_family(members, target, budget)
        if prior:
            if len(prior) != 1 or not _same_snapshot(baseline, prior[0]['evidence']):
                raise SQLiteStorageOperationError('original snapshot witness differs during resume')
            baseline = prior[0]['evidence']
        else:
            baseline['source_schema_version'] = cookie
            journal.append('SNAPSHOT_VERIFIED', index, baseline)
    else:
        _verify_raw(directory, target, owner, budget)
        prior = [event for event in history if event['phase'] == 'SNAPSHOT_VERIFIED']
        if len(prior) != 1 or type(prior[0]['evidence']) is not dict or set(prior[0]['evidence']) != {'foreign_keys_sha256','native_metadata_sha256','source_schema_version'}:
            raise SQLiteStorageOperationError('resume lacks original consistent backup witness')
        baseline = prior[0]['evidence']
        snapshot = _reader(directory / 'snapshot.sqlite', owner, budget)
        if not _same_snapshot(_logical_expected(snapshot, target, budget), baseline):
            raise SQLiteStorageOperationError('original consistent backup foreign-key witness changed')
        owner.release(snapshot)
    # Native format conversion may remove its own sidecars. Drop sidecar leases
    # only after all original bytes have been copied and durably witnessed.
    for label, item in members.items():
        if label != 'main' and item is not None:
            owner.release(item[1])
    _check_quiet(check, root, budget, owner)
    _select(root, {key: target[key] for key in ('family','path')})
    journal.append('MUTATION_POSSIBLE', index)
    connection = _open_migration_owner(path, owner, budget)
    if _identity(_regular(path)) != target['identity'] or _identity(os.fstat(main.fileno())) != target['identity']:
        raise SQLiteStorageOperationError('native source identity changed while acquiring exclusive owner')
    _select(root, {key: target[key] for key in ('family','path')})
    _registered_schema(connection, budget, path, family, target['identity'])
    if not _same_snapshot(_logical_expected(connection, target, budget), baseline):
        raise SQLiteStorageOperationError('owned native source differs from pre-mutation consistent backup')
    source_cookie = connection.execute('PRAGMA main.schema_version').fetchone()
    if source_cookie != (baseline['source_schema_version'],):
        raise SQLiteStorageOperationError('original source schema cookie changed since raw preservation')
    for event in history:
        if event['phase'] == 'OWNED_VERIFIED' and event['evidence'] != {'source_schema_version': source_cookie[0]}:
            raise SQLiteStorageOperationError('source schema cookie differs from original owner witness')
    journal.append('OWNED_VERIFIED', index, {'source_schema_version': source_cookie[0]})
    if _native_rows(connection, owner, budget, 'PRAGMA main.journal_mode=DELETE') != [(b'delete',)]:
        raise SQLiteStorageOperationError('native in-place DELETE format was not returned')
    if connection.execute('PRAGMA synchronous').fetchone() != (3,):
        raise SQLiteStorageOperationError('native migration lost actual EXTRA setting')
    if not _same_snapshot(_logical_expected(connection, target, budget), baseline):
        raise SQLiteStorageOperationError('native format conversion changed original logical content')
    if connection.execute('PRAGMA main.schema_version').fetchone() != source_cookie:
        raise SQLiteStorageOperationError('native format conversion changed source schema cookie')
    journal.append('MODE_CHANGED', index)
    owner.release(connection)
    # Reopening uses the ordinary supported write policy, without any migration
    # flag. It must independently admit DELETE/EXTRA and the original inode.
    reopened = open_sqlite_rw(sqlite_file_uri(path, mode='rw'), uri=True,
        timeout=remaining_sqlite_timeout(budget.deadline), deadline=budget.deadline,
        on_open=owner.own, close_on_failure=False)
    reopened = _track_connection(reopened, owner)
    reopened.text_factory = bytes
    reopened.set_progress_handler(lambda: int(time.monotonic() >= budget.deadline), 1000)
    if _identity(_regular(path)) != target['identity'] or not _same_snapshot(_logical_expected(reopened, target, budget), baseline):
        raise SQLiteStorageOperationError('ordinary reopen failed original identity/content verification')
    if reopened.execute('PRAGMA main.schema_version').fetchone() != source_cookie:
        raise SQLiteStorageOperationError('ordinary reopen changed original source schema cookie')
    owner.release(reopened)
    journal.append('REOPEN_VERIFIED', index)
    journal.append('TARGET_COMPLETE', index)


def _operation(raw, expected_sha256, operation_id, timeout, max_bytes, check, resume):
    if os.name != 'nt' or _PENDING_CLEANUP:
        raise SQLiteStorageOperationError('offline operation requires Windows with no unclosed previous owner')
    if not callable(check):
        raise SQLiteStorageOperationError('fresh process quiescence callback is required')
    plan = decode_sqlite_storage_inspection(raw, expected_sha256=expected_sha256)
    if plan['python_sqlite'] != sqlite3.sqlite_version:
        raise SQLiteStorageOperationError('inspection and operation native SQLite engines differ')
    budget, owner, primary = _Budget(timeout, max_bytes), _Owner(), None
    owner.budget, owner.operation_id = budget, operation_id
    root = checked_path(Path(plan['root']), label='offline storage registered root')
    if _identity(io_path(root).stat()) != plan['root_identity']:
        raise SQLiteStorageOperationError('offline storage registered root changed')
    if type(operation_id) is not str or re.fullmatch(r'[0-9a-f]{32}', operation_id) is None:
        raise SQLiteStorageOperationError('invalid explicit offline operation identity')
    marker, marker_identity, journal = root / '.update_in_progress', None, None
    try:
        _hold_directory(root, owner)
        lock_path = prepare_root_bound_lock_path(root, UPDATE_LOCK_RELATIVE)
        owner.lock = portalocker.Lock(str(lock_path), mode='a+', timeout=remaining_sqlite_timeout(budget.deadline),
                                     check_interval=.025, fail_when_locked=True)
        handle = owner.lock.acquire()
        assert_root_bound_lock_handle(root, UPDATE_LOCK_RELATIVE, handle)
        _check_quiet(check, root, budget, owner)
        operation = root / 'backups' / 'sqlite_storage' / operation_id
        payload = dict(kind=KIND, schema_version=1, operation_id=operation_id,
                       plan_sha256=expected_sha256, root_identity=plan['root_identity'])
        if resume:
            if not io_path(marker).exists():
                if not _marker_stage_exists(root, owner, budget, len(_canonical(payload))):
                    raise SQLiteStorageOperationError('explicit resume has no original barrier or private marker stage')
                _original_plan_files(plan, budget)
                _new_file(marker, _canonical(payload), owner)
            else:
                loaded = _decode_json(_read_file(marker, owner, budget, 4096))
                if _canonical(loaded) != _canonical(payload):
                    raise SQLiteStorageOperationError('explicit resume differs from durable original barrier')
            marker_identity = _identity(_regular(marker))
        else:
            _new_file(marker, _canonical(payload), owner)
            marker_identity = _identity(_regular(marker))
        if not io_path(operation).exists():
            if resume:
                _original_plan_files(plan, budget)
            prepare_publication_directory(operation.parent)
            io_path(operation).mkdir()
            _sync_directory(io_path(operation.parent))
        for directory in (root / 'backups', operation.parent, operation):
            _hold_directory(directory, owner)
        journal = _Journal(operation, owner, budget)
        if resume:
            if io_path(operation / 'inspection.json').exists():
                stored = _read_file(operation / 'inspection.json', owner, budget, 256 * 1024)
                if decode_sqlite_storage_inspection(stored, expected_sha256=expected_sha256) != plan:
                    raise SQLiteStorageOperationError('resumed operation has a different original inspection')
            else:
                _original_plan_files(plan, budget)
                _new_file(operation / 'inspection.json', _canonical(plan), owner)
            journal.load()
            if not journal.events:
                _original_plan_files(plan, budget)
                journal.append('PREPARED')
        else:
            _new_file(operation / 'inspection.json', _canonical(plan), owner)
            journal.append('PREPARED')
        for index, target in enumerate(plan['targets']):
            _one_target(root, target, index, operation, journal, owner, budget, check, resume=resume)
        journal.append('COMPLETE')
        # Close all DBs, leases and journal readers while retaining the actual
        # lifecycle lock; only then remove this exact operation's start barrier.
        for resource in list(reversed(owner.active)):
            if not isinstance(resource, _DirectoryHandle):
                owner.release(resource)
        budget.check()
        with _owned_windows_delete_handle(marker, (int(marker_identity['device']), int(marker_identity['inode']))):
            pass
        _sync_directory(io_path(root))
        return dict(kind=KIND, operation_id=operation_id, state='COMPLETE',
                    targets=len(plan['targets']), journal_mode='delete', new_connection_synchronous=3,
                    historical_witnesses_upgraded=False, logical_application_rows_mutated=False,
                    account_authority_verified=False, runtime_started=False)
    except BaseException as error:
        primary = error
        if journal is not None and journal.events:
            try:
                journal.append('RECOVERY_REQUIRED', evidence={'error_type': type(error).__name__})
            except BaseException as secondary:
                error.add_note('offline storage recovery journal: ' + type(secondary).__name__)
        raise
    finally:
        owner.close(primary)


def execute_sqlite_storage_operation(raw, *, expected_sha256, timeout=120.,
                                     max_bytes=1024**3, quiescence_check):
    """Execute one explicitly pinned offline plan behind native start barriers."""
    return _operation(raw, expected_sha256, uuid4().hex, timeout, max_bytes, quiescence_check, False)


def resume_sqlite_storage_operation(raw, *, expected_sha256, operation_id, timeout=120.,
                                    max_bytes=1024**3, quiescence_check):
    """Reverify an explicit original operation; never restore files automatically."""
    return _operation(raw, expected_sha256, operation_id, timeout, max_bytes, quiescence_check, True)
