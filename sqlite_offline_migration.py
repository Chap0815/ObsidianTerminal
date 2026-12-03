"""Bounded, read-only preparation for a separate offline storage operation.

Inspection grants no update, account or migration authority. Ordinary write
openers continue to refuse existing WAL databases. The mutating protocol and
official updater routing must be qualified separately before apply is exposed.
"""
from __future__ import annotations

from datetime import date
import base64
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from sqlite_safety import harden_sqlite_connection, remaining_sqlite_timeout
from sqlite_snapshot import _windows_file_lease
from trading.file_paths import checked_path, io_path, sqlite_file_uri

MAX_TARGETS = 32
MAX_PLAN_BYTES = 256 * 1024
MAX_SCHEMA_OBJECTS = 512
MAX_ROWS = 2_000_000
_PENDING_CLEANUP = []
_VENUE = re.compile(r'data/venue_native/(?:[A-Za-z0-9_-]+/){1,4}(\d{4}-\d{2}-\d{2})\.sqlite3\Z')
_RECEIPT = re.compile(r'data/original_receipts/(?:SPOT|TREND|FUTURES|FUTREND|CROSS)/(?:LIVE|SIM)/[a-z0-9_-]+/receipt-([0-9a-f]{32})\.sqlite\Z')


class SQLiteStoragePlanError(RuntimeError):
    """A private operator plan cannot be established from the observed source."""


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False,
                      allow_nan=False).encode('utf8')


def _identity(info):
    return dict(device=str(info.st_dev), inode=str(info.st_ino))


def _regular(path):
    checked_path(path, label='storage inspection source')
    info = io_path(path).lstat()
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or getattr(info, 'st_file_attributes', 0) & 0x400):
        raise SQLiteStoragePlanError('storage source is not one owned regular file')
    return info


class _Budget:
    def __init__(self, timeout, max_bytes):
        if (type(timeout) not in (int, float) or not math.isfinite(timeout)
                or not 0 < timeout <= 120 or type(max_bytes) is not int
                or not 0 < max_bytes <= 16 * 1024**3):
            raise ValueError('invalid bounded storage inspection budget')
        self.deadline, self.remaining, self.rows = time.monotonic() + timeout, max_bytes, 0

    def check(self):
        remaining_sqlite_timeout(self.deadline)

    def consume(self, length):
        self.check()
        self.remaining -= length
        if self.remaining < 0:
            raise SQLiteStoragePlanError('storage inspection byte budget exhausted')


class _Handles:
    def __init__(self):
        self.active = []

    def own(self, handle):
        self.active.append(handle)
        return handle

    def close(self, primary=None):
        errors = []
        for handle in list(reversed(self.active)):
            try:
                handle.close()
            except BaseException as error:
                errors.append(error)
            else:
                self.active.remove(handle)
        if self.active and self not in _PENDING_CLEANUP:
            _PENDING_CLEANUP.append(self)
        elif not self.active and self in _PENDING_CLEANUP:
            _PENDING_CLEANUP.remove(self)
        if errors:
            if primary is not None:
                for error in errors:
                    primary.add_note('storage inspection cleanup: ' + type(error).__name__)
            else:
                raise SQLiteStoragePlanError('storage inspection handle closure is unconfirmed') from errors[0]


def retry_storage_inspection_cleanup():
    """Retry retained owned handles; never claim clean shutdown on close error."""
    for owner in list(_PENDING_CLEANUP):
        owner.close()
    return not _PENDING_CLEANUP


def _family(path, owner):
    result = {}
    for label, suffix in (('main', ''), ('wal', '-wal'), ('journal', '-journal')):
        member = path.with_name(path.name + suffix)
        try:
            info = _regular(member)
        except FileNotFoundError:
            if label == 'main':
                raise SQLiteStoragePlanError('storage source is unavailable')
            result[label] = None
            continue
        handle = owner.own(_windows_file_lease(member, access=0x80000080, share=3, creation=3))
        if _identity(os.fstat(handle.fileno())) != _identity(info):
            raise SQLiteStoragePlanError('storage source changed while taking its lease')
        result[label] = (member, handle, _identity(info))
    return result


def _hash_family(family, budget):
    facts = {}
    for label, item in family.items():
        if item is None:
            facts[label] = None
            continue
        path, handle, identity = item
        before = _regular(path)
        if _identity(before) != identity:
            raise SQLiteStoragePlanError('storage source identity changed')
        budget.consume(before.st_size)
        handle.seek(0)
        digest = hashlib.sha256()
        remaining = before.st_size
        while remaining:
            budget.check()
            chunk = handle.read(min(1024 * 1024, remaining))
            if not chunk:
                raise SQLiteStoragePlanError('storage source shortened during inspection')
            digest.update(chunk)
            remaining -= len(chunk)
        if handle.read(1):
            raise SQLiteStoragePlanError('storage source grew during inspection')
        after = _regular(path)
        if (_identity(after) != identity or after.st_size != before.st_size
                or after.st_mtime_ns != before.st_mtime_ns):
            raise SQLiteStoragePlanError('storage source changed during hashing')
        facts[label] = dict(**identity, bytes=after.st_size, sha256=digest.hexdigest())
    return facts


def _freeze_checkpointed_wal_main(path, members, owner):
    """Allow a sidecar-free WAL main only while Windows denies all writers.

    A normal RO SQLite open can CREATE WAL/SHM here. Immutable mode is safe
    only after acquiring this actual file lease, never from a caller flag.
    Existing write handles prevent acquisition; fresh ones are denied until
    the owned connection has closed. All family pins are still rechecked.
    """
    if members['wal'] is not None or members['journal'] is not None:
        return False
    main = members['main'][1]
    main.seek(0)
    header = main.read(100)
    if not header.startswith(b'SQLite format 3\x00') or header[18:20] != b'\x02\x02':
        return False
    frozen = owner.own(_windows_file_lease(path, access=0x80000080, share=1, creation=3))
    if _identity(os.fstat(frozen.fileno())) != members['main'][2]:
        raise SQLiteStoragePlanError('checkpointed WAL main changed before its read lease')
    frozen.seek(0)
    if frozen.read(100) != header:
        raise SQLiteStoragePlanError('checkpointed WAL header changed before its read lease')
    if any(io_path(path.with_name(path.name + suffix)).exists()
           for suffix in ('-wal', '-journal')):
        raise SQLiteStoragePlanError('checkpointed WAL family changed before its read lease')
    return True


def _relative_target(value):
    if (type(value) is not dict or set(value) != {'family', 'path'}
            or type(value['path']) is not str or not 1 <= len(value['path']) <= 240
            or any(character in value['path'] for character in ('\\', ':', '\x00'))):
        raise SQLiteStoragePlanError('invalid explicit storage target')
    relative = Path(value['path'])
    if (relative.is_absolute() or '..' in relative.parts or '.' in relative.parts
            or relative.as_posix() != value['path']):
        raise SQLiteStoragePlanError('storage target is not a canonical relative path')
    family = value['family']
    if family in ('finance', 'registry'):
        valid = value['path'] == 'data/trading_bot.db'
    elif family == 'venue':
        match = _VENUE.fullmatch(value['path'])
        valid = match is not None
        if valid:
            try:
                date.fromisoformat(match[1])
            except ValueError as error:
                raise SQLiteStoragePlanError('capture target has an invalid partition day') from error
    elif family == 'receipts':
        valid = _RECEIPT.fullmatch(value['path']) is not None
    else:
        valid = False
    if not valid:
        raise SQLiteStoragePlanError('target is outside the registered storage family')
    return relative, family


def _select(root, value):
    relative, family = _relative_target(value)
    path = checked_path(root / relative, label='registered storage target')
    if not path.is_relative_to(root):
        raise SQLiteStoragePlanError('storage target left its registered root')
    if family == 'venue':
        # The actual writer stores streams below its root, but seals the
        # whole UTC partition at writer.root/integrity/day.json. Preserve the
        # older direct-partition seal check as well.
        directories = [path.parent]
        if path.parent.name in ('overview', 'depth', 'trades', 'l2_stream'):
            directories.append(path.parent.parent)
        for directory in directories:
            seal = directory / 'integrity' / (path.stem + '.json')
            checked_path(seal, label='capture seal')
            if io_path(seal).exists():
                raise SQLiteStoragePlanError('sealed capture partition is immutable')
    return path, family


def decode_sqlite_storage_inspection(raw, *, expected_sha256):
    """Read one explicitly pinned private plan, without touching any source DB.

    A matching content hash proves neither operator permission nor fresh source
    state. Apply still requires native ownership, barriers and live rechecks.
    """
    if type(raw) is str:
        raw = raw.encode('utf8')
    if type(raw) is not bytes or len(raw) > MAX_PLAN_BYTES:
        raise SQLiteStoragePlanError('private storage plan exceeds its byte bound')

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise SQLiteStoragePlanError('duplicate private storage plan key')
            result[key] = value
        return result

    def sha(value):
        if type(value) is not str or re.fullmatch(r'[0-9a-f]{64}', value) is None:
            raise SQLiteStoragePlanError('invalid private storage digest')
        return value

    def shape(value, keys):
        if type(value) is not dict or set(value) != set(keys):
            raise SQLiteStoragePlanError('unknown private storage plan shape')

    def identity(value):
        shape(value, ('device', 'inode'))
        for item in value.values():
            if (type(item) is not str or len(item) > 64
                    or re.fullmatch(r'0|[1-9][0-9]*', item) is None):
                raise SQLiteStoragePlanError('invalid physical storage identity')

    try:
        plan = json.loads(raw, object_pairs_hook=unique,
            parse_constant=lambda _value: (_ for _ in ()).throw(ValueError('nonfinite JSON')))
    except (ValueError, UnicodeError, RecursionError) as error:
        raise SQLiteStoragePlanError('private storage plan is not bounded canonical JSON') from error
    shape(plan, ('schema_version', 'kind', 'root', 'root_identity', 'targets', 'python_sqlite',
        'apply_ready', 'original_commit_or_first_ack_verified', 'account_authority_verified',
        'logical_application_rows_mutated', 'operation_started', 'plan_sha256'))
    sha(expected_sha256)
    if (sha(plan['plan_sha256']) != expected_sha256
            or type(plan['schema_version']) is not int or plan['schema_version'] != 1
            or plan['kind'] != 'sqlite_offline_storage_inspection_v1'):
        raise SQLiteStoragePlanError('private storage plan differs from its explicit pin')
    for name in ('apply_ready', 'original_commit_or_first_ack_verified', 'account_authority_verified',
                 'logical_application_rows_mutated', 'operation_started'):
        if plan[name] is not False:
            raise SQLiteStoragePlanError('inspection cannot grant migration or account authority')
    if (type(plan['root']) is not str or not Path(plan['root']).is_absolute()
            or str(plan['root']).startswith(('\\\\', '//')) or '..' in Path(plan['root']).parts
            or type(plan['python_sqlite']) is not str
            or re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+', plan['python_sqlite']) is None):
        raise SQLiteStoragePlanError('invalid private plan root or engine identity')
    identity(plan['root_identity'])
    targets = plan['targets']
    if type(targets) is not list or not 1 <= len(targets) <= MAX_TARGETS:
        raise SQLiteStoragePlanError('invalid private storage target count')
    seen, seen_paths, member_identities, total_rows = set(), set(), set(), 0
    for target in targets:
        shape(target, ('family', 'path', 'identity', 'source_files', 'observed_journal_mode',
            'inspection_connection_sync', 'schema_sha256', 'logical_sha256', 'rows'))
        _relative_target({key: target[key] for key in ('family', 'path')})
        relative_key = target['path'].casefold()
        if relative_key in seen_paths:
            raise SQLiteStoragePlanError('private plan selects one Windows path more than once')
        seen_paths.add(relative_key)
        identity(target['identity'])
        key = tuple(target['identity'][name] for name in ('device', 'inode'))
        if key in seen:
            raise SQLiteStoragePlanError('private plan aliases a selected source')
        seen.add(key)
        if (target['observed_journal_mode'] not in ('wal', 'delete', 'truncate', 'persist', 'memory', 'off')
                or type(target['inspection_connection_sync']) is not int
                or target['inspection_connection_sync'] not in (0, 1, 2, 3)):
            raise SQLiteStoragePlanError('invalid observed connection settings')
        sha(target['schema_sha256']); sha(target['logical_sha256'])
        shape(target['source_files'], ('main', 'wal', 'journal'))
        for label, member in target['source_files'].items():
            if member is None and label != 'main':
                continue
            shape(member, ('device', 'inode', 'bytes', 'sha256'))
            identity({name: member[name] for name in ('device', 'inode')})
            member_key = tuple(member[name] for name in ('device', 'inode'))
            if member_key in member_identities:
                raise SQLiteStoragePlanError('private plan aliases raw storage members')
            member_identities.add(member_key)
            if type(member['bytes']) is not int or not 0 <= member['bytes'] <= 16 * 1024**3:
                raise SQLiteStoragePlanError('invalid raw storage member size')
            sha(member['sha256'])
        if any(target['source_files']['main'][name] != target['identity'][name] for name in ('device', 'inode')):
            raise SQLiteStoragePlanError('raw main file differs from target identity')
        rows = target['rows']
        if type(rows) is not dict or not 1 <= len(rows) <= MAX_SCHEMA_OBJECTS:
            raise SQLiteStoragePlanError('invalid private logical row inventory')
        for name, count in rows.items():
            _quoted(name)
            if type(count) is not int or not 0 <= count <= MAX_ROWS:
                raise SQLiteStoragePlanError('invalid native row count')
            total_rows += count
    if total_rows > MAX_ROWS:
        raise SQLiteStoragePlanError('private plan exceeds its row bound')
    declared = plan.pop('plan_sha256')
    if hashlib.sha256(_canonical(plan)).hexdigest() != declared:
        raise SQLiteStoragePlanError('private storage plan content changed')
    plan['plan_sha256'] = declared
    return plan


def _query(connection, budget, sql, parameters=()):
    budget.check()
    milliseconds = max(0, int(remaining_sqlite_timeout(budget.deadline) * 1000))
    connection.execute(f'PRAGMA busy_timeout={milliseconds}')
    return connection.execute(sql, parameters)


def _quoted(name):
    if type(name) is not str or not name or '\x00' in name:
        raise SQLiteStoragePlanError('invalid schema identifier')
    return '"' + name.replace('"', '""') + '"'


def _cell(kind, value):
    if kind == b'null' and value is None:
        return ['null']
    if kind == b'integer' and type(value) is int:
        return ['integer', str(value)]
    if kind == b'real' and type(value) is float:
        return ['real', value.hex()]
    if kind in (b'text', b'blob') and type(value) is bytes:
        return [kind.decode('ascii'), base64.b64encode(value).decode('ascii')]
    raise SQLiteStoragePlanError('unknown native SQLite storage class')


def _logical(connection, budget):
    table_list = _query(connection, budget, 'PRAGMA main.table_list').fetchmany(MAX_SCHEMA_OBJECTS + 3)
    if len(table_list) > MAX_SCHEMA_OBJECTS + 2:
        raise SQLiteStoragePlanError('native storage table metadata budget exhausted')
    native_tables = {row[1]: (row[2], row[4]) for row in table_list if row[0] == b'main'}
    if any(kind == b'virtual' for kind, _wr in native_tables.values()):
        raise SQLiteStoragePlanError('virtual storage tables are not qualified for migration')
    schema = _query(connection, budget,
        "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").fetchmany(MAX_SCHEMA_OBJECTS + 1)
    if len(schema) > MAX_SCHEMA_OBJECTS:
        raise SQLiteStoragePlanError('storage schema object budget exhausted')
    digest, counts, schema_digest = hashlib.sha256(), {}, hashlib.sha256()
    for row in schema:
        raw = _canonical([None if item is None else base64.b64encode(item).decode('ascii') for item in row])
        budget.consume(len(raw)); schema_digest.update(raw + b'\n')
        if row[0] != b'table':
            continue
        table = row[1].decode('utf8')
        native_kind, without_rowid = native_tables.get(row[1], (None, None))
        if native_kind not in (b'table', b'shadow') or type(without_rowid) is not int or without_rowid not in (0, 1):
            raise SQLiteStoragePlanError('native table identity is unavailable')
        columns = _query(connection, budget, 'PRAGMA table_xinfo(' + _quoted(table) + ')').fetchmany(257)
        if not columns or len(columns) > 256:
            raise SQLiteStoragePlanError('storage column budget exhausted')
        names = [column[1].decode('utf8') for column in columns]
        projection = ','.join(_quoted(name) for name in names)
        types = ','.join('typeof(' + _quoted(name) + ')' for name in names)
        has_rowid = without_rowid == 0
        if not has_rowid:
            primary = [column[1].decode('utf8') for column in sorted(columns, key=lambda c: c[5]) if column[5]]
            if not primary:
                raise SQLiteStoragePlanError('storage table lacks deterministic primary identity')
            order = ','.join(_quoted(name) for name in primary)
        else:
            if any(name.lower() == 'rowid' for name in names):
                raise SQLiteStoragePlanError('shadowed rowid needs a separately qualified reader')
            order = 'rowid'
        cursor = _query(connection, budget, 'SELECT ' + ('rowid,' if has_rowid else '') + types + ',' + projection
                        + ' FROM ' + _quoted(table) + ' ORDER BY ' + order)
        count = 0
        digest.update(_canonical(['table', table, names]) + b'\n')
        while True:
            budget.check()
            row = cursor.fetchone()
            if row is None:
                break
            budget.rows += 1; count += 1
            if budget.rows > MAX_ROWS:
                raise SQLiteStoragePlanError('storage row budget exhausted')
            row_identity = [['rowid', str(row[0])]] if has_rowid else []
            cells = row[1:] if has_rowid else row
            raw = _canonical(row_identity + [_cell(kind, value)
                for kind, value in zip(cells[:len(names)], cells[len(names):])])
            budget.consume(len(raw)); digest.update(raw + b'\n')
        counts[table] = count
    return dict(schema_sha256=schema_digest.hexdigest(), logical_sha256=digest.hexdigest(), rows=counts)


def _registered_schema(connection, budget, path, family, identity):
    tables = {row[0].decode('utf8') for row in _query(connection, budget,
        "SELECT name FROM sqlite_master WHERE type='table'").fetchmany(MAX_SCHEMA_OBJECTS + 1)}
    required = {'finance': {'trades', 'futures_state', 'open_positions'},
                'registry': {'experiment_registry'}, 'venue': {'venue_events'}}
    if family != 'receipts':
        if not required[family] <= tables:
            raise SQLiteStoragePlanError('target does not have its registered application schema')
        return
    from core.original_receipt_segments import _HEADER, _HEADER_SQL
    from core.original_receipt_store import _FACTS, _WITNESSES
    if tables != {_HEADER, _FACTS, _WITNESSES}:
        raise SQLiteStoragePlanError('receipt namespace contains an unknown schema')
    ddl = _query(connection, budget, 'SELECT sql FROM sqlite_master WHERE name=?', (_HEADER,)).fetchone()
    rows = _query(connection, budget, 'SELECT * FROM ' + _quoted(_HEADER)).fetchmany(2)
    if ddl != (_HEADER_SQL.encode('utf8'),) or len(rows) != 1 or len(rows[0]) != 9:
        raise SQLiteStoragePlanError('receipt header is not the original closed schema')
    version, segment, scope, created, sealed, dev, ino, page_size, limit = rows[0]
    if (version != 1 or segment.decode('ascii') != path.stem[8:] or sealed != 0
            or type(created) is not int or created < 0 or page_size != 4096
            or type(limit) is not int or limit <= 0
            or dev.decode('ascii') != identity['device'] or ino.decode('ascii') != identity['inode']):
        raise SQLiteStoragePlanError('receipt segment is sealed or belongs to another physical file')
    declared = json.loads(scope.decode('utf8'))
    if any(declared.get(key) != part for key, part in zip(('bot','mode','venue'), path.parts[-4:-1])):
        raise SQLiteStoragePlanError('receipt namespace differs from its original header scope')


def inspect_sqlite_targets(root, selection, *, timeout=30., max_bytes=256 * 1024**2):
    """Return a private immutable candidate plan; no apply capability is minted.

    Main/WAL/journal contents must remain byte-identical during the RO read.
    SHM is native coordination/cache, not commit evidence. Connection sync is
    deliberately reported as a current RO setting, never an original ACK.
    """
    if os.name != 'nt':
        raise SQLiteStoragePlanError('storage inspection leases require the supported Windows host')
    if _PENDING_CLEANUP:
        raise SQLiteStoragePlanError('a prior inspection still owns unclosed handles')
    root = checked_path(root, label='registered application root')
    if not io_path(root).is_dir() or str(root).startswith(('\\\\', '//')):
        raise SQLiteStoragePlanError('storage inspection requires a local registered directory')
    root_identity = _identity(io_path(root).stat())
    if type(selection) not in (list, tuple) or not 1 <= len(selection) <= MAX_TARGETS:
        raise SQLiteStoragePlanError('explicit storage target count is outside its bound')
    budget, targets, seen, seen_paths = _Budget(timeout, max_bytes), [], set(), set()
    for requested in selection:
        path, family = _select(root, requested)
        relative_key = requested['path'].casefold()
        if relative_key in seen_paths:
            raise SQLiteStoragePlanError('storage target is selected more than once')
        seen_paths.add(relative_key)
        owner, primary = _Handles(), None
        try:
            members = _family(path, owner)
            identity = members['main'][2]
            key = (identity['device'], identity['inode'])
            if key in seen:
                raise SQLiteStoragePlanError('storage target is selected more than once')
            seen.add(key)
            before = _hash_family(members, budget)
            frozen_wal_main = _freeze_checkpointed_wal_main(path, members, owner)
            connection = owner.own(sqlite3.connect(sqlite_file_uri(path, mode='ro')
                + ('&immutable=1' if frozen_wal_main else ''), uri=True,
                timeout=remaining_sqlite_timeout(budget.deadline)))
            harden_sqlite_connection(connection, close_on_failure=False)
            connection.text_factory = bytes
            connection.set_progress_handler(lambda: int(time.monotonic() >= budget.deadline), 1000)
            _query(connection, budget, 'PRAGMA query_only=ON')
            _query(connection, budget, 'BEGIN')
            mode = _query(connection, budget, 'PRAGMA main.journal_mode').fetchone()[0].decode('ascii')
            if frozen_wal_main:
                # Immutable SQLite reports its reader mode as DELETE; retain
                # the pinned native source header's actual WAL format instead.
                if mode != 'delete':
                    raise SQLiteStoragePlanError('unexpected immutable reader mode')
                mode = 'wal'
            sync = _query(connection, budget, 'PRAGMA main.synchronous').fetchone()[0]
            _registered_schema(connection, budget, path, family, identity)
            logical = _logical(connection, budget)
            after = _hash_family(members, budget)
            if before != after:
                raise SQLiteStoragePlanError('source changed while its plan was being inspected')
            _select(root, requested)
            # Also reject a new native rollback/WAL member absent at lease time.
            for label, suffix in (('wal','-wal'), ('journal','-journal')):
                if members[label] is None and io_path(path.with_name(path.name + suffix)).exists():
                    raise SQLiteStoragePlanError('source family changed during inspection')
            targets.append(dict(family=family, path=requested['path'], identity=identity,
                source_files=before, observed_journal_mode=mode,
                inspection_connection_sync=sync, **logical))
        except BaseException as error:
            primary = error
            raise
        finally:
            owner.close(primary)
    if _identity(io_path(root).stat()) != root_identity:
        raise SQLiteStoragePlanError('registered storage root changed during inspection')
    plan = dict(schema_version=1, kind='sqlite_offline_storage_inspection_v1',
        root=str(root), root_identity=root_identity, targets=targets,
        python_sqlite=sqlite3.sqlite_version, apply_ready=False,
        original_commit_or_first_ack_verified=False, account_authority_verified=False,
        logical_application_rows_mutated=False, operation_started=False)
    raw = _canonical(plan)
    if len(raw) > MAX_PLAN_BYTES:
        raise SQLiteStoragePlanError('private storage plan exceeds its byte bound')
    plan['plan_sha256'] = hashlib.sha256(raw).hexdigest()
    return decode_sqlite_storage_inspection(_canonical(plan), expected_sha256=plan['plan_sha256'])
