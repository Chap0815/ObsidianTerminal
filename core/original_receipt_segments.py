"""Single-owner, bounded receipt segments; no financial connection or truth grant.

Deduplication covers the retained namespace. Retention deliberately removes old
evidence; it cannot promise lifetime deduplication after that evidence is gone.
The physical bound includes a conservative rollback-journal reserve, rather
than treating SQLite's advisory journal_size_limit as a quota.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
from uuid import uuid4

import portalocker

from core.original_receipt_store import (
    ReceiptStore, _FACTS, _WITNESSES, _validate_record, _validate_witness,
)
from trading.file_paths import io_path, logical_path, sqlite_file_uri
from trading.original_persistence_receipts import (
    MAX_FACT_BYTES, ClockSample, OperationContext, ReceiptQueue, canonical, runtime_clock_sample,
)

_SEGMENT = re.compile(r'receipt-([0-9a-f]{32})\.sqlite\Z')
_LEASE = 'namespace.lease'
_HEADER = 'original_receipt_segment_v1'
_PAGE = 4096
_JOURNAL_OVERHEAD = 65536
_HEADER_SQL = f'''CREATE TABLE {_HEADER} (
    schema_version INTEGER NOT NULL, segment_id TEXT NOT NULL,
    scope_json TEXT NOT NULL, created_ms INTEGER NOT NULL,
    sealed INTEGER NOT NULL, file_dev TEXT NOT NULL, file_ino TEXT NOT NULL,
    page_size INTEGER NOT NULL, segment_limit INTEGER NOT NULL)'''


def _segment_uri(path, *, mode):
    if not path.drive.startswith('\\') and io_path(path, keep_short=True) != path:
        return sqlite_file_uri(path, mode=mode)
    return path.as_uri() + '?mode=' + mode


def _plain(path, *, directory=False):
    info = io_path(path, keep_short=True).lstat()
    if (stat.S_ISLNK(info.st_mode)
            or getattr(info, 'st_file_attributes', 0) & 0x400
            or (not directory and (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1))
            or (directory and not stat.S_ISDIR(info.st_mode))):
        raise ValueError('receipt path must be a plain, unlinked owned file/directory')
    return info


def _identity(info):
    return (info.st_dev, info.st_ino)


class SegmentedReceiptBackend:
    """Resource-free constructor; initialize/append/close belong to one thread.

    Capacity retention may remove a deterministically ordered sealed segment
    even before its age limit. Unknown creation times sort by immutable UUID.
    Unknown files, ambiguous headers, links and orphaned journals
    stop the namespace. No data is silently adopted or deleted.
    """
    def __init__(self, directory, *, scope, clock=runtime_clock_sample,
                 segment_bytes=64 * 1024 * 1024, max_segments=128,
                 namespace_bytes=8 * 1024**3, retention_days=30):
        directory = os.fspath(directory)
        if type(directory) is not str or not os.path.isabs(directory):
            raise ValueError('receipt directory must be absolute')
        if not callable(clock):
            raise ValueError('receipt clock is required')
        for value, low, high in ((segment_bytes, 256 * 1024, 1024**3),
                                 (max_segments, 2, 1024),
                                 (namespace_bytes, 1024 * 1024, 1024**4),
                                 (retention_days, 1, 3650)):
            if type(value) is not int or not low <= value <= high:
                raise ValueError('invalid bounded receipt retention limit')
        if segment_bytes % _PAGE or namespace_bytes < 3 * segment_bytes + _JOURNAL_OVERHEAD:
            raise ValueError('receipt quota cannot reserve a full rollback journal')
        context = OperationContext('scope-validation', 'scope-validation', '0'*64, '0'*64,
                                   scope, None, ReceiptQueue(max_items=1))
        drive = Path(directory).drive
        if os.name == 'nt' and drive.startswith('\\\\?\\') and drive.endswith(':'):
            self.directory = logical_path(directory, label='receipt directory')
        else:
            self.directory = Path(os.path.normpath(directory))
        if 'scope_version' in context.scope and (
                self.directory.parent.name != 'credential-v2'
                or self.directory.name != context.scope['account_scope']):
            raise ValueError('credential namespace must use its explicit version/domain path')
        self.scope_bytes = canonical(dict(context.scope))
        self._namespace_version = 2 if 'scope_version' in context.scope else 1
        self.clock = clock
        self.segment_bytes, self.max_segments = segment_bytes, max_segments
        self.namespace_bytes, self.retention_ms = namespace_bytes, retention_days * 86400000
        self._lease = None
        self._lease_locked = False
        self._handles = []
        self._file_handles = []
        self._segments = {}
        self._active = None
        self._thread = None
        self._initialized = False
        self._closed = False
        self._close_unconfirmed = False
        self._health = {'segments': 0, 'bytes': 0, 'rotations': 0, 'pruned': 0,
                        'pendingRecovery': False, 'quota_state': 'not_initialized',
                        'age_retention': 'unknown'}

    def health(self):
        """Cached operational observations; no disk I/O and no authority grant."""
        return dict(self._health)

    def _owned_thread(self):
        if self._thread != threading.get_ident():
            raise ValueError('receipt backend belongs to its initializing writer thread')

    def _now(self):
        try:
            sample = self.clock()
        except Exception:
            sample = None
        now = sample.upper_ms if type(sample) is ClockSample else None
        self._health['age_retention'] = 'bounded_clock' if now is not None else 'paused_unknown_clock'
        return now

    def _check_ancestors(self):
        for path in reversed((self.directory, *self.directory.parents)):
            disk_path = io_path(path, keep_short=True)
            if disk_path.exists() or disk_path.is_symlink():
                _plain(path, directory=True)
            else:
                disk_path.mkdir()
                _plain(path, directory=True)

    def _inventory(self):
        _plain(self.directory, directory=True)
        found = {}
        journals = []
        with os.scandir(io_path(self.directory, keep_short=True)) as entries:
            for count, entry in enumerate(entries, 1):
                if count > self.max_segments + 2:
                    raise ValueError('receipt namespace inventory bound exceeded')
                path = self.directory / entry.name
                info = _plain(path)
                if entry.name == _LEASE:
                    if info.st_size > 4096:
                        raise ValueError('oversized receipt namespace lease')
                    if self._lease is not None and _identity(info) != _identity(os.fstat(self._lease.fileno())):
                        raise ValueError('receipt namespace lease identity changed')
                elif _SEGMENT.fullmatch(entry.name):
                    if info.st_size > self.segment_bytes:
                        raise ValueError('receipt segment exceeds physical quota')
                    found[entry.name] = info
                elif entry.name.endswith('.sqlite-journal'):
                    base = entry.name.removesuffix('-journal')
                    ours = (self._active is not None and base == self._active['path'].name
                            and self._active.get('connection') is not None)
                    if not _SEGMENT.fullmatch(base) or (self._initialized and not ours):
                        raise ValueError('unknown receipt namespace file or orphaned sidecar')
                    journals.append((base, path))
                else:
                    raise ValueError('unknown receipt namespace file or orphaned sidecar')
        if len(found) > self.max_segments:
            raise ValueError('receipt segment count exceeded')
        if len(journals) > 1:
            raise ValueError('multiple receipt rollback journals violate single writer ownership')
        for base, journal in journals:
            if base not in found:
                raise ValueError('unknown receipt namespace file or orphaned sidecar')
            self._journal_header(journal)
        if self._initialized and set(found) != set(self._segments):
            raise ValueError('receipt segment inventory changed')
        for name, meta in self._segments.items():
            if name not in found or _identity(found[name]) != meta['identity']:
                raise ValueError('receipt segment file identity changed')
            if (meta.get('sealed') and 'file_signature' in meta
                    and (found[name].st_size, found[name].st_mtime_ns) != meta['file_signature']):
                raise ValueError('sealed receipt segment changed outside its owner')
        return found

    def _journal_header(self, path):
        """Bounded format admission, not independent journal authentication.

        SQLite owns the actual checksums, page replay and journal deletion.
        A candidate alone never authorizes opening its database for recovery.
        """
        info = _plain(path)
        if not 28 <= info.st_size <= 2 * self.segment_bytes + _JOURNAL_OVERHEAD:
            raise ValueError('receipt rollback journal byte bound exceeded')
        file = open(io_path(path, keep_short=True), 'rb')
        self._file_handles.append(file)
        try:
            if _identity(os.fstat(file.fileno())) != _identity(info):
                raise ValueError('receipt rollback journal changed before read')
            header = file.read(28)
        finally:
            try:
                file.close()
            except BaseException:
                self._close_unconfirmed = True
                self._health['quota_state'] = 'close_unconfirmed'
                raise
            else:
                self._file_handles.remove(file)
        magic = header[:8]
        records = int.from_bytes(header[8:12], 'big')
        pages = int.from_bytes(header[16:20], 'big')
        sector = int.from_bytes(header[20:24], 'big')
        page = int.from_bytes(header[24:28], 'big')
        if (magic not in (bytes(8), bytes.fromhex('d9d505f920a163d7'))
                or (magic == bytes(8) and records != 0)
                or not (records <= self.segment_bytes // _PAGE or records == 0xffffffff)
                or not 1 <= pages <= self.segment_bytes // _PAGE
                or page != _PAGE or not 512 <= sector <= 65536
                or sector & (sector - 1)):
            raise ValueError('invalid receipt rollback journal header')
        return _identity(info)

    def _probe_before_recovery(self, meta):
        journal = meta['path'].with_name(meta['path'].name + '-journal')
        if not io_path(journal, keep_short=True).exists():
            return
        if not self._lease_locked:
            raise ValueError('receipt rollback recovery requires namespace lease')
        journal_identity = self._journal_header(journal)
        # immutable=1 deliberately ignores rollback journals. It is used ONLY
        # for pre-recovery header/identity admission, never to read fact truth.
        # An unreadable proof header fails closed; arbitrary damaged databases
        # are not promised recoverable by this narrowly scoped mechanism.
        conn = sqlite3.connect(_segment_uri(meta['path'], mode='ro') + '&immutable=1',
                               uri=True, timeout=0.025)
        self._handles.append(conn)
        meta['connection'] = conn
        from sqlite_safety import harden_sqlite_connection
        harden_sqlite_connection(conn, close_on_failure=False)
        self._validate_header(meta)
        # SQLite still needs to apply its rollback journal after this probe.
        self._release_connection(meta, pin_signature=False)
        if (_identity(_plain(meta['path'])) != meta['identity']
                or _identity(_plain(journal)) != journal_identity):
            raise ValueError('receipt recovery file identity changed')

    def _open(self, meta, *, create=False):
        path = meta['path']
        original = _plain(path)
        if _identity(original) != meta['identity']:
            raise ValueError('receipt segment replaced before open')
        if (meta.get('sealed') and 'file_signature' in meta
                and (original.st_size, original.st_mtime_ns) != meta['file_signature']):
            raise ValueError('sealed receipt segment changed outside its owner')
        if not create:
            self._probe_before_recovery(meta)
        from sqlite_safety import open_sqlite_rw
        def retain(connection):
            # Retain before setup: failed-close handles still belong to us.
            self._handles.append(connection)
            meta['connection'] = connection
        # Keep the original 25 ms SQLite lock-wait cap. Resource setup has its
        # own explicit 5 s budget per RW open, including recovery and rotation;
        # this is not a latency promise for the complete backend initialize.
        conn = open_sqlite_rw(_segment_uri(path, mode='rw'), uri=True, timeout=0.025,
                              on_open=retain, close_on_failure=False, setup_timeout=5.0)
        if _identity(_plain(path)) != meta['identity']:
            raise ValueError('receipt segment replaced during open')
        if not create:
            self._validate_header(meta)
            if conn.execute('PRAGMA journal_mode').fetchone()[0] != 'delete':
                raise ValueError('receipt segment requires DELETE rollback journal')
        pages = self.segment_bytes // _PAGE
        actual = conn.execute(f'PRAGMA max_page_count={pages}').fetchone()[0]
        if conn.execute('PRAGMA page_size').fetchone()[0] != _PAGE or actual != pages:
            raise ValueError('receipt physical SQLite page bound unavailable')
        return conn

    def _release_connection(self, meta, *, pin_signature=True):
        conn = meta.get('connection')
        if conn is not None:
            try:
                conn.close()
            except BaseException:
                self._close_unconfirmed = True
                self._health['quota_state'] = 'close_unconfirmed'
                raise
            self._handles.remove(conn)
            meta['connection'] = None
            if not pin_signature:
                return
            info = _plain(meta['path'])
            signature = (info.st_size, info.st_mtime_ns)
            if meta.get('sealed') and meta.get('file_signature', signature) != signature:
                raise ValueError('sealed receipt segment changed outside its owner')
            meta['file_signature'] = signature

    def _validate_header(self, meta):
        conn = meta['connection']
        expected_tables = {_HEADER, _FACTS, _WITNESSES}
        schema = conn.execute('SELECT type,name,tbl_name FROM sqlite_master').fetchmany(10)
        if (len(schema) != 5 or {r[1] for r in schema if r[0] == 'table'} != expected_tables
                or {r[1] for r in schema if r[0] == 'index'} != {
                    'sqlite_autoindex_' + _FACTS + '_1', 'sqlite_autoindex_' + _WITNESSES + '_1'}):
            raise ValueError('unknown receipt segment schema object')
        if conn.execute('SELECT sql FROM sqlite_master WHERE name=?', (_HEADER,)).fetchone() != (_HEADER_SQL,):
            raise ValueError('incompatible receipt segment header schema')
        rows = conn.execute(f'SELECT * FROM {_HEADER}').fetchmany(2)
        if len(rows) != 1:
            raise ValueError('missing or ambiguous receipt segment header')
        version, identity, scope, created, sealed, dev, ino, page, limit = rows[0]
        if (version != self._namespace_version or identity != meta['id'] or type(scope) is not str
                or scope.encode('utf-8') != self.scope_bytes
                or type(created) is not int or created < 0 or type(sealed) is not int or sealed not in (0, 1)
                or (dev, ino) != tuple(map(str, meta['identity']))
                or page != _PAGE or limit != self.segment_bytes):
            raise ValueError('receipt segment scope/header/file identity mismatch')
        meta.update(created_ms=created, sealed=bool(sealed))

    def initialize(self):
        if self._closed or self._thread is not None:
            raise ValueError('receipt backend initialization is single use')
        self._thread = threading.get_ident()
        self._check_ancestors()
        self._inventory()
        lease_path = self.directory / _LEASE
        disk_lease = io_path(lease_path, keep_short=True)
        if disk_lease.exists():
            _plain(lease_path)
        self._lease = open(disk_lease, 'a+b', buffering=0)
        if _identity(_plain(lease_path)) != _identity(os.fstat(self._lease.fileno())):
            raise ValueError('receipt namespace lease replaced')
        portalocker.lock(self._lease, portalocker.LOCK_EX | portalocker.LOCK_NB)
        self._lease_locked = True
        self._lease.seek(0)
        header = canonical({'schema_version': self._namespace_version, 'scope': self.scope_bytes.decode('utf-8')})
        prior = self._lease.read(4097)
        if prior and prior != header:
            raise ValueError('receipt namespace belongs to a different scope')
        if not prior:
            self._lease.write(header)
            self._lease.flush()
            os.fsync(self._lease.fileno())
        inventory = self._inventory()
        self._quota()
        recover_budget = 32
        for name, info in sorted(inventory.items()):
            meta = {'path': self.directory / name, 'identity': _identity(info),
                    'id': _SEGMENT.fullmatch(name).group(1), 'connection': None}
            self._segments[name] = meta
            conn = self._open(meta)
            # A foreign DB is validated before ReceiptStore can create its tables.
            self._validate_header(meta)
            meta['store'] = ReceiptStore(conn, clock=self.clock, max_bytes=1024**3)
            while recover_budget:
                row = conn.execute(f'''SELECT CASE WHEN length(f.payload)<=? THEN f.payload END
                    FROM {_FACTS} f LEFT JOIN {_WITNESSES} w USING(record_id)
                    WHERE w.record_id IS NULL LIMIT 1''', (MAX_FACT_BYTES,)).fetchone()
                if row is None:
                    break
                if row[0] is None or canonical(_validate_record(row[0])['scope']) != self.scope_bytes:
                    raise ValueError('invalid pending receipt record during recovery')
                recover_budget -= 1
                try:
                    meta['store'].append(row[0])
                except (OSError, sqlite3.Error):
                    # Physical failures are still pending, not clean startup
                    # evidence. Corrupt schema/identity ValueErrors propagate.
                    break
            meta['pending_count'] = conn.execute(f'''SELECT COUNT(*) FROM {_FACTS} f
                LEFT JOIN {_WITNESSES} w USING(record_id) WHERE w.record_id IS NULL''').fetchone()[0]
            meta['pending'] = meta['pending_count'] > 0
            self._health['pendingRecovery'] |= meta['pending']
            if not meta['sealed']:
                if self._active is not None:
                    raise ValueError('multiple active receipt segments')
                self._active = meta
            else:
                self._release_connection(meta)
        self._initialized = True
        self._retain(now=self._now())
        if self._active is None:
            self._new_segment()
        self._quota()
        return True

    def _quota(self, *, extra=0):
        inventory = self._inventory()
        # DELETE journal records old pages plus per-page headers. Reserving
        # two complete databases covers those headers even for tiny pages.
        reserve = 2 * self.segment_bytes + _JOURNAL_OVERHEAD
        used = sum(info.st_size for info in inventory.values())
        self._health.update(segments=len(inventory), bytes=used, quota_state='ok')
        if used + reserve + extra > self.namespace_bytes:
            self._health['quota_state'] = 'exhausted'
            raise ValueError('receipt namespace cannot reserve rollback-journal headroom')

    def _new_segment(self):
        self._retain(now=self._now(), capacity=True)
        if len(self._segments) >= self.max_segments:
            self._health['quota_state'] = 'exhausted'
            raise ValueError('receipt segment count capacity reached')
        self._quota(extra=self.segment_bytes)
        identity = uuid4().hex
        path = self.directory / f'receipt-{identity}.sqlite'
        created = self._now()
        file = open(io_path(path, keep_short=True), 'x+b')
        self._file_handles.append(file)
        info = os.fstat(file.fileno())
        try:
            file.close()
        except BaseException:
            self._close_unconfirmed = True
            self._health['quota_state'] = 'close_unconfirmed'
            raise
        self._file_handles.remove(file)
        meta = {'path': path, 'id': identity, 'identity': _identity(info),
                'connection': None, 'sealed': False, 'created_ms': created or 0,
                'pending': False, 'pending_count': 0}
        self._segments[path.name] = meta
        conn = self._open(meta, create=True)
        conn.execute(_HEADER_SQL)
        conn.execute(f'INSERT INTO {_HEADER} VALUES (?,?,?,?,?,?,?,?,?)',
                     (self._namespace_version, identity, self.scope_bytes.decode('utf-8'), meta['created_ms'], 0,
                      *map(str, meta['identity']), _PAGE, self.segment_bytes))
        conn.commit()
        meta['store'] = ReceiptStore(conn, clock=self.clock, max_bytes=1024**3)
        self._active = meta
        self._validate_header(meta)

    def _seal(self):
        meta = self._active
        if meta is None:
            return
        conn = meta['connection']
        conn.execute(f'UPDATE {_HEADER} SET sealed=1')
        conn.commit()
        # Seal is a writer-owned change. Pin the committed immutable image.
        meta.pop('file_signature', None)
        meta['sealed'] = True
        self._release_connection(meta)
        self._active = None
        self._health['rotations'] += 1

    def _age_retention_due(self, meta, now):
        anchor = meta.get('retention_anchor_ms', meta['created_ms'])
        return now is not None and anchor > 0 and now - anchor >= self.retention_ms

    def _receipt_retention_anchor(self, meta, now):
        newest = meta['created_ms']
        rows = meta['connection'].execute(f'''
            SELECT f.record_id, f.payload_sha256, f.payload_bytes,
                   CASE WHEN length(f.payload) <= ? THEN f.payload END,
                   w.payload_sha256,
                   CASE WHEN length(w.payload) <= ? THEN w.payload END
            FROM {_FACTS} f LEFT JOIN {_WITNESSES} w USING(record_id)
            ORDER BY f.rowid DESC
        ''', (MAX_FACT_BYTES, MAX_FACT_BYTES))
        for record_id, digest, declared_bytes, raw, witness_digest, witness_raw in rows:
            if raw is None or witness_raw is None:
                raise ValueError('incomplete or oversized receipt in sealed segment retention')
            fact = _validate_record(raw)
            if (len(raw) != declared_bytes or hashlib.sha256(raw).hexdigest() != digest
                    or fact['record_id'] != record_id
                    or canonical(fact['scope']) != self.scope_bytes):
                raise ValueError('receipt fact conflicts with sealed segment retention')
            witness = _validate_witness(witness_raw, witness_digest, record_id, digest)
            witness_upper = witness['available_by_ms']
            fact_upper = fact.get('original_ack_upper_ms', witness_upper)
            if fact_upper is None or witness_upper is None:
                # Do not infer the age of a receipt without a usable clock bound.
                return 0
            newest = max(newest, fact_upper, witness_upper)
            if now - newest < self.retention_ms:
                # This bound is sufficient to defer deletion. Recheck once
                # it expires, since older insertions can carry later clocks.
                return newest
        return newest

    def _retain(self, *, now, capacity=False):
        candidates = sorted((m for m in self._segments.values() if m['sealed']),
                            key=lambda m: (m['created_ms'], m['id']))
        for meta in candidates:
            # Zero denotes unknown creation time, never epoch-zero evidence.
            # Unknown clocks pause age deletion; capacity deletion stays bounded
            # and deterministic (known timestamp, then immutable segment ID).
            age = self._age_retention_due(meta, now)
            pressure = capacity and (len(self._segments) >= self.max_segments
                or sum(_plain(m['path']).st_size for m in self._segments.values())
                   + 3 * self.segment_bytes + _JOURNAL_OVERHEAD > self.namespace_bytes)
            if not age and not pressure:
                continue
            if meta.get('connection') is not None:
                raise ValueError('cannot retain/delete a receipt segment with an open handle')
            # Pending facts are evidence of an interrupted witness, never a
            # disposable completed segment, even if its ordinary age expires.
            try:
                self._open(meta)
                if meta['pending']:
                    continue
                if not pressure:
                    # The sealed-file signature guards this cached bound.
                    meta['retention_anchor_ms'] = self._receipt_retention_anchor(meta, now)
                    if not self._age_retention_due(meta, now):
                        continue
            finally:
                self._release_connection(meta)
            self._inventory()
            if (_identity(_plain(meta['path'])) != meta['identity']
                    or meta['path'].parent != self.directory
                    or not _SEGMENT.fullmatch(meta['path'].name)):
                raise ValueError('receipt retention target identity changed')
            # Exact single file only; never recursively delete/move a path.
            io_path(meta['path'], keep_short=True).unlink()
            del self._segments[meta['path'].name]
            self._health['pruned'] += 1

    def _batch_excludes_sealed_receipts(self, identities):
        if len(self._segments) == 1:
            return True
        placeholders = ','.join('?' for _ in identities)
        for other in self._segments.values():
            if other is self._active:
                continue
            try:
                connection = self._open(other)
                if (not other['sealed'] or other['pending']
                        or connection.execute(f'SELECT 1 FROM {_FACTS} WHERE record_id IN ({placeholders}) LIMIT 1',
                                              tuple(identities)).fetchone() is not None):
                    return False
            finally:
                self._release_connection(other)
        now = self._now()
        # Let the singleton take its ordinary retention path whenever it could
        # prune a segment. A speculative batch never deletes a predecessor.
        return not any(other is not self._active and self._age_retention_due(other, now)
                       for other in self._segments.values())

    def _try_append_batch(self, raws):
        self._owned_thread()
        meta = self._active
        if (not self._initialized or self._closed or self._close_unconfirmed
                or meta is None or meta['pending']
                or not 2 <= len(raws) <= 8 or sum(map(len, raws)) > 512 * 1024):
            return 0

        facts, seen = [], set()
        reservations = []
        for raw in raws:
            try:
                record = _validate_record(raw)
                record_scope = canonical(record['scope'])
            except Exception:
                return 0
            record_id = record['record_id']
            if record_scope != self.scope_bytes or record_id in seen:
                return 0
            seen.add(record_id)
            facts.append((record_id, raw, hashlib.sha256(raw).hexdigest(), len(raw)))
            reservations.append(8 * ((len(raw) + _PAGE - 1) // _PAGE) * _PAGE + 65536)
        self._inventory()
        self._validate_header(meta)
        if meta['sealed'] or not self._batch_excludes_sealed_receipts(seen):
            return 0
        self._quota()
        available = self.namespace_bytes - self._health['bytes'] - 2 * self.segment_bytes - _JOURNAL_OVERHEAD
        if sum(reservations) > available:
            return 0
        try:
            accepted = meta['store']._append_new_batch(
                facts, reservations=reservations, segment_bytes=self.segment_bytes, page_size=_PAGE)
        except BaseException as primary:
            try:
                placeholders = ','.join('?' for _ in facts)
                count = meta['connection'].execute(f'''SELECT COUNT(*) FROM {_FACTS} f
                    LEFT JOIN {_WITNESSES} w USING(record_id)
                    WHERE f.record_id IN ({placeholders}) AND w.record_id IS NULL''',
                    tuple(row[0] for row in facts)).fetchone()[0]
                meta['pending_count'] = count
                meta['pending'] = self._health['pendingRecovery'] = count > 0
            except BaseException as cleanup:
                try:
                    BaseException.add_note(primary, 'Receipt batch pending readback: ' + type(cleanup).__name__)
                except BaseException:
                    pass
            raise
        if accepted:
            self._quota()
        return accepted

    def append(self, raw):
        self._owned_thread()
        if not self._initialized or self._closed or self._close_unconfirmed:
            raise ValueError('receipt backend is not initialized')
        record = _validate_record(raw)
        if canonical(record['scope']) != self.scope_bytes:
            raise ValueError('receipt record scope differs from namespace')
        self._inventory()
        match, match_pending, pending_segments = None, False, set()
        try:
            for meta in self._segments.values():
                if meta.get('connection') is None:
                    self._open(meta)
                self._validate_header(meta)
                conn = meta['connection']
                if meta['pending']:
                    pending_segments.add(meta['id'])
                row = conn.execute(f'''SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,
                    f.payload_sha256,w.record_id FROM {_FACTS} f LEFT JOIN {_WITNESSES} w
                    USING(record_id) WHERE f.record_id=?''',
                    (len(raw), record['record_id'])).fetchone()
                if row is not None:
                    if match is not None or row[:2] != (raw, hashlib.sha256(raw).hexdigest()):
                        raise ValueError('global original receipt identity conflict')
                    match = meta
                    match_pending = row[2] is None
                if meta is not self._active and meta is not match:
                    self._release_connection(meta)
            if match is not None:
                self._quota()
                store = ReceiptStore(match['connection'], clock=self.clock, max_bytes=1024**3)
                # Crucially: pending recovery goes to the OLD segment. Never
                # retry a failed fact commit as a fresh fact in a new segment.
                try:
                    result = store.append(raw)
                finally:
                    witness = match['connection'].execute(f'SELECT 1 FROM {_WITNESSES} '
                        'WHERE record_id=?', (record['record_id'],)).fetchone()
                    if match_pending and witness is not None:
                        match['pending_count'] -= 1
                        match.pop('retention_anchor_ms', None)
                    match['pending'] = match['pending_count'] > 0
                    if match_pending:
                        info = _plain(match['path'])
                        match['file_signature'] = (info.st_size, info.st_mtime_ns)
                if not match['pending']:
                    pending_segments.discard(match['id'])
                self._health['pendingRecovery'] = bool(pending_segments)
                self._quota()
                return result
            if pending_segments:
                self._health['pendingRecovery'] = True
                raise ValueError('recover pending original witness before accepting new receipt IDs')
            self._retain(now=self._now())
            needed = 8 * ((len(raw) + _PAGE - 1) // _PAGE) * _PAGE + 65536
            if needed + 65536 > self.segment_bytes:
                raise ValueError('receipt record cannot fit bounded segment with witness reserve')
            if self._active is None:
                self._new_segment()
            conn = self._active['connection']
            used = conn.execute('PRAGMA page_count').fetchone()[0] * _PAGE
            count = conn.execute(f'SELECT COUNT(*) FROM {_FACTS}').fetchone()[0]
            if used + needed > self.segment_bytes or count >= 100000:
                self._seal()
                self._new_segment()
            self._quota()
            try:
                return self._active['store'].append(raw)
            finally:
                result = self._active['connection'].execute(f'''SELECT w.record_id
                    FROM {_FACTS} f LEFT JOIN {_WITNESSES} w USING(record_id)
                    WHERE f.record_id=?''', (record['record_id'],)).fetchone()
                self._active['pending_count'] = int(result is not None and result[0] is None)
                self._active['pending'] = self._active['pending_count'] > 0
                self._health['pendingRecovery'] = self._active['pending']
                self._quota()
        finally:
            for meta in self._segments.values():
                if meta is not self._active and meta.get('connection') is not None:
                    self._release_connection(meta)

    def close(self):
        if self._closed:
            return True
        if self._thread is not None:
            self._owned_thread()
        failed = False
        for conn in tuple(self._handles):
            try:
                conn.close()
            except BaseException:
                failed = True
                self._close_unconfirmed = True
                self._health['quota_state'] = 'close_unconfirmed'
            else:
                self._handles.remove(conn)
                for meta in self._segments.values():
                    if meta.get('connection') is conn:
                        meta['connection'] = None
        for file in tuple(self._file_handles):
            try:
                file.close()
            except BaseException:
                failed = True
                self._close_unconfirmed = True
                self._health['quota_state'] = 'close_unconfirmed'
            else:
                self._file_handles.remove(file)
        if self._handles or self._file_handles:
            return False
        if self._lease is not None:
            try:
                if self._lease_locked:
                    portalocker.unlock(self._lease)
                    self._lease_locked = False
                self._lease.close()
            except BaseException:
                failed = True
            else:
                self._lease = None
        if failed:
            return False
        self._closed = True
        return True
