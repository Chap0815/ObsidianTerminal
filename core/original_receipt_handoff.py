"""Explicit DEV, original-writer receipt handoff; no persistence authority.

The decorator uses the existing backend_factory seam. Only the writer executes
SQLite. A handoff pauses subsequent appends while its actor pins fresh ordinary
DELETE snapshots. Queue publication, counters and this descriptor are not ACKs.
"""
from __future__ import annotations

from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from weakref import WeakKeyDictionary

from core.original_receipt_segments import SegmentedReceiptBackend
from core.original_receipt_store import (
    ReceiptWriter, _FACTS, _WITNESSES, _validate_record, _validate_witness,
)
from trading.original_persistence_receipts import (
    ClockSample, MAX_FACT_BYTES, _RUNTIME, canonical,
)

_REGISTRY = WeakKeyDictionary()
_REGISTRY_LOCK = threading.RLock()
_MAX_HANDLES = 32
_MAX_SECONDS = 30.0
_BACKEND_CLASS = SegmentedReceiptBackend
_ORIGIN_ROLES = (
    ('core.original_receipt_store', 'ReceiptWriter._run'),
    ('core.original_receipt_store', 'ReceiptWriter._close_backend_resources'),
    *tuple(('core.original_receipt_store', 'ReceiptStore.' + name) for name in
           ('append', '_check_schema', '_check_commit_settings', '_prior_witness')),
    *tuple(('core.original_receipt_segments', 'SegmentedReceiptBackend.' + name) for name in
           ('initialize', 'append', 'close', '_open', '_release_connection', '_validate_header',
            '_inventory', '_new_segment', '_seal', '_retain', '_age_retention_due',
            '_receipt_retention_anchor', '_quota', '_owned_thread',
            '_probe_before_recovery', '_journal_header', '_check_ancestors', '_now')),
)


class ReceiptHandoffError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class CommittedReceipt:
    record_id: str
    record_sha256: str
    witness_sha256: str
    witness_kind: str
    writer_id: str
    available_by_ms: int | None
    readback_upper_ms: int | None
    segment_path: Path
    segment_id: str
    file_identity: tuple


@dataclass(frozen=True, slots=True, eq=False)
class EntryReceiptHandoff:
    state: str
    reason: str
    entry_id: str
    invocation_id: str | None
    raw_record_id: str | None
    scope_bytes: bytes
    databases: tuple
    records: tuple
    deadline: float

    @property
    def receipt_scope(self):
        return json.loads(self.scope_bytes)


@dataclass(frozen=True, slots=True)
class _Entry:
    proof: CommittedReceipt
    raw: bytes
    witness: bytes


class DevReceiptHandoff:
    """Registry identity only; copying or reconstructing this type grants nothing."""
    __slots__ = ('__weakref__',)

    def backend_factory(self, directory, *, scope, clock):
        state = _actor(self)
        from trading.expectancy_artifact_store import _plain_path
        # The original backend lazily creates its scope directories in initialize.
        # Admit absent descendants without creating them on the actor thread.
        target = Path(os.path.abspath(os.fspath(directory)))
        parent = target
        while not parent.exists():
            if parent.parent == parent:
                raise ReceiptHandoffError('receipt backend has no explicit DEV ancestor')
            parent = parent.parent
        parent, _ = _plain_path(parent, directory=True)
        if (not target.is_relative_to(state['fixture'])
                or not parent.is_relative_to(state['fixture'])):
            raise ReceiptHandoffError('receipt backend outside explicit DEV fixture')
        if (type(scope) is not dict or scope.get('bot') != 'FUTREND'
                or scope.get('market_type') != 'swap'
                or scope.get('mode') != ('SIM' if state['owner'].simulation else 'LIVE')
                or scope.get('venue') != state['owner'].ex.id):
            raise ReceiptHandoffError('receipt backend differs from actual DEV owner')
        with state['condition']:
            if state['backend'] is not None or state['closing']:
                raise ReceiptHandoffError('DEV handoff backend factory is single use')
            _bind_origins(state)
            # Resource-free original constructor. initialize belongs to writer.
            original = SegmentedReceiptBackend(directory, scope=scope, clock=clock)
            if type(original) is not _BACKEND_CLASS:
                raise ReceiptHandoffError('actual original segmented backend required')
            backend = _HandoffBackend(state, original)
            state['backend'] = backend
            state['scope'] = backend.original.scope_bytes
            return backend


def authorize_dev_receipt_handoff(owner, *, workspace, fixture_root,
        authorization_reference, max_records=4096, max_bytes=32 * 1024**2, spot_service=None):
    from trading.expectancy_artifact_store import _plain_path, _text
    workspace, workspace_id = _plain_path(workspace, directory=True)
    fixture, fixture_id = _plain_path(fixture_root, directory=True)
    if (workspace != Path(__file__).resolve().parents[1] or fixture.is_relative_to(workspace)
            or workspace.is_relative_to(fixture) or getattr(owner, 'BOT_NAME', None) not in('FUTREND','SPOT','TREND')
            or type(getattr(owner, 'simulation', None)) is not bool):
        raise ReceiptHandoffError('explicit isolated DEV FUTREND owner required')
    if (type(max_records) is not int or not 3 <= max_records <= 4096
            or type(max_bytes) is not int or not 1024 <= max_bytes <= 32 * 1024**2):
        raise ReceiptHandoffError('invalid bounded receipt ledger')
    reference = _text(authorization_reference)
    spot=getattr(owner,'BOT_NAME',None)in('SPOT','TREND')
    if spot:
        from core.original_spot_capture_service import OriginalSpotCaptureService
        from trading.native_finance_receipt_producer import NativeFinanceReceiptBackend
        if(type(spot_service)is not OriginalSpotCaptureService or spot_service.host is not owner
                or Path(spot_service.fixture_root).resolve()!=fixture
                or type(spot_service.backend)is not NativeFinanceReceiptBackend
                or spot_service.writer.backend is not spot_service.backend
                or spot_service.writer.queue is not spot_service.queue):
            raise ReceiptHandoffError('exact original spot service/backend fixture required')
        spot_service._host()
    elif spot_service is not None:raise ReceiptHandoffError('FUTREND cannot borrow a spot service')
    handle = DevReceiptHandoff()
    state = dict(owner=owner, pid=os.getpid(), actor=threading.get_ident(),
        workspace=workspace, workspace_id=workspace_id, fixture=fixture, fixture_id=fixture_id,
        reference=reference, maximum_records=max_records, maximum_bytes=max_bytes,
        condition=threading.Condition(threading.RLock()), backend=None, scope=b'{}',
        worker=None, initialized=False, initializing=False, closing=False, busy=False,
        ledger=OrderedDict(), ledger_bytes=0, failed=OrderedDict(), evicted=OrderedDict(),
        lease=None, cursors=[], observer_unavailable=False)
    state['spot']=spot;state['spot_service']=spot_service
    if spot:
        state['backend']=spot_service.backend;state['scope']=canonical(spot_service.scope)
        _bind_origins(state)
    with _REGISTRY_LOCK:
        if len(_REGISTRY) >= _MAX_HANDLES:
            raise ReceiptHandoffError('DEV handoff handle capacity reached')
        _REGISTRY[handle] = state
    return handle


def _actor(handle):
    from trading.expectancy_artifact_store import _plain_path
    with _REGISTRY_LOCK:
        state = _REGISTRY.get(handle) if type(handle) is DevReceiptHandoff else None
    if (state is None or state['pid'] != os.getpid() or state['actor'] != threading.get_ident()):
        raise ReceiptHandoffError('original process and actor handoff identity required')
    if (_plain_path(state['workspace'], directory=True)[1] != state['workspace_id']
            or _plain_path(state['fixture'], directory=True)[1] != state['fixture_id']):
        raise ReceiptHandoffError('DEV handoff root identity changed')
    return state


def inspect_dev_receipt_handoff(handle):
    """Current registry/actor/root inspection; returned copies grant no authority."""
    state = _actor(handle)
    if 'origin_roles' in state:
        _check_origins(state)
    with state['condition']:
        if state['closing']:
            raise ReceiptHandoffError('receipt handoff is closing')
        result=dict(workspace=state['workspace'], fixture_root=state['fixture'],
            receipt_scope=json.loads(state['scope']), authorization_reference=state['reference'],
            process_id=state['pid'], thread_id=state['actor'],
            observer_unavailable=state['observer_unavailable'], retained_cursors=len(state['cursors']))
        closure=state.get('closed_spot')
        if closure is not None:
            from trading import expectancy_artifact_store as owners
            connection=closure.get('registry_connection')
            registry_present=connection is not None and owners._OWNERS.get(id(connection)) is not None
            result['closed_spot_publication']=dict(phase=closure['phase'],
                current_registry_owner_present=registry_present,
                retained_finance_tickets=len(closure['finance_cleanup']),
                retained_registry_owner=closure['registry_owner']is not None,
                persistent_data_state=None if closure['persistent_data']is None else closure['persistent_data']['state'],
                retained_receipt_connections=0 if closure['namespace']is None else len(closure['namespace']._retained),
                cleanup_keepalive_active=closure['cleanup_owner']is not None,
                cleanup_retry='drain_closed_spot_publication(handoff)')
        return result


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _digest(value):
    return type(value) is str and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _bounded_mark(mapping, key, maximum):
    mapping[key] = None
    mapping.move_to_end(key)
    while len(mapping) > maximum:
        mapping.popitem(last=False)


def _bind_origins(state):
    from trading.native_training_qualification import _origin, _resolve
    compiled = {}
    sources = {}
    specifications=_SPOT_ORIGIN_ROLES if state.get('spot')else _ORIGIN_ROLES
    for module_name, qualname in specifications:
        module, _function = _resolve(module_name, qualname)
        path = Path(module.__file__).resolve(strict=True)
        if path not in sources:
            with path.open('rb')as stream:
                raw=stream.read(2*1024**2+1)
            if not raw or len(raw) > 2 * 1024**2:
                raise ReceiptHandoffError('original writer source exceeds bounded read')
            sources[path] = _sha(raw)
    roles = {role: _origin(*role, compiled=compiled) for role in specifications}
    for path,fingerprint in sources.items():
        with path.open('rb')as stream:
            raw=stream.read(2*1024**2+1)
        if not raw or len(raw)>2*1024**2 or _sha(raw)!=fingerprint:
            raise ReceiptHandoffError('original writer source changed while binding')
    state['origin_roles'], state['origin_sources'] = roles, sources


def _check_origins(state):
    from trading.native_training_qualification import _resolve
    for path, fingerprint in state['origin_sources'].items():
        with path.open('rb')as stream:
            raw=stream.read(2*1024**2+1)
        if not raw or len(raw) > 2 * 1024**2 or _sha(raw) != fingerprint:
            raise ReceiptHandoffError('original writer source changed')
    for role, (original, binding) in state['origin_roles'].items():
        module, current = _resolve(*role)
        if (current is not original or current.__globals__ is not vars(module)
                or not binding.matches(current)):
            raise ReceiptHandoffError('original writer loaded target changed')
        backend = state['backend']
        if state.get('spot')and role[0]=='trading.native_finance_receipt_producer'and role[1].startswith('NativeFinanceReceiptBackend.'):
            bound=getattr(backend,role[1].split('.')[-1])
            if getattr(bound,'__func__',None)is not original or getattr(bound,'__self__',None)is not backend:
                raise ReceiptHandoffError('original native spot backend receiver changed')
        if backend is not None and role[0] == 'core.original_receipt_segments':
            bound = getattr(backend.original, role[1].split('.')[-1])
            if (type(backend.original) is not _BACKEND_CLASS
                    or getattr(bound, '__func__', None) is not original
                    or getattr(bound, '__self__', None) is not backend.original):
                raise ReceiptHandoffError('original segmented backend receiver changed')


class _HandoffBackend:
    """One original backend, owned exclusively by its original writer thread."""
    def __init__(self, state, original):
        self.state, self.original = state, original

    @property
    def directory(self):
        return self.original.directory

    def health(self):
        # Preserve existing service status exactly; no SQL/ACK grant.
        return self.original.health()

    def _writer_caller(self, operation):
        frame = sys._getframe(2)
        name = 'ReceiptWriter._close_backend_resources' if operation == 'close' else 'ReceiptWriter._run'
        target = self.state['origin_roles'][('core.original_receipt_store', name)][0]
        writer = frame.f_locals.get('self')
        if (frame.f_code is not target.__code__ or frame.f_globals is not target.__globals__
                or type(writer) is not ReceiptWriter or writer.backend is not self
                or operation != 'close' and writer._thread is not threading.current_thread()):
            raise ReceiptHandoffError('actual original receipt writer caller required')
        return writer

    def _worker(self, *, allow_unstarted=False):
        state = self.state
        if state['pid'] != os.getpid() or (
                state['worker'] != threading.get_ident()
                and not (allow_unstarted and (state['worker'] is None or self.original._closed)
                         and state['actor'] == threading.get_ident())):
            raise ReceiptHandoffError('receipt SQL belongs to original writer thread')

    def initialize(self):
        self._writer_caller('initialize')
        _check_origins(self.state)
        state = self.state
        with state['condition']:
            if state['worker'] is not None or state['closing']:
                raise ReceiptHandoffError('receipt backend initialization already attempted')
            state['worker'] = threading.get_ident()
            state['initializing'] = True
        try:
            original_initialize = state['origin_roles'][
                ('core.original_receipt_segments', 'SegmentedReceiptBackend.initialize')][0]
            result = original_initialize(self.original)
            _check_origins(state)
        except BaseException:
            with state['condition']:
                state['closing'] = True
                state['condition'].notify_all()
            raise
        finally:
            with state['condition']:
                state['initializing'] = False
        with state['condition']:
            state['initialized'] = result is True
            state['condition'].notify_all()
        return result

    def append(self, raw):
        self._writer_caller('append')
        self._worker()
        state = self.state
        _check_origins(state)
        with state['condition']:
            while state['lease'] is not None:
                remaining = state['lease'][1] - time.monotonic()
                if remaining <= 0 or state['closing']:
                    state['lease'] = None
                    break
                state['condition'].wait(min(remaining, .05))
            if state['closing'] or not state['initialized']:
                raise ReceiptHandoffError('receipt backend is not available')
            if state['cursors'] or state['observer_unavailable']:
                # A later original append may release/rotate an OLD segment.
                # Keep pending observer owners for the writer's close retry.
                raise ReceiptHandoffError('retained observer cleanup requires writer close retry')
            state['busy'] = True
        try:
            # Original control/error and original return value are preserved.
            original_append = state['origin_roles'][
                ('core.original_receipt_segments', 'SegmentedReceiptBackend.append')][0]
            result = original_append(self.original, raw)
            try:
                _check_origins(state)
                entry = self._readback(raw)
                _check_origins(state)
                with state['condition']:
                    self._remember(entry)
            except BaseException:
                # Optional observation cannot replace an already successful append.
                with state['condition']:
                    try:
                        record_id = json.loads(raw)['record_id']
                        _bounded_mark(state['failed'], record_id, state['maximum_records'])
                    except BaseException:
                        state['observer_unavailable'] = True
            return result
        except BaseException:
            with state['condition']:
                state['closing'] = True
                state['lease'] = None
            raise
        finally:
            with state['condition']:
                state['busy'] = False
                state['condition'].notify_all()

    def _sql(self, connection, statement, parameters=()):
        cursor = connection.cursor()
        self.state['cursors'].append(cursor)  # own before native execute
        cursor.execute(statement, parameters)
        return cursor

    def _drain_cursors(self):
        for cursor in tuple(self.state['cursors']):
            try:
                cursor.close()
            except BaseException:
                self.state['observer_unavailable'] = True
            else:
                self.state['cursors'].remove(cursor)

    def _readback(self, raw):
        from trading.expectancy_artifact_store import _plain_path
        state = self.state
        if state['cursors'] or state['observer_unavailable']:
            raise ReceiptHandoffError('observer cleanup remains unconfirmed')
        record = _validate_record(raw)
        if canonical(record['scope']) != state['scope']:
            raise ReceiptHandoffError('receipt observer scope differs')
        fingerprint = _sha(raw)
        original = self.original
        # The original append already rejects duplicate IDs across segments.
        # New facts normally reside in active; dedup/recovery can reside in OLD.
        metas = list(original._segments.values())
        if len(metas) > original.max_segments:
            raise ReceiptHandoffError('receipt segment inventory exceeds original bound')
        metas.sort(key=lambda meta: meta is not original._active)
        for meta in metas:
            connection = None
            opened = False
            transaction_owned = False
            try:
                if meta.get('connection') is None:
                    opened = True
                    original._open(meta)
                connection = meta['connection']
                if not isinstance(connection, sqlite3.Connection) or connection.in_transaction:
                    raise ReceiptHandoffError('observer cannot borrow a foreign transaction')
                transaction_owned = True
                self._sql(connection, 'BEGIN')
                databases = self._sql(connection, 'PRAGMA database_list').fetchall()
                path, identity = _plain_path(meta['path'], directory=False)
                if (len(databases) != 1 or databases[0][1] != 'main'
                        or _plain_path(databases[0][2], directory=False) != (path, identity)
                        or identity != meta['identity'] or not path.is_relative_to(state['fixture'])):
                    raise ReceiptHandoffError('receipt physical segment identity changed')
                header = self._sql(connection, 'SELECT segment_id,scope_json,file_dev,file_ino '
                    'FROM main.original_receipt_segment_v1 LIMIT 2').fetchall()
                if (len(header) != 1 or tuple(header[0]) != (meta['id'], state['scope'].decode(),
                        str(identity[0]), str(identity[1]))
                        or self._sql(connection, 'PRAGMA journal_mode').fetchone()[0] != 'delete'
                        or self._sql(connection, 'PRAGMA read_uncommitted').fetchone()[0] != 0):
                    raise ReceiptHandoffError('receipt segment header differs')
                rows = self._sql(connection, f'SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,'
                    'f.payload_sha256,f.payload_bytes,length(f.payload),'
                    'CASE WHEN length(w.payload)<=? THEN w.payload END,w.payload_sha256 '
                    f'FROM main.{_FACTS} f LEFT JOIN main.{_WITNESSES} w USING(record_id) '
                    'WHERE f.record_id=? LIMIT 2', (MAX_FACT_BYTES, MAX_FACT_BYTES, record['record_id'])).fetchall()
                if not rows:
                    continue
                if len(rows) != 1:
                    raise ReceiptHandoffError('ambiguous receipt identity')
                payload, stored_sha, size, actual_size, witness_raw, witness_sha = rows[0]
                if (payload != raw or stored_sha != fingerprint or size != len(raw)
                        or actual_size != len(raw) or type(witness_raw) is not bytes):
                    raise ReceiptHandoffError('receipt fact/witness readback differs')
                witness = _validate_witness(witness_raw, witness_sha, record['record_id'], fingerprint)
                if witness['journal_mode'] != 'delete':
                    raise ReceiptHandoffError('receipt witness needs original DELETE mode')
                sample = original.clock()
                upper = (sample.upper_ms if type(sample) is ClockSample
                         and type(sample.upper_ms) is int and 0 < sample.upper_ms < 2**63 else None)
                proof = CommittedReceipt(record['record_id'], fingerprint, witness_sha,
                    witness['witness_kind'], witness['writer_id'], witness['available_by_ms'], upper,
                    path, meta['id'], identity)
                return _Entry(proof, raw, witness_raw)
            finally:
                self._drain_cursors()
                cleanup_error = None
                if transaction_owned and connection is not None:
                    try:
                        connection.rollback()
                    except BaseException as error:
                        state['observer_unavailable'] = True
                        cleanup_error = error
                if (opened and meta.get('connection') is not None
                        and not state['cursors'] and cleanup_error is None):
                    try:
                        original._release_connection(meta)
                    except BaseException as error:
                        state['observer_unavailable'] = True
                        if cleanup_error is None:
                            cleanup_error = error
                if cleanup_error is not None:
                    raise ReceiptHandoffError('observer transaction/connection cleanup unconfirmed') from cleanup_error
                if state['cursors'] or state['observer_unavailable']:
                    raise ReceiptHandoffError('observer cleanup remains unconfirmed')
        raise ReceiptHandoffError('successful append has no matching native receipt')

    def _remember(self, entry):
        state = self.state
        identity = entry.proof.record_id
        previous = state['ledger'].get(identity)
        if previous is not None:
            if (previous.raw != entry.raw or previous.witness != entry.witness
                    or previous.proof.segment_path != entry.proof.segment_path
                    or previous.proof.segment_id != entry.proof.segment_id
                    or previous.proof.file_identity != entry.proof.file_identity):
                _bounded_mark(state['failed'], identity, state['maximum_records'])
            elif previous.proof.readback_upper_ms is None and entry.proof.readback_upper_ms is not None:
                # Only a later ACTUAL read may repair its own unknown read bound.
                # Original fact/witness/first-commit times remain byte-identical.
                state['ledger'][identity] = entry
                state['failed'].pop(identity, None)
            elif previous.raw == entry.raw and previous.witness == entry.witness:
                state['failed'].pop(identity, None)
            return
        size = len(entry.raw) + len(entry.witness) + 512
        if size > state['maximum_bytes']:
            _bounded_mark(state['evicted'], identity, state['maximum_records'])
            return
        while state['ledger'] and (len(state['ledger']) >= state['maximum_records']
                or state['ledger_bytes'] + size > state['maximum_bytes']):
            old_id, old = state['ledger'].popitem(last=False)
            state['ledger_bytes'] -= len(old.raw) + len(old.witness) + 512
            _bounded_mark(state['evicted'], old_id, state['maximum_records'])
        state['ledger'][identity] = entry
        state['ledger_bytes'] += size
        state['failed'].pop(identity, None)
        state['evicted'].pop(identity, None)

    def close(self):
        writer = self._writer_caller('close')
        if self.state['worker'] is not None or writer._thread is not threading.current_thread():
            self._worker(allow_unstarted=True)
        state = self.state
        with state['condition']:
            # Invalidate before the actual original close can have effects.
            state['closing'] = True
            state['lease'] = None
            state['condition'].notify_all()
        self._drain_cursors()
        if state['cursors']:
            # CPython cursor.close checks its connection even after its own
            # native close effect. Closing that connection now prevents ACK
            # retry forever. Original backend retains it until the next request.
            return False
        # Even source-check failure must not skip the preowned native cleanup.
        try:
            _check_origins(state)
        except BaseException:
            state['observer_unavailable'] = True
        original_close = state['origin_roles'][
            ('core.original_receipt_segments', 'SegmentedReceiptBackend.close')][0]
        result = original_close(self.original)
        try:
            _check_origins(state)
        except BaseException:
            state['observer_unavailable'] = True
        return result if result is not True or not state['cursors'] else False


def _route(state, entry_id):
    from core.original_capture_service import OriginalCaptureService
    from trading.original_runtime_capture import _Invocation
    from trading.native_entry_feature_source import _LOCK, _ROUTES
    invocation = _RUNTIME.get()
    service = getattr(state['owner'], '_original_capture_service', None)
    if (type(invocation) is not _Invocation or not invocation.current()
            or invocation.recorder.owner is not state['owner']
            or type(service) is not OriginalCaptureService or service.owner is not state['owner']
            or service.capture is not invocation.recorder or service.backend is not state['backend']
            or service.writer.backend is not state['backend']
            or service.queue is not invocation.recorder.queue or service.writer.queue is not service.queue
            or getattr(state['owner'], '_original_runtime_capture', None) is not invocation.recorder
            or invocation.thread_id != state['actor']
            or canonical(dict(invocation.recorder.scope)) != state['scope']):
        raise ReceiptHandoffError('current original capture invocation required')
    with _LOCK:
        route = _ROUTES.get(invocation.recorder, {}).get(entry_id)
        if (route is None or route['ambiguous'] or route['thread_id'] != state['actor']
                or route['invocation_id'] != invocation.identity
                or route['invocation_sha256'] != invocation.fingerprint
                or route['completion_event_id'] is None):
            raise ReceiptHandoffError('unique completed original feature route required')
        return invocation, dict(route)


def _closure(state, route, entry_id):
    ledger = state['ledger']
    direct = (route['raw_record_id'], route['request_event_id'], route['completion_event_id'])
    needed = {identity: None for identity in direct}
    raw_entry = ledger.get(direct[0])
    if raw_entry is not None:
        raw = json.loads(raw_entry.raw)
        if (raw.get('kind') != 'original_feature_observation_record_v1'
                or raw['invocation_id'] != route['invocation_id']
                or raw['invocation_sha256'] != route['invocation_sha256']
                or raw['observation']['entry_id'] != entry_id
                or canonical(raw['scope']) != state['scope']
                or raw['schema7_link']['request_event_id'] != route['request_event_id']
                or raw['schema7_link']['request_sha256'] != route['request_sha256']
                or raw['schema7_link']['record_sha256'] != route['request_record_sha256']):
            raise ReceiptHandoffError('native raw record differs from current route')
        for producer in raw['producer_evidence']:
            for reference in producer['source_refs']:
                identity, fingerprint = reference['record_id'], reference['record_sha256']
                if not _digest(fingerprint) or identity in needed and needed[identity] not in (None, fingerprint):
                    raise ReceiptHandoffError('conflicting native raw source reference')
                needed[identity] = fingerprint
                if len(needed) > state['maximum_records']:
                    raise ReceiptHandoffError('native raw source closure exceeds ledger bound')
    needed[route['request_event_id']] = route['request_record_sha256']
    for identity, fingerprint in needed.items():
        if identity in state['failed']:
            return None, 'record_readback_unavailable'
        entry = ledger.get(identity)
        if entry is None:
            return None, 'ledger_reference_evicted' if identity in state['evicted'] else 'pending_commit'
        record = json.loads(entry.raw)
        if (fingerprint is not None and entry.proof.record_sha256 != fingerprint
                or canonical(record['scope']) != state['scope']):
            raise ReceiptHandoffError('committed native source reference differs')
        if raw_entry is not None and record.get('process_id') != raw.get('process_id'):
            raise ReceiptHandoffError('native source closure leaves original process')
        if entry.proof.available_by_ms is None or entry.proof.readback_upper_ms is None:
            return None, 'receipt_clock_unavailable'
    request = json.loads(ledger[direct[1]].raw)
    completion = json.loads(ledger[direct[2]].raw)
    if (request.get('schema_version') != 7 or request.get('phase') != 'request'
            or request['request']['state_generation'] != entry_id
            or request['request']['sha256'] != route['request_sha256']
            or completion.get('schema_version') != 7 or completion.get('phase') != 'completion'
            or completion['request_event_id'] != request['record_id']
            or canonical(completion['request']) != canonical(request['request'])
            or completion['invocation_id'] != route['invocation_id']
            or completion['invocation_sha256'] != route['invocation_sha256']):
        raise ReceiptHandoffError('original schema7 completion differs from route')
    return tuple(ledger[key].proof for key in sorted(needed)), ''


def _unready(state, entry_id, deadline, reason):
    return EntryReceiptHandoff('unready', reason, entry_id, None, None, state['scope'], (), (), deadline)


@contextmanager
def open_dev_entry_receipt_handoff(handle, *, entry_id, deadline):
    """Phase A only: actual current Raw5/schema7/source closure, never Admission.

    Consume the descriptor under this lease to open all fresh RO BEGIN snapshots.
    Expiration invalidates it and unblocks the writer even if its actor stalls.
    The ordinary original readers still decide raw/clock/model qualification.
    """
    state = _actor(handle)
    if (type(deadline) not in (int, float) or not math.isfinite(deadline)
            or not 0 < deadline - time.monotonic() <= _MAX_SECONDS
            or type(entry_id) is not str or not 1 <= len(entry_id) <= 256):
        raise ReceiptHandoffError('bounded current-entry handoff deadline required')
    if state.get('spot'):
        from contextlib import contextmanager as original_contextmanager
        _check_origins(state)
        generator=state['origin_roles'][('core.original_receipt_handoff','_open_spot_entry_receipt_handoff')][0]
        # The source-bound closed generator is consumed by the genuine stdlib
        # constructor here; no unchecked decorated top wrapper is executed.
        with original_contextmanager(generator)(state,entry_id=entry_id,deadline=deadline)as descriptor:
            yield descriptor
        return
    descriptor, token, invocation, route_bytes = None, None, None, None
    try:
        try:
            _check_origins(state)
            invocation, route = _route(state, entry_id)
            route_bytes = canonical(route)
            with state['condition']:
                if state['lease'] is not None and state['lease'][1] <= time.monotonic():
                    state['lease'] = None
                if state['lease'] is not None:
                    raise ReceiptHandoffError('nested receipt handoff is unsupported')
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        descriptor = _unready(state, entry_id, deadline, 'commit_handoff_timeout')
                        break
                    if state['closing'] or state['observer_unavailable']:
                        descriptor = _unready(state, entry_id, deadline, 'writer_unavailable')
                        break
                    current, current_route = _route(state, entry_id)
                    if current is not invocation or canonical(current_route) != route_bytes:
                        raise ReceiptHandoffError('original route changed while waiting')
                    if not state['busy'] and state['initialized']:
                        proofs, reason = _closure(state, route, entry_id)
                        if proofs is not None:
                            locations = {}
                            for proof in proofs:
                                prior = locations.setdefault(proof.segment_path, proof.file_identity)
                                if prior != proof.file_identity:
                                    raise ReceiptHandoffError('receipt path names different native files')
                            if len(locations) > 128 or len(set(locations.values())) != len(locations):
                                raise ReceiptHandoffError('aliased or oversized receipt namespace')
                            token = object()
                            descriptor = EntryReceiptHandoff('ready', '', entry_id, invocation.identity,
                                route['raw_record_id'], state['scope'], tuple(sorted(locations.items())),
                                proofs, float(deadline))
                            state['lease'] = (token, float(deadline), descriptor, invocation, route_bytes)
                            break
                        if reason != 'pending_commit':
                            descriptor = _unready(state, entry_id, deadline, reason)
                            break
                    state['condition'].wait(min(remaining, .05))
        except (ValueError, OSError, KeyError, TypeError):
            descriptor = _unready(state, entry_id, deadline, 'native_receipt_handoff_unavailable')
        if descriptor.state == 'ready' and inspect_dev_entry_receipt_handoff(handle, descriptor) is None:
            descriptor = _unready(state, entry_id, deadline, 'native_receipt_identity_unavailable')
        yield descriptor
    finally:
        if token is not None:
            with state['condition']:
                if state['lease'] is not None and state['lease'][0] is token:
                    state['lease'] = None
                state['condition'].notify_all()


def inspect_dev_entry_receipt_handoff(handle, descriptor):
    """Check a still-live original lease; DTO copies cannot reconstruct it."""
    from trading.expectancy_artifact_store import _plain_path
    from trading.file_paths import io_path
    try:
        state = _actor(handle)
        _check_origins(state)
        if state.get('spot'):
            inspector=state['origin_roles'][('core.original_receipt_handoff','_inspect_spot_entry_handoff')][0]
            return inspector(state,descriptor)
        with state['condition']:
            lease = state['lease']
            if (lease is None or lease[2] is not descriptor or state['closing']
                    or descriptor.state != 'ready' or time.monotonic() >= lease[1]):
                return None
            invocation, route = _route(state, descriptor.entry_id)
            if invocation is not lease[3] or canonical(route) != lease[4]:
                return None
        for path, identity in descriptor.databases:
            if _plain_path(path, directory=False) != (path, identity):
                return None
            with open(io_path(path), 'rb') as stream:
                header = stream.read(100)
            if (len(header) != 100 or header[:16] != b'SQLite format 3\x00'
                    or header[18:20] != b'\x01\x01'
                    or any(os.path.exists(io_path(str(path) + suffix)) for suffix in ('-wal', '-shm'))):
                return None
        with state['condition']:
            if state['closing'] or state['lease'] is not lease or time.monotonic() >= lease[1]:
                return None
        return descriptor
    except (ValueError, OSError, KeyError, TypeError):
        return None



_SPOT_ORIGIN_ROLES=(
    *tuple(('core.original_receipt_handoff',name)for name in
        ('_spot_request','_spot_proofs','_open_spot_entry_receipt_handoff','_inspect_spot_entry_handoff','retire_dev_spot_receipt_handoff')),
    *tuple(('core.original_receipt_store','ReceiptWriter.'+n)for n in('_run','health','_close_backend_resources')),
    *tuple(('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.'+n)for n in
        ('append','close','delivery_for','_begin_read_mutation','_end_read_mutation',
         'acquire_committed_read_lease','committed_read_lease_current','release_committed_read_lease')),
    ('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),
    *tuple(('core.original_spot_capture_service','OriginalSpotCaptureService.'+n)for n in
        ('_host','health','receipt_references','public_producer_references')),
    ('trading.native_entry_feature_source','_current_spot_entry_request'),
    ('core.original_feature_observation_reader','read_original_spot_preentry_features'),
    ('core.original_spot_preentry_reader','read_original_spot_preentry_features'),
    ('trading.expectancy_contract_codec','normalize_original_spot_feature_observation'),
    ('trading.native_entry_feature_source','_read_spot_feature_source'),
    ('trading.native_entry_feature_source','_inspect_spot_feature_source'),
    ('trading.spot_upstream_capture','_current_service'),
    ('trading.original_spot_runtime_capture','inspect_original_spot_observation'),
)


def _spot_request(state,entry_id):
    request_fn=state['origin_roles'][('trading.native_entry_feature_source','_current_spot_entry_request')][0]
    request=request_fn(state['owner'],entry_id)
    if(request is None or request['service']is not state['spot_service']
            or request['service'].backend is not state['backend']
            or canonical(request['service'].scope)!=state['scope']):
        raise ReceiptHandoffError('current original spot operation/health unavailable')
    return request


def _spot_proofs(state,request):
    inspect_delivery=state['origin_roles'][('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery')][0]
    from core.native_finance_receipt_reader import _persistence,_span_upper
    from core.original_spot_receipt_reader import _source_upper
    from trading.expectancy_artifact_store import _plain_path
    refs=(request['feature_reference'],request['upstream_reference'],*request['producer_references'])
    path,identity=_plain_path(state['backend']._path,directory=False)
    if not path.is_relative_to(state['fixture']):raise ReceiptHandoffError('spot receipt file leaves fixture')
    proofs=[]
    for reference in refs:
        if reference.delivery is None:return None
        facts=inspect_delivery(reference.delivery).to_native()
        record=facts['source_record'];persistence=_persistence(facts)
        if(record['record_id']!=reference.record_id or record['scope']!=json.loads(state['scope'])
                or facts['record_sha256']!=hashlib.sha256(canonical(record)).hexdigest()
                or not persistence['first_fact_commit_verified']or not persistence['first_witness_commit_verified']
                or facts['witness']['witness_kind']!='fact_commit_ack'):
            raise ReceiptHandoffError('selected spot receipt lacks original first COMMIT witness')
        from trading.native_finance_journal import _identity
        if _identity(path,directory=False)!=facts['receipt_file_identity']:
            raise ReceiptHandoffError('selected original spot delivery file differs')
        bounds=[_source_upper(record['observation'])]
        bounds.extend(_span_upper(persistence[name])for name in
            ('fact_commit_observation','witness_commit_observation','readback_observation'))
        available=None if any(bound is None for bound in bounds)else max(bounds)
        proofs.append(CommittedReceipt(reference.record_id,facts['record_sha256'],facts['witness_sha256'],
            facts['witness']['witness_kind'],facts['witness']['writer_id'],available,
            _span_upper(persistence['readback_observation']),path,state['backend']._id,identity))
    return tuple(proofs)


def _open_spot_entry_receipt_handoff(state,*,entry_id,deadline):
    token=None;primary=None
    _check_origins(state)
    roles=state['origin_roles']
    request_fn=roles[('core.original_receipt_handoff','_spot_request')][0]
    proofs_fn=roles[('core.original_receipt_handoff','_spot_proofs')][0]
    inspect_fn=roles[('core.original_receipt_handoff','_inspect_spot_entry_handoff')][0]
    acquire=roles[('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.acquire_committed_read_lease')][0]
    release=roles[('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.release_committed_read_lease')][0]
    try:
        request=request_fn(state,entry_id);route=canonical(request['route'])
        references=(request['feature_reference'],request['upstream_reference'],*request['producer_references'])
        token=acquire(state['backend'],tuple(r.record_id for r in references),deadline=deadline)
        if token is None:
            yield _unready(state,entry_id,deadline,'selected_spot_commit_handoff_timeout')
            return
        _check_origins(state);current=request_fn(state,entry_id)
        if current['invocation']is not request['invocation']or canonical(current['route'])!=route:
            raise ReceiptHandoffError('selected original spot route changed while awaiting COMMIT')
        proofs=proofs_fn(state,current)
        if proofs is None:raise ReceiptHandoffError('selected original spot delivery disappeared')
        locations={proof.segment_path:proof.file_identity for proof in proofs}
        descriptor=EntryReceiptHandoff('ready','',entry_id,current['route']['invocation_id'],
            current['route']['feature_record_id'],state['scope'],tuple(sorted(locations.items())),proofs,float(deadline))
        with state['condition']:
            if state['lease']is not None:raise ReceiptHandoffError('nested original spot handoff')
            state['lease']=(token,float(deadline),descriptor,current['invocation'],route)
        if inspect_fn(state,descriptor)is None:
            raise ReceiptHandoffError('current original spot receipt lease unavailable')
        yield descriptor
        _check_origins(state)
    except BaseException as error:
        primary=error
        raise
    finally:
        if token is not None:
            try:
                with state['condition']:
                    if state['lease']is not None and state['lease'][0]is token:state['lease']=None
                release(state['backend'],token)
                _check_origins(state)
            except BaseException as cleanup:
                if primary is None:raise
                BaseException.add_note(primary,'Original spot selected read lease cleanup: '+type(cleanup).__name__)


def _inspect_spot_entry_handoff(state,descriptor):
    from trading.expectancy_artifact_store import _plain_path
    from trading.file_paths import io_path
    _check_origins(state)
    request_fn=state['origin_roles'][('core.original_receipt_handoff','_spot_request')][0]
    current_fn=state['origin_roles'][('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.committed_read_lease_current')][0]
    with state['condition']:
        lease=state['lease']
        if(lease is None or lease[2]is not descriptor or descriptor.state!='ready'
                or time.monotonic()>=lease[1]or not current_fn(state['backend'],lease[0])):return None
    request=request_fn(state,descriptor.entry_id)
    if request['invocation']is not lease[3]or canonical(request['route'])!=lease[4]:return None
    for path,identity in descriptor.databases:
        if _plain_path(path,directory=False)!=(path,identity):return None
        with open(io_path(path),'rb')as stream:header=stream.read(100)
        if(len(header)!=100 or header[:16]!=b'SQLite format 3\x00'or header[18:20]!=b'\x01\x01'
                or any(os.path.exists(io_path(str(path)+suffix))for suffix in('-wal','-shm'))):return None
    with state['condition']:
        if state['lease']is not lease or time.monotonic()>=lease[1]:return None
    _check_origins(state)
    return descriptor


def retire_dev_spot_receipt_handoff(handle):
    """Retire this actor's idle SPOT/TREND handoff; never close its writer."""
    state=_actor(handle)
    if not state.get('spot'):raise ReceiptHandoffError('closed SPOT/TREND retire scope required')
    _check_origins(state)
    with state['condition']:
        if state['lease']is not None or state['cursors']:return False
        # An interrupted earlier release can still belong to the backend.
        # Original writer close/append clears its expired lease; do not invent
        # an ACK or seize a different context's token during retirement.
        with state['backend']._read_condition:
            if state['backend']._read_lease is not None:return False
            closure=state.get('closed_spot')
            if closure is not None:
                child=closure['namespace']
                if closure['finance_cleanup']or child is not None and child._retained:return False
                from trading import expectancy_artifact_store as owners
                connection=closure.get('registry_connection')
                current=None if connection is None else owners._OWNERS.get(id(connection))
                if closure.get('registry_owner') is not None or current is not None:return False
            # Refusal must preserve the actor/status/explicit cleanup path.
            state['closing']=True
        with _REGISTRY_LOCK:
            if _REGISTRY.get(handle)is not state:raise ReceiptHandoffError('original handoff retire identity changed')
            if closure is not None:
                if closure['token']is not None:_CLOSED_SPOT_NAMESPACES.pop(closure['token'],None)
                closure.update(token=None,phase='retired')
            _REGISTRY.pop(handle)
    return True



_CLOSED_SPOT_SEAL=object()
_CLOSED_SPOT_NAMESPACES=WeakKeyDictionary()


class ClosedSpotReceiptNamespace:
    """Only the original in-process producer can register this opaque identity."""
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _CLOSED_SPOT_SEAL:raise TypeError('original closed SPOT token required')
        return object.__new__(cls)
    def __copy__(self):raise TypeError('original closed SPOT identity cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('original closed SPOT identity cannot be copied')
    def __reduce__(self):raise TypeError('original closed SPOT identity cannot be serialized')


_CLOSED_SPOT_CLASS=ClosedSpotReceiptNamespace


def _closed_check(state):
    from trading.native_training_qualification import _origin
    from trading import native_entry_namespace as ns
    if _actor(state['closed_spot']['handoff']())is not state:raise ReceiptHandoffError('closed handoff identity changed')
    closure=state['closed_spot']
    gate,current=_origin('trading.native_entry_namespace','_closed_spot_class_gate')
    expected,binding=closure['roles'][('trading.native_entry_namespace','_closed_spot_class_gate')]
    if gate is not expected or not binding.matches(gate)or current.sha256!=binding.sha256:
        raise ReceiptHandoffError('closed SPOT class gate source changed')
    gate(closure['classes'])  # Before origins can consume captured class methods.
    _check_origins(state)
    compiled={}
    for role,(function,binding)in closure['roles'].items():
        actual,current=_origin(*role,compiled=compiled)
        if actual is not function or not binding.matches(actual)or current.sha256!=binding.sha256:
            raise ReceiptHandoffError('original closed SPOT source changed')
    from trading import expectancy_artifact_store as owners
    for name in('execute_sqlite_before_deadline','rollback_sqlite_without_wait'):
        if getattr(owners,name)is not closure['roles'][('sqlite_safety',name)][0]:
            raise ReceiptHandoffError('closed SPOT owner SQLite helper alias changed')
    for name in('harden_sqlite_connection','remaining_sqlite_timeout'):
        if getattr(ns,name)is not closure['roles'][('sqlite_safety',name)][0]:
            raise ReceiptHandoffError('closed SPOT RO SQLite helper alias changed')
    if closure.get('durable_data'):
        from trading import native_finance_journal as journal
        if journal._owners is not owners:raise ReceiptHandoffError('SPOT DATA finance owner alias changed')
        for name in ('harden_sqlite_connection','remaining_sqlite_timeout','commit_sqlite_before_deadline',
                     'require_sqlite_rw_policy','verify_sqlite_rw_policy'):
            if getattr(journal,name) is not closure['roles'][('sqlite_safety',name)][0]:
                raise ReceiptHandoffError('SPOT DATA finance SQLite helper alias changed')
    if(ClosedSpotReceiptNamespace is not _CLOSED_SPOT_CLASS
            or _CLOSED_SPOT_CLASS.__bases__!=(object,)
            or _CLOSED_SPOT_CLASS.__getattribute__ is not object.__getattribute__
            or _CLOSED_SPOT_CLASS.__setattr__ is not object.__setattr__):
        raise ReceiptHandoffError('closed SPOT token class alias changed')
    service=state['spot_service']
    if(service.host is not state['owner']or service.backend is not state['backend']
            or service.writer.backend is not state['backend']or service.writer.queue is not service.queue
            or service.scope!=json.loads(state['scope'])or service.scope['bot']!='SPOT'or service.scope['mode']!='SIM'):
        raise ReceiptHandoffError('original closed SPOT receivers/scope changed')
    for module_name,prefix,receiver in(
            ('core.original_spot_capture_service','OriginalSpotCaptureService.',service),
            ('core.original_receipt_store','ReceiptWriter.',service.writer)):
        for role,(function,binding)in closure['roles'].items():
            if role[0]!=module_name or not role[1].startswith(prefix)or role[1].endswith('.__wrapped__'):continue
            method=getattr(receiver,role[1][len(prefix):])
            if getattr(method,'__self__',None)is not receiver or getattr(method,'__func__',None)is not function:
                raise ReceiptHandoffError('original closed SPOT method alias changed')


def _closed_caller(state,role):
    import inspect
    function=state['closed_spot']['roles'][role][0]
    frame=inspect.currentframe().f_back.f_back
    try:
        if(frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or frame.f_locals.get('self')is not state['spot_service']):
            raise ReceiptHandoffError('actual original SPOT producer frame required')
        return {key:frame.f_locals.get(key)for key in('observation','operation','operation_completed','primary','interruption','closed')}
    finally:del frame


def enable_dev_closed_spot_namespace(handoff,*,deadline,durable_data=False):
    """Opt in before ONE original SPOT/SIM operation; no persistent issuer."""
    from trading.native_training_qualification import _origin
    from trading import native_entry_namespace as ns
    from weakref import ref
    state=_actor(handoff);service=state.get('spot_service')
    if(type(durable_data)is not bool or type(deadline)not in(int,float)or not 0<deadline-time.monotonic()<=180
            or not state.get('spot')or service.scope['bot']!='SPOT'or service.scope['mode']!='SIM'
            or service._operation is not None or service.last_operation is not None or service._stopping
            or 'closed_spot'in state or hasattr(service,'_closed_publication_handoff')):
        raise ReceiptHandoffError('fresh one-operation SPOT SIM closed publication required')
    closure=dict(handoff=ref(handoff),cleanup_owner=None,deadline=float(deadline),phase='armed',operation=None,request=None,
        references=(),sealed_bindings=(),token=None,namespace=None,finance_cleanup=[],
        durable_data=durable_data,persistent_data=None,registry_connection=None,registry_owner=None)
    factory,_factory_binding=_origin('trading.native_entry_namespace','_closed_spot_class_bindings')
    gate,_gate_binding=_origin('trading.native_entry_namespace','_closed_spot_class_gate')
    if ns._closed_spot_class_gate is not gate:raise ReceiptHandoffError('closed SPOT class gate alias changed')
    closure['classes']=factory()  # Allocator gate precedes method-source consumption.
    roles=tuple(dict.fromkeys((*_SPOT_ORIGIN_ROLES,*_CLOSED_SPOT_ROLES,*ns._CLOSED_SPOT_ROLES,
        *(_DURABLE_SPOT_ROLES if durable_data else ()))))
    compiled={};closure['roles']={role:_origin(*role,compiled=compiled)for role in roles}
    if durable_data:
        ctx=closure['roles'][('trading.native_finance_journal','_cap')][0](service.journal_capability,service.connection)
        closure['registry_connection']=ctx['registry_connection']
    if 'closed_spot'in state or hasattr(service,'_closed_publication_handoff'):
        raise ReceiptHandoffError('closed SPOT setup state changed')
    state['closed_spot']=closure
    try:closure['roles'][(__name__,'_closed_check')][0](state)
    except BaseException:
        if state.get('closed_spot')is closure:state.pop('closed_spot')
        raise
    service._closed_publication_handoff=closure['handoff']


def _freeze_closed_spot_route(handoff,service,observation):
    state=_actor(handoff);closure=state['closed_spot'];closure['roles'][(__name__,'_closed_check')][0](state)
    caller=_closed_caller(state,('core.original_spot_capture_service','OriginalSpotCaptureService._on_observation'))
    if caller.get('observation')is not observation or state['spot_service']is not service:
        raise ReceiptHandoffError('actual original SPOT upstream callback required')
    inspect=closure['roles'][('trading.original_spot_runtime_capture','inspect_original_spot_observation')][0]
    facts=inspect(observation).to_native()
    if facts['kind']!='original_spot_upstream_observation_v1':return
    if time.monotonic()>=closure['deadline']:raise ReceiptHandoffError('original closure deadline elapsed')
    request=closure['roles'][(__name__,'_spot_request')][0](state,facts['entry_id'])
    if request['upstream_reference'].observation is not observation:
        raise ReceiptHandoffError('original upstream route identity differs')
    route=canonical(request['route'])
    if closure['phase']!='armed':
        if(closure['phase']=='frozen'and closure['operation']is request['operation']
                and canonical(closure['request']['route'])==route):return
        closure['phase']='unknown';raise ReceiptHandoffError('ambiguous or repeated original SPOT operation')
    ctx=closure['roles'][('trading.native_finance_journal','_cap')][0](service.journal_capability,service.connection)
    closure.update(phase='frozen',operation=request['operation'],request=request,
        references=(request['feature_reference'],request['upstream_reference'],*request['producer_references']),
        generation=dict(ctx['generation']),finance_identity=dict(ctx['main_identity']),registry_identity=dict(ctx['registry_identity']))
    closure['roles'][(__name__,'_closed_check')][0](state)


def _complete_closed_spot_operation(handoff,service,operation):
    state=_actor(handoff);closure=state['closed_spot'];closure['roles'][(__name__,'_closed_check')][0](state)
    caller=_closed_caller(state,('core.original_spot_capture_service','OriginalSpotCaptureService.observe_operation.__wrapped__'))
    if(closure['phase']!='frozen'or closure['operation']is not operation or caller.get('operation')is not operation
            or caller.get('operation_completed')is not True or caller.get('primary')is not None
            or caller.get('interruption')is not None or service._operation is not None):
        closure['phase']='unknown';raise ReceiptHandoffError('original operation did not complete normally')
    audit=service.completed_operation_audit()
    if(len(audit)!=1 or audit[0][0]is not operation or audit[0][1]is not True
            or audit[0][3]is not closure['request']['capture']):
        closure['phase']='unknown';raise ReceiptHandoffError('original completed operation audit differs')
    capture=closure['request']['capture']
    if(capture.counts.get('failures',0)!=0 or capture.counts.get('upstream_failures',0)!=0
            or capture.counts.get('started')!=1 or capture.counts.get('finished')!=1):
        closure['phase']='unknown';raise ReceiptHandoffError('original SPOT invocation did not finish lossfree')
    sealed=[]
    for binding in operation.bindings:
        result=service.backend.binding_status(binding).to_native()
        if result['sealed']is not True:raise ReceiptHandoffError('original producer binding is not sealed')
        sealed.append(binding)
    if not 1<=len(sealed)<=128:raise ReceiptHandoffError('original producer binding count unavailable')
    groups=service.receipt_references(operation);selected={r.record_id:r for r in closure['references']}
    for group in groups.values():
        for reference in group:
            previous=selected.setdefault(reference.record_id,reference)
            if(previous.observation is not reference.observation or previous.context is not reference.context):
                raise ReceiptHandoffError('ambiguous original record reference')
    if not 2<=len(selected)<=min(130,state['maximum_records']):raise ReceiptHandoffError('closed SPOT record inventory exceeds scope')
    closure.update(references=tuple(selected.values()),sealed_bindings=tuple(sealed),phase='completed')
    closure['roles'][(__name__,'_closed_check')][0](state)


def _publish_closed_spot_namespace(handoff,service):
    state=_actor(handoff);closure=state['closed_spot'];closure['roles'][(__name__,'_closed_check')][0](state)
    caller=_closed_caller(state,('core.original_spot_capture_service','OriginalSpotCaptureService.shutdown_resources'))
    if closure['phase']=='published':return
    health=service.health();writer=health['writer'];backend=state['backend']
    if(closure['phase']!='completed'or caller.get('closed')is not True or not service._stopping
            or service._operation is not None or health['capture_failures']!=0
            or writer['resources_closed']is not True or writer['worker_alive']is not False
            or any(writer[key]!=0 for key in('failures','dropped','queued','queued_bytes'))
            or writer['accepted']!=writer['stored']or backend._closed is not True
            or backend._connection is not None or backend._owner is not None):
        closure['phase']='unknown';raise ReceiptHandoffError('lossfree original writer end is unconfirmed')
    if time.monotonic()>=closure['deadline']:raise ReceiptHandoffError('closed SPOT publication deadline elapsed')
    if closure['finance_cleanup']or closure['namespace']is not None and closure['namespace']._retained:
        raise ReceiptHandoffError('closed SPOT read resources remain retained')
    inspect=closure['roles'][('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery')][0]
    proofs=[];total=0
    for reference in closure['references']:
        delivery=backend.delivery_for(reference.record_id)
        if delivery is None:raise ReceiptHandoffError('selected original delivery missing after writer end')
        fact=inspect(delivery).to_native();record=fact['source_record'];context=reference.context
        persistence=closure['roles'][('core.native_finance_receipt_reader','_persistence')][0](fact)
        if(persistence['first_fact_commit_verified']is not True or persistence['first_witness_commit_verified']is not True
                or fact['witness']['witness_kind']!='fact_commit_ack'):
            raise ReceiptHandoffError('closed SPOT original fact/witness COMMIT evidence unavailable')
        expected={key:getattr(context,key)for key in('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id','generation')}
        expected['scope']=dict(context.scope)
        if(record['record_id']!=reference.record_id or any(canonical(record[key])!=canonical(value)for key,value in expected.items())):
            raise ReceiptHandoffError('original delivery context differs from frozen reference')
        total+=len(canonical(record))+len(canonical(fact['witness']))
        if total>state['maximum_bytes']:raise ReceiptHandoffError('closed SPOT evidence byte budget exceeded')
        proofs.append((reference,delivery,fact))
    closure['proofs']=tuple(proofs)
    read=closure['roles'][('trading.native_entry_namespace','_read_closed_spot_current_data')][0]
    read(state,deadline=closure['deadline'])
    closure['roles'][(__name__,'_closed_check')][0](state)
    ctx=closure['roles'][('trading.native_finance_journal','_cap')][0](service.journal_capability,service.connection)
    if(ctx['generation']!=closure['generation']or ctx['main_identity']!=closure['finance_identity']
            or ctx['registry_identity']!=closure['registry_identity']):raise ReceiptHandoffError('closed SPOT physical Finance registration changed')
    for reference,delivery,fact in closure['proofs']:inspect(delivery)
    closure['roles'][(__name__,'_closed_check')][0](state)
    if closure['durable_data']:
        publish=closure['roles'][('trading.native_spot_data_publication','publish_original_spot_data')][0]
        closure['persistent_data']=publish(state,service,deadline=closure['deadline'])
        closure['roles'][(__name__,'_closed_check')][0](state)
    token=_CLOSED_SPOT_CLASS(_CLOSED_SPOT_SEAL)
    _CLOSED_SPOT_NAMESPACES[token]=closure['handoff']
    closure.update(token=token,phase='published')
    try:closure['roles'][(__name__,'_closed_check')][0](state)
    except BaseException:
        _CLOSED_SPOT_NAMESPACES.pop(token,None);closure.update(token=None,phase='unknown')
        raise


def get_closed_spot_namespace(handoff):
    from trading.native_training_qualification import _origin
    state=_actor(handoff)
    if 'closed_spot'not in state:raise ReceiptHandoffError('original closed SPOT publication was not enabled')
    check,_=_origin(__name__,'_closed_check');check(state)
    closure=state['closed_spot']
    if(closure['phase']!='published'or closure['token']not in _CLOSED_SPOT_NAMESPACES):
        raise ReceiptHandoffError('original closed SPOT namespace is unavailable')
    return closure['token']


def get_closed_spot_data_publication(handoff):
    """Only current actor-local publication DATA; never an issuer capability."""
    state=_actor(handoff)
    closure=state.get('closed_spot')
    if closure is None:raise ReceiptHandoffError('closed SPOT publication unavailable')
    closure['roles'][(__name__,'_closed_check')][0](state)
    value=closure.get('persistent_data')
    if closure['phase']!='published' or value is None:
        raise ReceiptHandoffError('persistent SPOT data publication unavailable')
    return json.loads(canonical(value))

def _closed_spot_state(token,*,deadline):
    import inspect
    reference=_CLOSED_SPOT_NAMESPACES.get(token)if type(token)is _CLOSED_SPOT_CLASS else None
    handoff=None if reference is None else reference()
    if handoff is None:raise ReceiptHandoffError('live original handoff for closed SPOT token required')
    state=_actor(handoff)
    closure=state['closed_spot'];closure['roles'][(__name__,'_closed_check')][0](state)
    reader=closure['roles'][('trading.native_entry_namespace','read_closed_spot_namespace')][0]
    frame=inspect.currentframe().f_back
    try:
        if(frame.f_code is not reader.__code__ or frame.f_globals is not reader.__globals__
                or frame.f_locals.get('token')is not token or closure['phase']!='published'
                or type(deadline)not in(int,float)or not 0<deadline-time.monotonic()<=_MAX_SECONDS):
            raise ReceiptHandoffError('source-bound closed SPOT namespace reader required')
    finally:del frame
    return state,handoff  # Local read borrow keeps ownership through all finally blocks.


def drain_closed_spot_publication(handoff):
    """Only retained private resources; never retry an original operation/write."""
    from trading.native_training_qualification import _origin
    state=_actor(handoff);check,_=_origin(__name__,'_closed_check');check(state)
    closure=state['closed_spot'];roles=closure['roles']
    for handle in tuple(closure['finance_cleanup']):
        roles[('trading.native_finance_account_read','retry_private_finance_read_cleanup')][0](handle)
        closure['finance_cleanup'].remove(handle)
    child=closure['namespace']
    if child is not None:
        for connection in tuple(child._retained):
            if roles[('trading.expectancy_artifact_store','drain_dev_artifact_store')][0](connection,close=True):child._retained.remove(connection)
    from trading import expectancy_artifact_store as owners
    connection=closure.get('registry_connection');owned=closure.get('registry_owner')
    current=None if connection is None else owners._OWNERS.get(id(connection))
    if owned is not None:
        if (current is not owned or owned.get('connection')is not connection
                or owned.get('thread')!=threading.get_ident() or owned.get('finance_backend_owner')is not True
                or owned.get('retained')is not True):
            return False  # Never adopt or drain a foreign/ambiguous owner.
        drain=roles[('trading.native_finance_journal','drain_native_finance_journal')][0]
        if drain(connection,close=False):
            closure['registry_owner']=None
        current=owners._OWNERS.get(id(connection))
    empty=(not closure['finance_cleanup']and(child is None or not child._retained)
           and closure.get('registry_owner')is None and current is None)
    if empty:closure['cleanup_owner']=None
    check(state)
    return empty


_CLOSED_SPOT_ROLES=(
    *tuple((__name__,name)for name in('_closed_check','_closed_caller','enable_dev_closed_spot_namespace',
        '_freeze_closed_spot_route','_complete_closed_spot_operation','_publish_closed_spot_namespace',
        'get_closed_spot_namespace','get_closed_spot_data_publication','_closed_spot_state','drain_closed_spot_publication','ClosedSpotReceiptNamespace.__new__')),
    ('core.original_spot_capture_service','OriginalSpotCaptureService.observe_operation.__wrapped__'),
    *tuple(('core.original_spot_capture_service','OriginalSpotCaptureService.'+name)for name in
        ('_on_observation','_emit_observation','_close_stack','completed_operation_audit','shutdown_resources')),
    *tuple(('core.original_receipt_store','ReceiptWriter.'+name)for name in
        ('shutdown_resources','_resources_closed','_worker_alive')),
    ('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.binding_status'),
    ('trading.native_finance_journal','_cap'),
)

_DURABLE_SPOT_ROLES=(
    *tuple(('trading.original_persistence_receipts',name)for name in ('canonical','digest')),
    *tuple(('trading.native_finance_journal',name)for name in
        ('_cap','_check_context','_identity','_operation','_sql','inspect_native_finance_journal','drain_native_finance_journal')),
    *tuple(('trading.native_spot_data_publication',name)for name in
        ('_flags','_schema','_quota','_projection','publish_original_spot_data',
         '_verify_finance_fact','_read_heads','_check_read_heads','read_current_spot_data')),
    *tuple(('sqlite_safety',name)for name in
        ('commit_sqlite_before_deadline','require_sqlite_rw_policy','verify_sqlite_rw_policy')),
)
