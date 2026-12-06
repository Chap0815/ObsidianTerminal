"""Explicit isolated DEV receipt readers with fresh, owned native snapshots."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from weakref import WeakKeyDictionary

from core.original_receipt_segments import _segment_uri
from sqlite_safety import harden_sqlite_connection, remaining_sqlite_timeout
from trading import expectancy_artifact_store as store
from trading.file_paths import io_path
from trading.original_persistence_receipts import canonical

_SEAL = object()
_CAPTURE_NAMESPACES = WeakKeyDictionary()


class NativeEntryNamespaceError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class DevNativeEntryNamespace:
    _seal: object
    workspace: Path
    workspace_identity: tuple
    fixture_root: Path
    fixture_identity: tuple
    databases: tuple
    scope_bytes: bytes
    authorization_reference: str
    process_id: int
    thread_id: int
    _retained: list = field(default_factory=list, compare=False, repr=False)

    @property
    def receipt_scope(self):
        return json.loads(self.scope_bytes)


@dataclass(frozen=True, slots=True, weakref_slot=True, eq=False)
class DevNativeCaptureNamespace:
    """A current actor's explicit handoff, never a mutable shared file list."""
    _seal: object
    workspace: Path
    workspace_identity: tuple
    fixture_root: Path
    fixture_identity: tuple
    handoff: object
    authorization_reference: str
    process_id: int
    thread_id: int
    _retained: list = field(default_factory=list, compare=False, repr=False)


def authorize_dev_native_capture_namespace(handoff, *, workspace, fixture_root,
        authorization_reference):
    """Opt in with the genuine same-actor backend capability, not a directory."""
    from core.original_receipt_handoff import inspect_dev_receipt_handoff
    evidence = inspect_dev_receipt_handoff(handoff)
    workspace, workspace_id = store._plain_path(workspace, directory=True)
    fixture, fixture_id = store._plain_path(fixture_root, directory=True)
    if (workspace != Path(__file__).resolve().parents[1] or fixture.is_relative_to(workspace)
            or workspace.is_relative_to(fixture)
            or Path(evidence['workspace']) != workspace
            or Path(evidence['fixture_root']) != fixture):
        raise NativeEntryNamespaceError('explicit isolated capture namespace required')
    result = DevNativeCaptureNamespace(_SEAL, workspace, workspace_id, fixture, fixture_id,
        handoff, store._text(authorization_reference), os.getpid(), threading.get_ident())
    _CAPTURE_NAMESPACES[result] = (os.getpid(), threading.get_ident())
    return result


def _authorize_capture(handle, *, live=True):
    if (type(handle) is not DevNativeCaptureNamespace or handle._seal is not _SEAL
            or _CAPTURE_NAMESPACES.get(handle) != (os.getpid(), threading.get_ident())
            or handle.process_id != os.getpid() or handle.thread_id != threading.get_ident()):
        raise NativeEntryNamespaceError('registered same-actor capture namespace required')
    if (store._plain_path(handle.workspace, directory=True)[1] != handle.workspace_identity
            or store._plain_path(handle.fixture_root, directory=True)[1] != handle.fixture_identity):
        raise NativeEntryNamespaceError('capture namespace root identity changed')
    if live:
        from core.original_receipt_handoff import inspect_dev_receipt_handoff
        evidence = inspect_dev_receipt_handoff(handle.handoff)
        if (Path(evidence['workspace']) != handle.workspace
                or Path(evidence['fixture_root']) != handle.fixture_root):
            raise NativeEntryNamespaceError('capture handoff roots differ from namespace')


def is_dev_native_capture_namespace(handle):
    # This is dispatch only. Every use still validates the live registry/roots.
    return type(handle) is DevNativeCaptureNamespace


@contextmanager
def open_dev_native_capture_snapshots(handle, *, entry_id, deadline):
    """Hold the writer lease through fresh BEGIN/read/close, then release it."""
    _authorize_capture(handle)
    remaining_sqlite_timeout(deadline)
    if handle._retained:
        raise NativeEntryNamespaceError('previous capture snapshot owner still retained')
    from core.original_receipt_handoff import (
        open_dev_entry_receipt_handoff, inspect_dev_entry_receipt_handoff,
    )
    with open_dev_entry_receipt_handoff(handle.handoff, entry_id=entry_id, deadline=deadline) as receipt:
        if receipt.state != 'ready':
            raise NativeEntryNamespaceError('native receipt handoff is unready')
        if inspect_dev_entry_receipt_handoff(handle.handoff, receipt) is not receipt:
            raise NativeEntryNamespaceError('receipt handoff lease is unavailable')
        _authorize_capture(handle)
        if receipt.deadline > deadline:
            raise NativeEntryNamespaceError('handoff extended the caller deadline')
        child = authorize_dev_native_entry_namespace(
            tuple(path for path, _ in receipt.databases), workspace=handle.workspace,
            fixture_root=handle.fixture_root, receipt_scope=receipt.receipt_scope,
            authorization_reference=handle.authorization_reference)
        if child.databases != receipt.databases:
            raise NativeEntryNamespaceError('committed receipt file identity changed')
        try:
            with open_dev_native_entry_snapshots(child, deadline=receipt.deadline) as result:
                yield result
                if inspect_dev_entry_receipt_handoff(handle.handoff, receipt) is not receipt:
                    raise NativeEntryNamespaceError('receipt handoff expired during native reads')
            if inspect_dev_entry_receipt_handoff(handle.handoff, receipt) is not receipt:
                raise NativeEntryNamespaceError('receipt handoff expired during native cleanup')
        finally:
            if child._retained:
                handle._retained.append(child)


def _checkpointed_header(path):
    # A mode=ro WAL open can create sidecars. This leaf accepts DELETE receipt
    # fixtures only; it never migrates, copies or treats mutable WAL as immutable.
    with io_path(path, keep_short=True).open('rb') as stream:
        header = stream.read(100)
    if len(header) != 100 or header[:16] != b'SQLite format 3\x00' or header[18:20] != b'\x01\x01':
        raise NativeEntryNamespaceError('ordinary DELETE receipt fixture required')
    for suffix in ('-wal','-shm'):
        if io_path(path.with_name(path.name+suffix), keep_short=True).exists():
            raise NativeEntryNamespaceError('WAL receipt fixture needs a separate read policy')


def authorize_dev_native_entry_namespace(database_paths, *, workspace, fixture_root,
        receipt_scope, authorization_reference):
    """Explicit trusted DEV factory; JSON references cannot construct a handle."""
    workspace, workspace_id = store._plain_path(workspace, directory=True)
    fixture, fixture_id = store._plain_path(fixture_root, directory=True)
    if (workspace != Path(__file__).resolve().parents[1] or fixture.is_relative_to(workspace)
            or workspace.is_relative_to(fixture)):
        raise NativeEntryNamespaceError('explicit isolated DEV workspace required')
    if type(database_paths) not in (tuple,list) or not 1 <= len(database_paths) <= 128:
        raise NativeEntryNamespaceError('bounded receipt namespace required')
    if type(receipt_scope) is not dict:
        raise NativeEntryNamespaceError('closed native receipt scope required')
    from trading.original_persistence_receipts import OperationContext, ReceiptQueue
    validated = OperationContext(operation_id='validation',invocation_id='validation',
        request_sha256='0'*64,source_policy_sha256='0'*64,scope=receipt_scope,
        generation=None,sink=ReceiptQueue(max_items=1))
    scope_bytes = canonical(dict(validated.scope))
    databases=[]
    for raw in database_paths:
        path, identity=store._plain_path(raw,directory=False)
        if not path.is_relative_to(fixture):
            raise NativeEntryNamespaceError('receipt database outside isolated fixture root')
        _checkpointed_header(path)
        if any(identity==other[1] or path==other[0] for other in databases):
            raise NativeEntryNamespaceError('aliased receipt database')
        databases.append((path,identity))
    return DevNativeEntryNamespace(_SEAL,workspace,workspace_id,fixture,fixture_id,
        tuple(databases),scope_bytes,store._text(authorization_reference),os.getpid(),threading.get_ident())


def _authorize(handle):
    if (type(handle) is not DevNativeEntryNamespace or handle._seal is not _SEAL
            or handle.process_id != os.getpid() or handle.thread_id != threading.get_ident()):
        raise NativeEntryNamespaceError('sealed current-thread DEV namespace required')
    if (store._plain_path(handle.workspace,directory=True)[1] != handle.workspace_identity
            or store._plain_path(handle.fixture_root,directory=True)[1] != handle.fixture_identity
            or any(store._plain_path(path,directory=False)!=(path,identity) for path,identity in handle.databases)):
        raise NativeEntryNamespaceError('DEV receipt namespace identity changed')


class _DeadlineConnection(store._TrackedConnection):
    def __init__(self, connection, owner, deadline):
        store._TrackedConnection.__init__(self,connection,owner)
        self.deadline=deadline

    def execute(self, statement, parameters=()):
        return store._sql(self.connection,self.deadline,statement,parameters)


def drain_dev_native_entry_namespace(handle):
    """Retry only our retained owners; no adoption of caller transactions."""
    if type(handle) is DevNativeCaptureNamespace:
        # Cleanup remains possible after writer shutdown or file retention.
        # Only already owned connections are drained; no new files are opened.
        _authorize_capture(handle, live=False)
        for child in tuple(handle._retained):
            for connection in tuple(child._retained):
                if store.drain_dev_artifact_store(connection, close=True):
                    child._retained.remove(connection)
            if not child._retained:
                handle._retained.remove(child)
        return not handle._retained
    _authorize(handle)
    for connection in tuple(handle._retained):
        if store.drain_dev_artifact_store(connection,close=True):
            handle._retained.remove(connection)
    return not handle._retained


@contextmanager
def open_dev_native_entry_snapshots(handle, *, deadline):
    yield from _open_dev_native_entry_snapshot_body(handle,deadline=deadline)


def _open_dev_native_entry_snapshot_body(handle, *, deadline):
    """Each use opens new read-only handles and pins each BEGIN independently."""
    _authorize(handle)
    remaining_sqlite_timeout(deadline)
    if handle._retained:
        raise NativeEntryNamespaceError('previous native receipt owner still retained')
    opened=[];primary=None
    try:
        for path,identity in handle.databases:
            _authorize(handle);remaining_sqlite_timeout(deadline);_checkpointed_header(path)
            connection=sqlite3.connect(_segment_uri(path, mode='ro')+'&cache=private',uri=True,
                timeout=remaining_sqlite_timeout(deadline),isolation_level=None)
            # Own BEFORE hardening, PRAGMAs, schema reads or any cursor factory.
            owner=store._new_owner(connection);opened.append((connection,owner))
            tracked=_DeadlineConnection(connection,owner,deadline)
            harden_sqlite_connection(tracked,close_on_failure=False)
            connection.set_progress_handler(lambda: int(time.monotonic()>=deadline),1000)
            store._sql(connection,deadline,'PRAGMA query_only=ON')
            if store._sql(connection,deadline,'PRAGMA query_only').fetchone()!=(1,):
                raise NativeEntryNamespaceError('native receipt query-only policy unavailable')
            owner['transaction_owned']=True
            store._sql(connection,deadline,'BEGIN')
            store._sql(connection,deadline,'SELECT count(*) FROM main.sqlite_schema').fetchone()
            rows=store._sql(connection,deadline,'PRAGMA database_list').fetchall()
            if len(rows)!=1 or rows[0][1]!='main' or store._plain_path(rows[0][2],directory=False)!=(path,identity):
                raise NativeEntryNamespaceError('native receipt database identity differs')
        _authorize(handle);remaining_sqlite_timeout(deadline)
        yield tuple(_DeadlineConnection(c,o,deadline) for c,o in opened),handle.receipt_scope
        remaining_sqlite_timeout(deadline)
    except BaseException as error:
        primary=error
        raise
    finally:
        errors=[]
        for connection,owner in reversed(opened):
            try:
                store._cleanup_owned(connection,owner)
                # Preserve the original close control/error; the retry helper
                # intentionally returns a boolean and would mask that control.
                if connection.close() is not None:
                    raise NativeEntryNamespaceError('native receipt close unconfirmed')
                store._OWNERS.pop(id(connection),None)
            except BaseException as error:
                owner['retained']=True
                if connection not in handle._retained:handle._retained.append(connection)
                errors.append(error)
        if errors:
            if primary is not None:
                for error in errors:primary.add_note('Native receipt owner retained: '+type(error).__name__)
            else:
                for error in errors[1:]:errors[0].add_note('Additional native receipt cleanup: '+type(error).__name__)
                raise errors[0]


def retire_dev_native_capture_namespace(handle):
    """Invalidate only this actor's already-drained capture handle."""
    from trading.native_training_qualification import _origin
    roles=('_authorize_capture','retire_dev_native_capture_namespace');compiled={}
    heads={name:_origin(__name__,name,compiled=compiled)for name in roles}
    if any(globals().get(name)is not heads[name][0]for name in roles):
        raise NativeEntryNamespaceError('original namespace retire group alias changed')
    heads['_authorize_capture'][0](handle,live=False)
    if handle._retained:return False
    post={}
    for name,(function,binding)in heads.items():
        current,current_binding=_origin(__name__,name,compiled=post)
        if current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256:
            raise NativeEntryNamespaceError('original namespace retire group source changed')
    _CAPTURE_NAMESPACES.pop(handle)
    return True



_CLOSED_ENTRY_CLASS=DevNativeEntryNamespace
_CLOSED_ENTRY_INIT=DevNativeEntryNamespace.__init__
_CLOSED_ENTRY_INIT_CODE=DevNativeEntryNamespace.__init__.__code__
_CLOSED_ENTRY_SETATTR=DevNativeEntryNamespace.__setattr__
_CLOSED_ENTRY_INIT_DEFAULTS=DevNativeEntryNamespace.__init__.__defaults__
_CLOSED_ENTRY_SCOPE=DevNativeEntryNamespace.receipt_scope
_CLOSED_ENTRY_SCOPE_CODE=DevNativeEntryNamespace.receipt_scope.fget.__code__
_CLOSED_CONNECT=sqlite3.connect


def _closed_spot_class_bindings():
    import contextlib
    from core.original_receipt_store import ReceiptWriter
    from trading.native_finance_receipt_producer import NativeFinanceReceiptBackend
    from core.native_finance_receipt_reader import _SnapshotCursor
    from core.original_receipt_handoff import _CLOSED_SPOT_CLASS
    result=dict(tracked=store._TrackedConnection,cursor=store._OwnedCursor,deadline=_DeadlineConnection,
        entry=DevNativeEntryNamespace,writer=ReceiptWriter,backend=NativeFinanceReceiptBackend,snapshot_cursor=_SnapshotCursor,token=_CLOSED_SPOT_CLASS,
        manager=contextlib._GeneratorContextManager,manager_base=contextlib._GeneratorContextManagerBase,
        abstract=contextlib.AbstractContextManager,decorator=contextlib.ContextDecorator)
    _closed_spot_class_gate(result)
    return result


def _closed_spot_class_gate(expected):
    import contextlib
    from core.original_receipt_store import ReceiptWriter
    from trading.native_finance_receipt_producer import NativeFinanceReceiptBackend
    from core.native_finance_receipt_reader import _SnapshotCursor
    from core.original_receipt_handoff import _CLOSED_SPOT_CLASS
    actual=dict(tracked=store._TrackedConnection,cursor=store._OwnedCursor,deadline=_DeadlineConnection,
        entry=DevNativeEntryNamespace,writer=ReceiptWriter,backend=NativeFinanceReceiptBackend,snapshot_cursor=_SnapshotCursor,token=_CLOSED_SPOT_CLASS,
        manager=contextlib._GeneratorContextManager,manager_base=contextlib._GeneratorContextManagerBase,
        abstract=contextlib.AbstractContextManager,decorator=contextlib.ContextDecorator)
    # Check the allocator before any captured class attribute/source lookup.
    # ABCMeta itself inherits these known type slots; a custom __call__ does not.
    for name in('tracked','cursor','deadline','entry','writer','backend','snapshot_cursor','manager','token'):
        meta=type(actual[name])
        if(meta.__call__ is not type.__call__ or meta.__getattribute__ is not type.__getattribute__
                or meta.__setattr__ is not type.__setattr__):
            raise NativeEntryNamespaceError('closed SPOT consumed metaclass allocator/access changed')
    if sqlite3.connect is not _CLOSED_CONNECT:raise NativeEntryNamespaceError('closed SPOT SQLite open alias changed')
    if any(actual[key]is not value for key,value in expected.items()):raise NativeEntryNamespaceError('closed SPOT consumed class alias changed')
    for name in('tracked','cursor','writer','backend','snapshot_cursor'):
        cls=actual[name]
        if(type(cls)is not type or cls.__bases__!=(object,)or cls.__new__ is not object.__new__
                or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):
            raise NativeEntryNamespaceError('closed SPOT wrapper allocation/attribute alias changed')
    for name,bases in(('deadline',(actual['tracked'],)),('manager',(actual['manager_base'],actual['abstract'],actual['decorator']))):
        cls=actual[name]
        if(cls.__bases__!=bases or cls.__new__ is not object.__new__ or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):
            raise NativeEntryNamespaceError('closed SPOT context/RO class shape changed')
    if(DevNativeEntryNamespace is not _CLOSED_ENTRY_CLASS or DevNativeEntryNamespace.__init__ is not _CLOSED_ENTRY_INIT
            or _CLOSED_ENTRY_INIT.__code__ is not _CLOSED_ENTRY_INIT_CODE
            or _CLOSED_ENTRY_INIT.__defaults__ is not _CLOSED_ENTRY_INIT_DEFAULTS or _CLOSED_ENTRY_INIT.__kwdefaults__ is not None
            or DevNativeEntryNamespace.receipt_scope is not _CLOSED_ENTRY_SCOPE
            or _CLOSED_ENTRY_SCOPE.fget.__code__ is not _CLOSED_ENTRY_SCOPE_CODE
            or DevNativeEntryNamespace.__bases__!=(object,)or DevNativeEntryNamespace.__new__ is not object.__new__
            or DevNativeEntryNamespace.__getattribute__ is not object.__getattribute__
            or DevNativeEntryNamespace.__setattr__ is not _CLOSED_ENTRY_SETATTR):
        raise NativeEntryNamespaceError('closed SPOT generated namespace constructor changed')
    if(_DeadlineConnection.__getattr__ is not store._TrackedConnection.__getattr__
            or contextlib._GeneratorContextManager.__init__ is not contextlib._GeneratorContextManagerBase.__init__):
        raise NativeEntryNamespaceError('closed SPOT consumed inherited method alias changed')


def _read_closed_spot_current_data(state,*,deadline):
    """Internal bounded DATA read only. It cannot construct an original token."""
    from trading.original_persistence_receipts import MAX_FACT_BYTES
    closure=state['closed_spot'];roles=closure['roles'];roles[('core.original_receipt_handoff','_closed_check')][0](state)
    if closure['finance_cleanup']or closure['namespace']is not None and closure['namespace']._retained:
        raise NativeEntryNamespaceError('closed SPOT private read cleanup pending')
    deadline=float(deadline)if closure['phase']=='published'else min(float(deadline),closure['deadline'])
    remaining_sqlite_timeout(deadline)
    backend=state['backend'];path,identity=store._plain_path(backend._path,directory=False)
    if not path.is_relative_to(state['fixture']):raise NativeEntryNamespaceError('closed SPOT file leaves fixture')
    if any(fact['receipt_file_identity']!=roles[('trading.native_finance_journal','_identity')][0](path,directory=False)
            for reference,delivery,fact in closure['proofs']):raise NativeEntryNamespaceError('closed SPOT original file changed')
    if closure['namespace']is None:
        child=roles[(__name__,'authorize_dev_native_entry_namespace')][0]((path,),workspace=state['workspace'],
            fixture_root=state['fixture'],receipt_scope=json.loads(state['scope']),authorization_reference=state['reference'])
        closure['namespace']=child
    child=closure['namespace']
    if child.databases!=((path,identity),):raise NativeEntryNamespaceError('closed SPOT namespace inventory changed')
    finance=None;primary=None
    try:
        finance=roles[('trading.native_finance_account_read','open_private_finance_read_snapshot')][0](
            state['spot_service'].connection,parent_journal_capability=state['spot_service'].journal_capability,deadline=deadline)
        factory=roles[('contextlib','contextmanager')][0]
        body=roles[(__name__,'_open_dev_native_entry_snapshot_body')][0]
        with factory(body)(child,deadline=deadline)as(connections,scope):
            if len(connections)!=1 or scope!=json.loads(state['scope']):raise NativeEntryNamespaceError('closed SPOT receipt scope differs')
            from core.native_finance_receipt_reader import _SnapshotCursor
            records=[];contexts=[]
            for reference,delivery,fact in closure['proofs']:
                rows=roles[('core.native_finance_receipt_reader','_receipt_rows')][0](
                    lambda sql,params=():_SnapshotCursor(connections[0].execute(sql,params)),reference.record_id)
                if len(rows)!=1:raise NativeEntryNamespaceError('selected closed SPOT fact missing')
                row=rows[0]
                if(row[0]is None or row[4]is None or row[2]!=row[3]or row[2]>MAX_FACT_BYTES
                        or bytes(row[0])!=canonical(fact['source_record'])or row[1]!=fact['record_sha256']
                        or bytes(row[4])!=canonical(fact['witness'])or row[5]!=fact['witness_sha256']or row[6]!=reference.record_id):
                    raise NativeEntryNamespaceError('selected closed SPOT fact/witness differs')
                roles[('core.original_receipt_store','_validate_record')][0](row[0])
                roles[('core.original_receipt_store','_validate_witness')][0](row[4],row[5],reference.record_id,row[1])
                records.append(dict(record_id=reference.record_id,record_sha256=row[1],witness_sha256=row[5]))
                record=fact['source_record']
                if record['kind']=='native_finance_commit_receipt_v1':
                    trade_id=record['observation']['commit_result']['data']['trade_id']
                    current=roles[('core.native_finance_receipt_reader','read_native_finance_request_envelope')][0](finance,trade_id=trade_id,deadline=deadline)
                    if current['state']=='KNOWN':
                        context=current['envelope']['context']
                        if any(context[key]!=getattr(reference.context,key)for key in('operation_id','invocation_id','request_sha256','source_policy_sha256','producer_id')):
                            raise NativeEntryNamespaceError('closed SPOT current finance context differs')
                    contexts.append(current)
            generation=roles[('core.native_finance_receipt_reader','read_native_finance_request_envelope')][0](finance,trade_id=1,deadline=deadline)['generation_id']
            if generation!=closure['generation']['generation_id']:raise NativeEntryNamespaceError('closed SPOT Finance generation differs')
            result=dict(kind='closed_spot_namespace_current_data_v1',route=json.loads(canonical(closure['request']['route'])),
                records=records,finance_contexts=contexts,current_generation_verified=True,current_receipt_inventory_verified=True,
                durable_original_issuer='UNKNOWN',cross_database_atomic=False,original_first_ack_verified=False,
                receipt_delivery_verified=False,available_by_ms=None,continuation_verified=False,training_qualified=False,serving_authorized=False)
        roles[('core.original_receipt_handoff','_closed_check')][0](state)
        return result
    except BaseException as error:
        primary=error
        ticket=getattr(error,'private_read_cleanup_handle',None)
        if ticket is not None and ticket not in closure['finance_cleanup']:closure['finance_cleanup'].append(ticket)
        if closure['finance_cleanup']:closure['cleanup_owner']=closure['handoff']()
        raise
    finally:
        if finance is not None:
            try:roles[('trading.native_finance_account_read','PrivateFinanceReadSnapshot.__exit__')][0](finance,None,None,None)
            except BaseException as cleanup:
                if finance not in closure['finance_cleanup']:closure['finance_cleanup'].append(finance)
                closure['cleanup_owner']=closure['handoff']()
                if primary is None:raise
                primary.add_note('Closed SPOT private Finance cleanup retained: '+type(cleanup).__name__)
        if closure['finance_cleanup']or child._retained:
            # Sole intentional keepalive: confirmed retained owner/ticket only.
            # Reachable via the original service weakref until explicit drain.
            closure['cleanup_owner']=closure['handoff']()


def read_closed_spot_namespace(token,*,deadline):
    """Original token stays in-process; exported results are current DATA only."""
    from trading.native_training_qualification import _origin
    resolve,binding=_origin('core.original_receipt_handoff','_closed_spot_state')
    state,handoff=resolve(token,deadline=deadline);roles=state['closed_spot']['roles']
    result=roles[(__name__,'_read_closed_spot_current_data')][0](state,deadline=deadline)
    actual,current=_origin('core.original_receipt_handoff','_closed_spot_state')
    if actual is not resolve or not binding.matches(actual)or current.sha256!=binding.sha256:
        raise NativeEntryNamespaceError('closed SPOT token resolver changed')
    roles[('core.original_receipt_handoff','_closed_check')][0](state)
    if state['closed_spot']['handoff']()is not handoff:raise NativeEntryNamespaceError('closed SPOT read borrow ended')
    return result


_CLOSED_SPOT_ROLES=(
    *tuple((__name__,name)for name in('_closed_spot_class_bindings','_closed_spot_class_gate','_read_closed_spot_current_data',
        'read_closed_spot_namespace','_open_dev_native_entry_snapshot_body','authorize_dev_native_entry_namespace','_authorize',
        '_checkpointed_header','_DeadlineConnection.__init__','_DeadlineConnection.execute')),
    ('contextlib','contextmanager'),('contextlib','_GeneratorContextManagerBase.__init__'),
    ('contextlib','_GeneratorContextManager.__enter__'),('contextlib','_GeneratorContextManager.__exit__'),
    *tuple(('trading.expectancy_artifact_store',name)for name in('_new_owner','_sql','_cleanup_owned','_close_cursors',
        'drain_dev_artifact_store','_TrackedConnection.__init__','_TrackedConnection.__getattr__','_TrackedConnection.execute',
        '_OwnedCursor.__init__','_OwnedCursor._fetch','_OwnedCursor.close','_OwnedCursor.fetchone','_OwnedCursor.fetchall')),
    *tuple(('core.native_finance_receipt_reader',name)for name in('_receipt_rows','_SnapshotCursor.__init__',
        '_SnapshotCursor.fetchone','_SnapshotCursor.fetchmany','read_native_finance_request_envelope',
        '_persistence','_span_upper','_clock_upper')),
    ('core.original_receipt_store','_validate_record'),('core.original_receipt_store','_validate_witness'),
    ('trading.native_finance_journal','_identity'),
    *tuple(('trading.native_finance_account_read',name)for name in('open_private_finance_read_snapshot',
        'PrivateFinanceReadSnapshot.__exit__','retry_private_finance_read_cleanup')),
    *tuple(('sqlite_safety',name)for name in('harden_sqlite_connection','remaining_sqlite_timeout',
        'execute_sqlite_before_deadline','rollback_sqlite_without_wait')),
)
