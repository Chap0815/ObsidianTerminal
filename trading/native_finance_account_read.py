"""Private mode=ro read resources; no durable/original namespace issuer.

The parent journal capability authorizes paths/physical generation only. Its
raw connections never become the held snapshot. Private main/registry reads
are separate SQLite snapshots, not a cross-database atomic observation.
No public raw/SQL/callback loan; private Python introspection is not sandboxed.
"""
import hashlib
import inspect
import os
from pathlib import Path
import sqlite3
import sys
import threading
import time
from weakref import WeakKeyDictionary

from trading import expectancy_artifact_store as owners

_SEAL=object()
_SNAPSHOTS=WeakKeyDictionary()
_REGISTRATIONS=WeakKeyDictionary()
_CONNECT=sqlite3.connect
_ROLES=(
    ('trading.native_finance_journal','_cap'),
    ('trading.native_finance_journal','_check_context'),
    ('trading.native_finance_journal','_identity'),
    ('trading.native_finance_journal','_namespace_fence'),
    ('trading.native_finance_journal','inspect_native_finance_read_registration'),
    ('trading.native_finance_journal','_main_generation'),
    ('trading.native_finance_journal','_registry_row'),
    ('trading.native_finance_journal','_schema'),
    ('trading.native_finance_journal','_definitions'),
    ('trading.native_finance_journal','_sql'),
    ('trading.native_finance_journal','_highlevel_profile'),
    ('trading.native_finance_journal','_validate_highlevel_envelope'),
    ('trading.native_finance_journal','_raw'),
    ('trading.native_finance_journal','_hash'),
    ('trading.expectancy_artifact_store','_new_owner'),
    ('trading.expectancy_artifact_store','_sql'),
    ('trading.expectancy_artifact_store','_cleanup_owned'),
    ('trading.expectancy_artifact_store','_close_cursors'),
    ('trading.expectancy_artifact_store','_OwnedCursor.__init__'),
    ('trading.expectancy_artifact_store','_OwnedCursor.close'),
    ('trading.expectancy_artifact_store','_OwnedCursor._fetch'),
    ('trading.expectancy_artifact_store','_OwnedCursor.fetchone'),
    ('trading.expectancy_artifact_store','_OwnedCursor.fetchall'),
    ('trading.expectancy_artifact_store','_TrackedConnection.__init__'),
    ('trading.expectancy_artifact_store','_TrackedConnection.__getattr__'),
    ('trading.expectancy_artifact_store','_TrackedConnection.execute'),
    ('core.native_finance_receipt_reader','read_native_finance_request_envelope'),
    ('core.native_finance_receipt_reader','_SnapshotCursor.__init__'),
    ('core.native_finance_receipt_reader','_SnapshotCursor.fetchone'),
    ('core.native_finance_receipt_reader','_SnapshotCursor.fetchmany'),
    ('trading.native_entry_namespace','_checkpointed_header'),
    ('sqlite_safety','harden_sqlite_connection'),
    ('sqlite_safety','require_sqlite_rw_policy'),
    ('sqlite_safety','remaining_sqlite_timeout'),
    ('sqlite_safety','apply_remaining_busy_timeout'),
    ('sqlite_safety','execute_sqlite_before_deadline'),
    ('sqlite_safety','rollback_sqlite_without_wait'),
    ('trading.native_finance_account_read','PrivateFinanceReadSnapshot.__new__'),
    ('trading.native_finance_account_read','PrivateFinanceReadSnapshot.__enter__'),
    ('trading.native_finance_account_read','PrivateFinanceReadSnapshot.__exit__'),
    ('trading.native_finance_account_read','_ReadRegistration.__new__'),
    ('trading.native_finance_account_read','_resolve_read_registration'),
    ('trading.native_finance_account_read','_resolve_for_current_reader'),
    ('trading.native_finance_account_read','_read_current_envelope_body'),
    ('trading.native_finance_account_read','_close'),
    ('trading.native_finance_account_read','_bounded'),
    ('trading.native_finance_account_read','_heads'),
    ('trading.native_finance_account_read','_verify'),
    ('trading.native_finance_account_read','_fn'),
    ('trading.native_finance_account_read','_active'),
    ('trading.native_finance_account_read','_reader_state'),
    ('trading.native_finance_account_read','open_private_finance_read_snapshot'),
    ('trading.native_finance_account_read','inspect_private_finance_read_snapshot'),
    ('trading.native_finance_account_read','retry_private_finance_read_cleanup'),
)
_ANCHOR=('workspace','fixture_root','registry_root','main_path','registry_path','workspace_identity',
    'fixture_identity','registry_root_identity','main_identity','registry_identity','pid','thread','generation')


def _bounded(path,limit=65536):
    with Path(path).open('rb')as stream:data=stream.read(limit+1)
    if len(data)>limit:raise ValueError('private read source budget exceeded')
    return data


def _heads():
    from trading.native_training_qualification import _origin
    compiled={}
    return {role:_origin(*role,compiled=compiled)for role in _ROLES}


def _verify(state):
    from trading.native_training_qualification import _origin
    if(state['pid']!=os.getpid()or state['thread']!=threading.get_ident()
            or hashlib.sha256(_bounded(__file__)).hexdigest()!=state['policy']
            or sqlite3.connect is not _CONNECT or owners._TrackedConnection is not state['tracked_type']
            or owners._OwnedCursor is not state['owned_cursor_type']
            or PrivateFinanceReadSnapshot is not _SNAPSHOT_TYPE or _ReadRegistration is not _REGISTRATION_TYPE):
        raise ValueError('private read actor/source/class alias changed')
    post={}
    for role,(function,binding)in state['heads'].items():
        actual,current=_origin(*role,compiled=post)
        if actual is not function or not binding.matches(actual)or current.sha256!=binding.sha256:
            raise ValueError('private read source role changed')
    reader=sys.modules['core.native_finance_receipt_reader']
    if reader._SnapshotCursor is not state['cursor_type']:
        raise ValueError('private read cursor class alias changed')
    for cls in(state['tracked_type'],state['cursor_type'],state['owned_cursor_type']):
        if(type(cls)is not type or cls.__bases__!=(object,)or cls.__new__ is not object.__new__
                or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):
            raise ValueError('private read helper class allocation/attribute alias changed')
    for name in('execute_sqlite_before_deadline','rollback_sqlite_without_wait'):
        if getattr(owners,name)is not _fn(state,'sqlite_safety',name):
            raise ValueError('private read owner helper alias changed')


def _fn(state,module,name):return state['heads'][(module,name)][0]


class PrivateFinanceReadSnapshot:
    """Opaque read resource only: no connection, SQL view or issuer attributes."""
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('issued private read resource required')
        return object.__new__(cls)
    def __copy__(self):raise TypeError('private read identity cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('private read identity cannot be copied')
    def __reduce__(self):raise TypeError('private read identity cannot be serialized')
    def __enter__(self):
        state=_SNAPSHOTS.get(self)
        if state is None:raise ValueError('registered private read resource required')
        try:state['heads'][(__name__,'_active')][0](state)
        except BaseException as primary:
            if state is not None and(state['pid'],state['thread'])==(os.getpid(),threading.get_ident()):
                try:state['heads'][(__name__,'_close')][0](state)
                except BaseException as cleanup:primary.add_note('Private read enter cleanup retained: '+type(cleanup).__name__)
            raise
        return self
    def __exit__(self,kind,value,traceback):
        state=_SNAPSHOTS.get(self)
        if state is None:raise ValueError('private read resource already ended')
        try:state['heads'][(__name__,'_close')][0](state)
        except BaseException as cleanup:
            if value is None:raise
            BaseException.add_note(value,'Private read cleanup retained: '+type(cleanup).__name__)
        return False


class _ReadRegistration:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('issued private read registration required')
        return object.__new__(cls)


_SNAPSHOT_TYPE=PrivateFinanceReadSnapshot
_REGISTRATION_TYPE=_ReadRegistration


def _active(state,*,verifying=False,deadline=None):
    if state is None:raise ValueError('registered private read resource required')
    state['heads'][(__name__,'_verify')][0](state)
    allowed=('verifying','open')if verifying else('open',)
    if state['phase']not in allowed:raise ValueError('private read resource not active')
    if deadline is not None and(type(deadline)not in(int,float)or not time.monotonic()<deadline<float('inf')):
        raise ValueError('finite private read deadline required')
    effective=state['deadline']if deadline is None else min(float(deadline),state['deadline'])
    if time.monotonic()>=effective:raise TimeoutError('private read deadline elapsed')
    _fn(state,'trading.native_finance_journal','_check_context')(state['ctx'])
    for slot in state['slots']:
        raw,owner=slot['connection'],slot['owner']
        if(slot['closed']or owner is None or owners._OWNERS.get(id(raw))is not owner
                or owner['connection']is not raw or owner['thread']!=threading.get_ident()
                or owner['retained']or owner['unknown_cursor']or owner['foreign_cursors']
                or owner['transaction_owned']is not True or not raw.in_transaction):
            raise ValueError('private snapshot ownership unavailable')
        query=_fn(state,'trading.expectancy_artifact_store','_sql')
        if query(raw,effective,'PRAGMA query_only').fetchone()[0]!=1:
            raise ValueError('private snapshot is not query-only')
    return effective


def open_private_finance_read_snapshot(parent_connection,*,parent_journal_capability,deadline):
    """Parent authorizes scope; create/own NEW private RO connections only."""
    from sqlite_safety import remaining_sqlite_timeout
    remaining_sqlite_timeout(deadline)
    if len(_SNAPSHOTS)>=16:raise ValueError('private read resource limit reached')
    # _TrackedConnection.execute consumes this module class alias even when its
    # inherited methods still have exactly the original source function codes.
    # Reject altered allocation/access BEFORE parent _cap can consume it, and
    # before creating any resource/map entry that would need source-safe cleanup.
    owned_cursor_type=owners._OwnedCursor
    if(type(owned_cursor_type)is not type or owned_cursor_type.__bases__!=(object,)or owned_cursor_type.__new__ is not object.__new__
            or owned_cursor_type.__getattribute__ is not object.__getattribute__
            or owned_cursor_type.__setattr__ is not object.__setattr__):
        raise ValueError('private read owned cursor allocation/attribute alias changed')
    from trading.native_training_qualification import _origin
    make_heads,heads_binding=_origin(__name__,'_heads')
    heads=make_heads()
    if not heads_binding.matches(make_heads):raise ValueError('private source head factory changed')
    parent=heads[('trading.native_finance_journal','_cap')][0](parent_journal_capability,parent_connection)
    anchor={key:parent[key]for key in _ANCHOR}
    # No parent raw handle or original journal capability is retained/transferred.
    handle=_SNAPSHOT_TYPE(_SEAL);registration=_REGISTRATION_TYPE(_SEAL)
    state=dict(handle=handle,registration=registration,ctx=dict(anchor),slots=[],heads=heads,
        pid=os.getpid(),thread=threading.get_ident(),deadline=float(deadline),phase='opening',
        policy=hashlib.sha256(_bounded(__file__)).hexdigest(),tracked_type=owners._TrackedConnection,
        cursor_type=sys.modules['core.native_finance_receipt_reader']._SnapshotCursor,
        owned_cursor_type=owned_cursor_type)
    _SNAPSHOTS[handle]=state;_REGISTRATIONS[registration]=state
    try:
        state['heads'][(__name__,'_verify')][0](state)
        for role in('main','registry'):
            path=Path(anchor[role+'_path'])
            _fn(state,'trading.native_entry_namespace','_checkpointed_header')(path)
            # mode=ro cannot create/repair. cache=private prevents shared-cache dirty reads.
            raw=_CONNECT(path.as_uri()+'?mode=ro&cache=private',uri=True,
                timeout=remaining_sqlite_timeout(deadline),isolation_level=None)
            slot=dict(connection=raw,owner=None,closed=False);state['slots'].append(slot)
            owner=_fn(state,'trading.expectancy_artifact_store','_new_owner')(raw);slot['owner']=owner
            tracked=state['tracked_type'](raw,owner)
            _fn(state,'sqlite_safety','harden_sqlite_connection')(tracked,close_on_failure=False)
            # Existing supported worker policy: set private connection-local EXTRA before BEGIN.
            _fn(state,'sqlite_safety','require_sqlite_rw_policy')(tracked,deadline=deadline,close_on_failure=False)
            query=_fn(state,'trading.expectancy_artifact_store','_sql')
            query(raw,deadline,'PRAGMA query_only=ON')
            if query(raw,deadline,'PRAGMA query_only').fetchone()[0]!=1:
                raise ValueError('private read policy unavailable before BEGIN')
            if query(raw,deadline,'PRAGMA read_uncommitted').fetchone()[0]!=0:
                raise ValueError('private reads cannot use uncommitted data')
            owner['transaction_owned']=True;query(raw,deadline,'BEGIN')
            query(raw,deadline,'SELECT count(*) FROM main.sqlite_schema').fetchone()
            rows=query(raw,deadline,'PRAGMA database_list').fetchall()
            if(len(rows)!=1 or rows[0][1]!='main' or _fn(state,'trading.native_finance_journal','_identity')(
                    rows[0][2],directory=False)!=anchor[role+'_identity']):
                raise ValueError('private opened file differs from parent physical scope')
            state['ctx']['connection'if role=='main'else'registry_connection']=raw
        state['phase']='verifying'
        _fn(state,'trading.native_finance_journal','inspect_native_finance_read_registration')(registration,deadline=deadline)
        state['heads'][(__name__,'_verify')][0](state);state['phase']='open'
        state['heads'][(__name__,'_active')][0](state)
        return handle
    except BaseException as primary:
        try:state['heads'][(__name__,'_close')][0](state)
        except BaseException as cleanup:
            primary.add_note('Private setup cleanup retained: '+type(cleanup).__name__)
            # An opaque cleanup ticket, never a readable or raw connection.
            primary.private_read_cleanup_handle=handle
        raise


def _resolve_read_registration(capability,*,deadline):
    state=_REGISTRATIONS.get(capability)if type(capability)is _REGISTRATION_TYPE else None
    if state is None:raise ValueError('private read registration required')
    frame=inspect.currentframe().f_back
    try:
        allowed=(_fn(state,'trading.native_finance_journal','inspect_native_finance_read_registration'),
            _fn(state,'trading.native_finance_journal','_registry_row'))
        if not any(frame.f_code is function.__code__ and frame.f_globals is function.__globals__ for function in allowed):
            raise ValueError('source-bound journal registration reader required')
        state['heads'][(__name__,'_active')][0](state,verifying=True,deadline=deadline)
        return state['ctx']
    finally:del frame


def _reader_state(handle,deadline):
    state=_SNAPSHOTS.get(handle)if type(handle)is _SNAPSHOT_TYPE else None
    if state is None:raise ValueError('registered private read resource required')
    effective=state['heads'][(__name__,'_active')][0](state,deadline=deadline)
    function=_fn(state,'core.native_finance_receipt_reader','read_native_finance_request_envelope')
    frame=inspect.currentframe().f_back.f_back
    try:
        if(frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or frame.f_locals.get('finance_connection')is not handle):
            raise ValueError('only the source-bound current envelope reader may borrow')
        return state,effective
    finally:del frame


def _resolve_for_current_reader(handle,*,deadline):
    state=_SNAPSHOTS.get(handle)if type(handle)is _SNAPSHOT_TYPE else None
    if state is None:raise ValueError('registered private read resource required')
    state,effective=state['heads'][(__name__,'_reader_state')][0](handle,deadline)
    return state['registration'],effective


def _read_current_envelope_body(handle,deadline,body):
    """Not a public callback loan: requires the actual fixed reader/body frame."""
    state=_SNAPSHOTS.get(handle)if type(handle)is _SNAPSHOT_TYPE else None
    if state is None:raise ValueError('registered private read resource required')
    state,effective=state['heads'][(__name__,'_reader_state')][0](handle,deadline)
    function=_fn(state,'core.native_finance_receipt_reader','read_native_finance_request_envelope')
    frame=inspect.currentframe().f_back
    try:
        bodies=[item for item in function.__code__.co_consts if getattr(item,'co_name',None)=='body']
        if(len(bodies)!=1 or body.__code__ is not bodies[0]or frame.f_locals.get('body')is not body):
            raise ValueError('exact original envelope read body required')
    finally:del frame
    slot=state['slots'][0];raw,owner=slot['connection'],slot['owner'];prior=set(owner['cursors'])
    primary=None
    try:
        result=body(lambda sql,params=():state['cursor_type'](_fn(state,'trading.expectancy_artifact_store','_sql')(
            raw,effective,sql,params)))
        state['heads'][(__name__,'_active')][0](state,deadline=effective)
        return result
    except BaseException as error:primary=error;raise
    finally:
        errors=[]
        for identity,cursor in tuple(owner['cursors'].items()):
            if identity in prior:continue
            try:
                if cursor.close()is not None:raise ValueError('private cursor close unconfirmed')
                owner['cursors'].pop(identity,None)
            except BaseException as error:errors.append(error)
        if errors:
            owner['retained']=True;state['phase']='retained'
            if primary is not None:
                for error in errors:primary.add_note('Private reader cursor retained: '+type(error).__name__)
            else:raise errors[0]


def inspect_private_finance_read_snapshot(handle):
    state=_SNAPSHOTS.get(handle)if type(handle)is _SNAPSHOT_TYPE else None
    if state is None:raise ValueError('registered private read resource required')
    state['heads'][(__name__,'_active')][0](state)
    return dict(kind='private_current_finance_read_scope_v1',private_read_owner_verified=True,
        separate_main_registry_snapshots=True,cross_database_atomic=False,
        namespace_issuer_provenance='UNKNOWN',original_namespace_handle=False,
        original_first_ack_verified=False,receipt_delivery_verified=False,available_by_ms=None,
        continuation_verified=False,training_qualified=False,serving_authorized=False)


def _close(state):
    if state is None or(state['pid'],state['thread'])!=(os.getpid(),threading.get_ident()):
        raise ValueError('same-actor private read cleanup required')
    try:
        state['heads'][(__name__,'_verify')][0](state);errors=[];state['phase']='closing'
        for slot in reversed(state['slots']):
            if slot['closed']:continue
            raw,owner=slot['connection'],slot['owner']
            try:
                if owner is None:
                    if raw.close()is not None:raise ValueError('private connection close unconfirmed')
                else:
                    if owners._OWNERS.get(id(raw))is not owner:raise ValueError('foreign owner cannot be closed')
                    _fn(state,'trading.expectancy_artifact_store','_cleanup_owned')(raw,owner)
                    if raw.close()is not None:raise ValueError('private connection close unconfirmed')
                    owners._OWNERS.pop(id(raw),None)
                slot['closed']=True
            except BaseException as error:
                if owner is not None:owner['retained']=True
                errors.append(error)
        state['heads'][(__name__,'_verify')][0](state)
        if errors:raise errors[0]
        state['phase']='closed';_SNAPSHOTS.pop(state['handle'],None);_REGISTRATIONS.pop(state['registration'],None)
    except BaseException:
        state['phase']='retained';raise


def retry_private_finance_read_cleanup(handle):
    state=_SNAPSHOTS.get(handle)if type(handle)is _SNAPSHOT_TYPE else None
    if state is None or state['phase']!='retained':raise ValueError('our retained private cleanup ticket required')
    state['heads'][(__name__,'_close')][0](state);return True
