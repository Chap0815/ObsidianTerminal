"""Original SPOT/TREND state ACKs and exact partial WAL/SQL/clear links.

Only explicitly scoped DEV calls are observed. Original targets run once with
unchanged operands, returns and exceptions. State/SQL facts do not establish
paid fees, native entry fills, account truth or a quote-cash training label.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import inspect
import json
import math
import os
from pathlib import Path
from queue import Empty
import sys
import threading
import time
from types import MethodType
from uuid import uuid4
from weakref import WeakKeyDictionary
from _thread import LockType

from trading.original_persistence_receipts import OperationContext, ReceiptQueue, canonical, digest, original_operation

_ACTIVE=ContextVar('original_spot_state_capture_session',default=None)
_SEAL=object()
_SESSIONS,_OBSERVATIONS=WeakKeyDictionary(),WeakKeyDictionary()
_MAX_BYTES=32*1024*1024
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,
    entry_fill_verified=False,paid_fee_knownness_verified=False,cash_label_qualified=False,
    serving_authorized=False)
_CALLERS={
    'partial_wal':'_execute_partial_tp_unlocked','partial_clear':'_execute_partial_tp_unlocked',
    'recovery_wal':'_retry_pending_partial_accounting','recovery_clear':'_retry_pending_partial_accounting',
    'full_partial_wal':'_execute_full_exit_inner','full_partial_clear':'_execute_full_exit_inner',
    'terminal_wal':'_execute_full_exit_inner',
    'terminal_remove':'_cleanup_accounted_close_state',
    'recovery_terminal_remove':'_cleanup_accounted_close_state',
    'recovery_terminal_wal':None,'entry_promotion':None,
    'emergency_wal':None,'emergency_remove':None,'emergency_dust_remove':None,
}
_ROLES=(('bot_utils.trade_state','update_many_if_current'),
    ('bot_utils.trade_state','remove_with_restore_fields'),
    ('bot_utils.trade_state','promote_position_generation'),
    ('bot_utils.trade_state','TradeState.update_many'),('bot_utils.trade_state','TradeState.get'),
    ('bot_utils.trade_state','TradeState.add'),('bot_utils.trade_state','TradeState.remove'),
    ('bot_utils.trade_state','TradeState.has'),
    ('bot_utils.trade_state','TradeState._persist_snapshot'),
    ('bot_utils.trade_state','TradeState._snapshot_locked'),
    ('bot_utils.state_persist','atomic_save_json'),
    ('trading.original_persistence_receipts','prepare_state_write'),
    ('trading.original_persistence_receipts','acknowledge_state_write'),
    ('trading.original_persistence_receipts','ReceiptQueue.submit'),
    ('trading.original_persistence_receipts','runtime_clock_sample'))


class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('original spot state token is not data')
        return super().__new__(cls)
    def __reduce__(self):raise TypeError('original spot state token cannot be serialized')
    def __copy__(self):raise TypeError('original spot state token cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('original spot state token cannot be copied')


class OriginalSpotStateSession(_Token):pass
class OriginalSpotStateObservation(_Token):pass


@dataclass(frozen=True,slots=True)
class OriginalSpotStateFacts:
    canonical_bytes:bytes
    def to_native(self):return json.loads(self.canonical_bytes)


def _plain(value):
    raw=canonical(value)
    if len(raw)>8*1024*1024:raise ValueError('spot state observation byte budget')
    return json.loads(raw)


def _origins(*,emergency=False):
    from trading.native_training_qualification import _origin
    cache={};result={};functions={}
    roles=_ROLES+((('bot_utils.spot_exits','emergency_close_all_spot'),
        ('bot_utils.spot_exits','_persist_spot_exit_fields'),('bot_utils.spot_exits','_remove_accounted_state'),('core.spot_bot_exits','ExitsMixin._cleanup_accounted_close_state'),('trading.original_spot_state_capture','_acquisition_capture_service'),('trading.original_spot_state_capture','native_acquisition_capture_available'),('trading.original_spot_state_capture','confirm_original_spot_acquisition_residual'),('trading.original_spot_state_capture','_state'),('trading.original_spot_state_capture','_host'),('core.original_spot_capture_service','OriginalSpotCaptureService._on_state_observation'),('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references'),('trading.native_finance_capture','_state'),('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for'),('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),('trading.original_trend_worker_capture','original_trend_residual_references')) if emergency else ())
    for module,name in roles:
        function,manifest=_origin(module,name,cache)
        result[module+'.'+name]=manifest.sha256;functions[module+'.'+name]=function
    from bot_utils import trade_state
    if trade_state.atomic_save_json is not functions['bot_utils.state_persist.atomic_save_json']:
        raise ValueError('spot state persistence alias changed')
    return result,functions


def _sample():
    from trading.original_feature_observation import _sample as native
    import core.clock
    return native()[0]


def _methods(state,functions):
    for name in ('get','update_many','add','remove','has','_persist_snapshot','_snapshot_locked'):
        method=getattr(state,name)
        if (type(method) is not MethodType or method.__self__ is not state
                or method.__func__ is not functions['bot_utils.trade_state.TradeState.'+name]):
            raise ValueError('spot state instance replaced its original method')


def _state(session):
    if type(session) is not OriginalSpotStateSession or session not in _SESSIONS:
        raise ValueError('registered original spot state session required')
    value=_SESSIONS[session]
    if value['pid']!=os.getpid() or value['thread']!=threading.get_ident():
        raise ValueError('foreign original spot state session')
    return value


def _host(value):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_journal import _identity
    host=value['host'];state=value['state'];scope=dict(value['context'].scope)
    if (host.state is not state or type(state) is not TradeState
            or host.BOT_NAME!=scope['bot'] or type(host.simulation) is not bool
            or host.simulation!=(scope['mode']=='SIM') or state._is_futures is not False
            or state._bot_name!=(None if scope['mode']=='SIM' else scope['bot'])
            or Path(state._db_file).absolute()!=value['path']
            or _identity(value['root'],directory=True)!=value['root_identity']
            or _identity(value['path'].parent,directory=True)!=value['parent_identity']):
        raise ValueError('original spot state host/writer/namespace changed')


def _readonly_row(value,symbol):
    """Inspect memory only: TradeState.get() can retry coordination writes."""
    state=value['state'];lock=value['state_lock']
    if (value['pid']!=os.getpid() or value['thread']!=threading.get_ident()
            or state._lock is not lock or type(lock) is not LockType):
        raise ValueError('original spot state snapshot actor/lock changed')
    if not lock.acquire(timeout=.25):raise TimeoutError('spot state observation lock deadline')
    try:
        if type(state._trades) is not dict:raise ValueError('native spot state dictionary required')
        revision,persisted=state._rev,state._persisted_rev
        if any(type(item) is not int or item<0 for item in (revision,persisted)):
            raise ValueError('invalid original spot state revisions')
        return _plain(state._trades.get(symbol)),revision,persisted,getattr(state,'_original_receipt_writer_nonce',None)
    finally:lock.release()


@contextmanager
def original_spot_state_capture_session(host,*,context,fixture_root,finance_session=None,event_callback=None):
    from trading.native_finance_journal import _identity
    from bot_utils.trade_state import TradeState
    if _ACTIVE.get() is not None or type(context) is not OperationContext:
        raise ValueError('one explicit original spot state operation required')
    scope=dict(context.scope)
    if scope['bot'] not in ('SPOT','TREND') or scope['market_type']!='spot':
        raise ValueError('spot state adapter is restricted to SPOT/TREND')
    if type(host.state) is not TradeState:raise ValueError('exact original TradeState writer required')
    if event_callback is not None and not callable(event_callback):raise ValueError('spot state callback must be callable')
    root=Path(fixture_root).absolute();path=Path(host.state._db_file).absolute()
    workspace=Path(__file__).resolve().parents[1]
    root_identity=_identity(root,directory=True)
    if (root.is_relative_to(workspace) or workspace.is_relative_to(root)
            or not path.is_relative_to(root)):
        raise ValueError('explicit isolated DEV state namespace required')
    if path.exists():_identity(path,directory=False)
    origins,functions=_origins()
    _methods(host.state,functions)
    if context.clock is not functions['trading.original_persistence_receipts.runtime_clock_sample']:
        raise ValueError('original spot state context requires its genuine native clock function')
    if finance_session is not None:
        from trading.native_finance_capture import _state as native_state
        financial=native_state(finance_session)
        if financial['host'] is not host or financial['scope']!=scope:
            raise ValueError('spot state and native SQL sessions differ')
    if len(_SESSIONS)>=128:raise ValueError('spot state session budget')
    session=OriginalSpotStateSession(_SEAL)
    if type(host.state._lock) is not LockType:raise ValueError('original spot state lock required')
    value=dict(host=host,state=host.state,state_lock=host.state._lock,context=context,finance_session=finance_session,
        path=path,root=root,root_identity=root_identity,parent_identity=_identity(path.parent,directory=True),
        origins=origins,pid=os.getpid(),thread=threading.get_ident(),events=[],observations=[],
        closed=False,failures=0,overflow=False,bytes=0,event_callback=event_callback)
    value['cash_origin']=None
    try:
        from trading.native_training_qualification import _origin
        make_origin,make_binding=_origin('trading.original_spot_entry_capture','_spot_cash_make_origin')
        origin=make_origin(host,finance_session)
        actual,_=_origin('trading.original_spot_entry_capture','_spot_cash_make_origin')
        if actual is not make_origin or not make_binding.matches(actual):raise ValueError('original origin issuer changed')
        value['cash_origin']=origin
    except Exception:
        value['cash_origin']=None
    _host(value);_SESSIONS[session]=value
    token=_ACTIVE.set(session)
    try:yield session
    finally:
        value['closed']=True
        _ACTIVE.reset(token)


def _caller(host,stage):
    from trading.native_training_qualification import _origin
    if stage=='entry_promotion':
        role=('core.spot_bot_scan','ScanMixin._try_open_trade') if host.BOT_NAME=='SPOT' else ('core.trend_bot','TrendBot._add_trend_state')
        actor='self'
    elif stage in ('emergency_wal','emergency_remove','emergency_dust_remove'):
        role=('bot_utils.spot_exits','emergency_close_all_spot');actor=None
    elif stage=='recovery_terminal_wal':
        role=('core.spot_bot_reconcile','_record_spot_offline_close');actor='bot'
    else:role=('core.spot_bot_exits','ExitsMixin.'+_CALLERS[stage]);actor='self'
    function,manifest=_origin(*role)
    frame=inspect.currentframe()
    try:
        while frame is not None:
            if frame.f_code is function.__code__ and frame.f_globals is function.__globals__:
                if actor is not None and frame.f_locals.get(actor) is host:return manifest.sha256
                if actor is None and frame.f_locals.get('state') is host.state and frame.f_locals.get('ex') is host.ex and frame.f_locals.get('bot_name')==host.BOT_NAME and frame.f_locals.get('simulation') is host.simulation:return manifest.sha256
            frame=frame.f_back
        return None
    finally:del frame


def _matches(row,updates,entry_id):
    if type(row) is not dict or row.get('entry_id')!=entry_id:return False
    return all((key in row or expected is None) and canonical(row.get(key))==canonical(expected)
               for key,expected in updates.items())


def validate_original_spot_state_observation(facts):
    """Validate the closed data hull. This does not mint a native observation."""
    keys={'kind','schema_version','observation_id','target_service','state','stage','symbol','entry_id',
        'scope','operation_id','invocation_id','declared_generation','writer_id','revision_before','revision_after',
        'before','updates','expected_row','after','call_kwargs','effect_outcome','removal','state_records',
        'queue_health','loaded_origin_sha256s','caller_manifest_sha256','original_caller_verified','result',
        'error_type','monotonic_before_ns','monotonic_after_ns','capture_before','capture_after','verification_flags'}
    if type(facts) is not dict or set(facts)!=keys:raise ValueError('closed spot state observation required')
    value=_plain(facts)
    if ((value['kind'],value['schema_version']) not in (('original_spot_state_write_observation_v2',2),('original_spot_state_write_observation_v3',3)) or type(value['schema_version']) is not int
            or value['state'] not in ('RECORDED','UNCONFIRMED')
            or value['stage'] not in _CALLERS):raise ValueError('invalid spot state observation version/stage')
    target=('promote_position_generation' if value['stage']=='entry_promotion' else
        'remove_with_restore_fields' if value['stage'] in ('terminal_remove','recovery_terminal_remove','emergency_remove','emergency_dust_remove')
        else 'update_many_if_current')
    if value['target_service']!=target:raise ValueError('spot state stage/target mismatch')
    def token(item,nullable=False):
        if item is None and nullable:return
        if type(item) is not str or not 0<len(item)<=512 or any(ord(c)<32 for c in item):
            raise ValueError('invalid spot state text')
    def sha(item,nullable=False):
        if item is None and nullable:return
        if type(item) is not str or len(item)!=64 or any(c not in '0123456789abcdef' for c in item):
            raise ValueError('invalid spot state digest')
    for name in ('symbol','operation_id','invocation_id'):token(value[name])
    for name in ('entry_id','declared_generation','writer_id','error_type'):token(value[name],True)
    scope=value['scope']
    if (type(scope) is not dict or set(scope)!={'bot','mode','venue','market_type','account_scope'}
            or scope['bot'] not in ('SPOT','TREND') or scope['mode'] not in ('SIM','LIVE')
            or scope['market_type']!='spot'):raise ValueError('invalid spot state scope')
    token(scope['venue']);token(scope['account_scope'],True)
    if scope['venue']!=scope['venue'].lower():raise ValueError('noncanonical spot venue')
    for name in ('revision_before','revision_after','monotonic_before_ns','monotonic_after_ns'):
        if type(value[name]) is not int or value[name]<0:raise ValueError('invalid spot state revision/time')
    if (value['revision_after']<value['revision_before']
            or value['monotonic_after_ns']<value['monotonic_before_ns']):raise ValueError('reversed spot state interval')
    for name in ('before','expected_row','after'):
        if value[name] is not None and type(value[name]) is not dict:raise ValueError('invalid spot state row')
    if type(value['updates']) is not dict or type(value['call_kwargs']) is not dict:raise ValueError('invalid spot state operands')
    kwargs=value['call_kwargs']
    if target=='promote_position_generation':
        if (set(kwargs)!={'create_fields','finalize_entry','create_if_absent'}
                or kwargs['create_fields'] is not None and type(kwargs['create_fields']) is not dict
                or type(kwargs['finalize_entry']) is not bool or type(kwargs['create_if_absent']) is not bool):
            raise ValueError('invalid spot promotion operands')
    elif kwargs:raise ValueError('unexpected spot state keyword operands')
    if (type(value['original_caller_verified']) is not bool
            or type(value['result']) not in (bool,type(None))):raise ValueError('invalid spot state result flags')
    sha(value['caller_manifest_sha256'],True)
    if value['original_caller_verified']!=(value['caller_manifest_sha256'] is not None):
        raise ValueError('spot state caller binding mismatch')
    if (type(value['verification_flags']) is not dict or set(value['verification_flags'])!=set(_FLAGS)
            or any(type(flag) is not bool or flag is not False for flag in value['verification_flags'].values())):
        raise ValueError('spot state data cannot grant authority')
    origins=value['loaded_origin_sha256s']
    roles=_ROLES+((('bot_utils.spot_exits','emergency_close_all_spot'),('bot_utils.spot_exits','_persist_spot_exit_fields'),('bot_utils.spot_exits','_remove_accounted_state'),('core.spot_bot_exits','ExitsMixin._cleanup_accounted_close_state'),('trading.original_spot_state_capture','_acquisition_capture_service'),('trading.original_spot_state_capture','native_acquisition_capture_available'),('trading.original_spot_state_capture','confirm_original_spot_acquisition_residual'),('trading.original_spot_state_capture','_state'),('trading.original_spot_state_capture','_host'),('core.original_spot_capture_service','OriginalSpotCaptureService._on_state_observation'),('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references'),('trading.native_finance_capture','_state'),('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.delivery_for'),('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery'),('trading.original_trend_worker_capture','original_trend_residual_references')) if value['schema_version']==3 else ())
    if value['schema_version']==3 and value['stage'] not in ('emergency_wal','emergency_remove','emergency_dust_remove'):raise ValueError('closed emergency state version required')
    if value['schema_version']==2 and value['stage'] in ('emergency_wal','emergency_remove','emergency_dust_remove'):raise ValueError('emergency requires new state version')
    if type(origins) is not dict or set(origins)!={module+'.'+name for module,name in roles}:
        raise ValueError('closed spot state origins required')
    for item in origins.values():sha(item)
    removal=value['removal']
    if type(removal) is not dict or set(removal)!={'marker_record_ids','absence_record_ids','restoration_record_ids'}:
        raise ValueError('closed spot removal diagnostics required')
    if type(value['state_records']) is not list or len(value['state_records'])>32:raise ValueError('spot state record budget')
    record_ids=set()
    for record in value['state_records']:
        if type(record) is not dict or record.get('kind')!='state_file_write_ack':raise ValueError('invalid spot state ACK record')
        token(record.get('record_id'));record_ids.add(record['record_id'])
        native=record.get('facts')
        if (type(native) is not dict or type(native.get('snapshot')) is not dict
                or type(native.get('revision')) is not int
                or not value['revision_before']<native['revision']<=value['revision_after']
                or native.get('snapshot_sha256')!=digest(native['snapshot'])
                or record.get('writer_id')!=value['writer_id']
                or canonical(record.get('scope'))!=canonical(scope)
                or record.get('operation_id')!=value['operation_id']
                or record.get('invocation_id')!=value['invocation_id']):raise ValueError('spot state ACK binding mismatch')
    for ids in removal.values():
        if type(ids) is not list or len(ids)>32 or len(set(ids))!=len(ids) or any(item not in record_ids for item in ids):
            raise ValueError('invalid spot removal ACK references')
    allowed_effects=({'removed','restored','pending_release','no_proven_removal'} if target=='remove_with_restore_fields'
        else {'promoted','no_proven_promotion'} if target=='promote_position_generation' else {'updated','no_proven_update'})
    if value['effect_outcome'] not in allowed_effects:raise ValueError('spot state effect mismatch')
    if target!='remove_with_restore_fields' and any(removal.values()):raise ValueError('unexpected removal diagnostics')
    from trading.expectancy_contract_codec import _shape,_DEFS,_facts_and_clocks
    for name in ('capture_before','capture_after'):
        _shape(value[name],_DEFS['ClockInterval']);_facts_and_clocks(value[name])
    health=value['queue_health']
    if (type(health) is not dict or set(health)!={'accepted','dropped','queued_bytes','queued','closed'}
            or type(health['closed']) is not bool
            or any(type(health[key]) is not int or health[key]<0 for key in ('accepted','dropped','queued_bytes','queued'))):
        raise ValueError('spot state queue health required')
    if value['state']=='RECORDED':
        oid=value['observation_id']
        if (type(oid) is not str or len(oid)!=32 or any(c not in '0123456789abcdef' for c in oid)
                or value['result'] is not True or value['error_type'] is not None
                or not value['state_records'] or value['entry_id'] is None or value['writer_id'] is None
                or value['queue_health'].get('dropped')!=0):raise ValueError('incomplete recorded spot state observation')
        if target=='remove_with_restore_fields':
            if (value['after'] is not None or value['effect_outcome']!='removed'
                    or not removal['absence_record_ids'] or removal['restoration_record_ids']):
                raise ValueError('recorded removal requires actual non-restored absence')
    elif value['observation_id'] is not None:raise ValueError('unconfirmed state cannot carry an observation ID')
    return value


def _append(value,event):
    validate_original_spot_state_observation(event)
    raw=canonical(event)
    if len(value['events'])>=128 or value['bytes']+len(raw)>_MAX_BYTES:
        value['overflow']=True;return None
    value['bytes']+=len(raw);value['events'].append(json.loads(raw))
    if event['state']=='RECORDED':
        if len(_OBSERVATIONS)>=512:
            value['overflow']=True;return None
        observation=OriginalSpotStateObservation(_SEAL)
        _OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),raw,value.get('cash_origin'))
        value['observations'].append(observation)
        if value['event_callback'] is not None:
            try:value['event_callback'](observation)
            except Exception:value['failures']+=1
        return observation
    return None


def _invoke_state_call(host,stage,function,state,symbol,updates,expected_row,*,target_service,call_kwargs):
    """Shared observation mechanics; the supplied original executes once."""
    def call_target():
        if target_service=='remove_with_restore_fields':
            return function(state,symbol,updates,expected_row=expected_row)
        return function(state,symbol,updates,expected_row,**call_kwargs)
    session=_ACTIVE.get()
    if session is None:return call_target(),None
    value=_state(session)
    if value['host'] is not host:return call_target(),None
    prepared=None
    try:
        if stage not in _CALLERS or state is not value['state']:raise ValueError('spot state stage/owner differs')
        _host(value)
        emergency=stage in ('emergency_wal','emergency_remove','emergency_dust_remove')
        origins,functions=_origins(emergency=emergency)
        if any(origins.get(k)!=v for k,v in value['origins'].items()) or function is not functions['bot_utils.trade_state.'+target_service]:
            raise ValueError('spot state target is not its exact original function')
        _methods(state,functions)
        before,revision_before,_,_=_readonly_row(value,symbol)
        fields=_plain(updates);expected=_plain(expected_row)
        entry_id=expected.get('entry_id') if type(expected) is dict else None
        queue=ReceiptQueue(max_items=32,max_bytes=8*1024*1024)
        context=value['context']
        private_context=OperationContext(operation_id=context.operation_id,invocation_id=context.invocation_id,
            request_sha256=context.request_sha256,source_policy_sha256=context.source_policy_sha256,
            scope=dict(context.scope),generation=context.generation,sink=queue,clock=context.clock,
            producer_id=context.producer_id)
        prepared=dict(queue=queue,context=private_context,before=before,updates=fields,expected=expected,
            call_kwargs=_plain(call_kwargs),origins=origins,emergency=emergency,
            entry_id=entry_id,revision_before=revision_before,caller_manifest_sha256=_caller(host,stage),
            monotonic_before_ns=time.monotonic_ns(),capture_before=_sample())
    except Exception:
        value['failures']+=1
    result=None;primary=None;observation=None
    try:
        if prepared is None:return call_target(),None
        with original_operation(prepared['context']):
            result=call_target()
    except BaseException as error:
        primary=error
        raise
    finally:
        if prepared is not None:
            try:
                _host(value)
                after_origins,after_functions=_origins(emergency=prepared['emergency'])
                if after_origins!=prepared['origins']:raise ValueError('spot state source changed during original call')
                _methods(state,after_functions)
                after,_,persisted_after,writer_id=_readonly_row(value,symbol)
                records=[]
                while True:
                    try:raw=prepared['queue'].take(timeout=0)
                    except Empty:break
                    try:records.append(json.loads(raw))
                    finally:prepared['queue'].task_done()
                health=prepared['queue'].health();prepared['queue'].close()
                related=[]
                for record in records:
                    facts=record.get('facts',{})
                    if (record.get('kind')=='state_file_write_ack' and record.get('writer_id')==writer_id
                            and record.get('scope')==dict(value['context'].scope)
                            and record.get('operation_id')==value['context'].operation_id
                            and record.get('invocation_id')==value['context'].invocation_id
                            and facts.get('snapshot_sha256')==digest(facts.get('snapshot'))
                            and type(facts.get('revision')) is int
                            and prepared['revision_before']<facts['revision']<=persisted_after):
                        related.append(record)
                entry=prepared['entry_id']
                generation_known=type(entry) is str and bool(entry)
                markers=[];absences=[];restorations=[]
                if target_service=='remove_with_restore_fields':
                    for record in related:
                        snapshot=record['facts']['snapshot'];row=snapshot.get(symbol)
                        if symbol not in snapshot:absences.append(record['record_id'])
                        elif type(row) is dict and row.get('entry_id')==entry:
                            if absences:restorations.append(record['record_id'])
                            elif row.get('claim_release_pending') is True:markers.append(record['record_id'])
                    linked=related
                    effect=('removed' if after is None and absences and not restorations else
                        'restored' if restorations else 'pending_release' if markers else 'no_proven_removal')
                    matching=after is None and bool(absences) and not restorations
                elif target_service=='promote_position_generation':
                    linked=[record for record in related
                        if type(after) is dict and after.get('entry_id')==entry
                        and canonical(record['facts']['snapshot'].get(symbol))==canonical(after)]
                    matching=type(after) is dict and after.get('entry_id')==entry
                    effect='promoted' if matching and linked else 'no_proven_promotion'
                else:
                    linked=[record for record in related if _matches(record['facts']['snapshot'].get(symbol),prepared['updates'],entry)]
                    matching=_matches(after,prepared['updates'],entry)
                    effect='updated' if matching and linked else 'no_proven_update'
                same_before=(type(prepared['before']) is dict and prepared['before'].get('entry_id')==entry
                    or target_service=='promote_position_generation' and prepared['before'] is None)
                recorded=(primary is None and result is True and generation_known and bool(linked)
                    and health['dropped']==0 and same_before and matching)
                capture_after=_sample()
                monotonic_after_ns=time.monotonic_ns()
                event=dict(kind='original_spot_state_write_observation_v3' if prepared['emergency'] else 'original_spot_state_write_observation_v2',schema_version=3 if prepared['emergency'] else 2,
                    observation_id=uuid4().hex if recorded else None,target_service=target_service,
                    state='RECORDED' if recorded else 'UNCONFIRMED',stage=stage,symbol=symbol,entry_id=entry,
                    scope=dict(value['context'].scope),operation_id=value['context'].operation_id,
                    invocation_id=value['context'].invocation_id,declared_generation=value['context'].generation,
                    writer_id=writer_id,revision_before=prepared['revision_before'],revision_after=persisted_after,
                    before=prepared['before'],updates=prepared['updates'],expected_row=prepared['expected'],after=after,
                    call_kwargs=prepared['call_kwargs'],effect_outcome=effect,
                    removal=dict(marker_record_ids=markers,absence_record_ids=absences,restoration_record_ids=restorations),
                    state_records=linked,queue_health=health,loaded_origin_sha256s=dict(prepared['origins']),
                    caller_manifest_sha256=prepared['caller_manifest_sha256'],
                    original_caller_verified=prepared['caller_manifest_sha256'] is not None,
                    result=result if type(result) in (bool,type(None)) else None,
                    error_type=None if primary is None else type(primary).__name__,
                    monotonic_before_ns=prepared['monotonic_before_ns'],monotonic_after_ns=monotonic_after_ns,
                    capture_before=prepared['capture_before'],capture_after=capture_after,verification_flags=dict(_FLAGS))
                observation=_append(value,event)
            except BaseException as observer_error:
                value['failures']+=1
                if primary is not None:primary.add_note('Spot state observer: '+type(observer_error).__name__)
                elif not isinstance(observer_error,Exception):raise
    return result,observation


def invoke_original_spot_state_update(host,stage,function,state,symbol,updates,expected_row):
    result,_=_invoke_state_call(host,stage,function,state,symbol,updates,expected_row,
        target_service='update_many_if_current',call_kwargs={})
    return result


def invoke_original_spot_state_remove(host,stage,function,state,symbol,restore_fields,*,expected_row=None):
    result,_=_invoke_state_call(host,stage,function,state,symbol,restore_fields,expected_row,
        target_service='remove_with_restore_fields',call_kwargs={})
    return result


def invoke_original_spot_state_promotion(host,function,state,symbol,updates,expected_row,*,
        create_fields=None,finalize_entry=False,create_if_absent=True):
    result,observation=_invoke_state_call(host,'entry_promotion',function,state,symbol,updates,expected_row,
        target_service='promote_position_generation',call_kwargs=dict(create_fields=create_fields,
            finalize_entry=finalize_entry,create_if_absent=create_if_absent))
    if observation is not None:
        try:
            from trading.native_training_qualification import _origin
            callback,_=_origin('trading.original_spot_entry_capture','record_original_spot_entry_promotion')
            callback(host,observation,result=result)
        except Exception:
            session=_ACTIVE.get()
            if session is not None:_state(session)['failures']+=1
    return result


def invoke_original_spot_state_replay_update(function,state,symbol,updates,expected_row):
    session=_ACTIVE.get()
    if session is None:return function(state,symbol,updates,expected_row)
    host=_state(session)['host']
    return invoke_original_spot_state_update(host,'recovery_terminal_wal',function,state,symbol,updates,expected_row)


def original_spot_state_observations(session):return tuple(_state(session)['observations'])


def inspect_original_spot_state_observation(observation):
    if type(observation) is not OriginalSpotStateObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original spot state observation required')
    row=_OBSERVATIONS[observation]
    pid,thread,raw=row[:3]
    if pid!=os.getpid():raise ValueError('foreign native observation process')
    if thread!=threading.get_ident() or (len(row)==5 and row[-1][2]() is not threading.current_thread()):
        from trading.native_training_qualification import _origin
        recipient,_=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        raw=recipient('trading.original_spot_state_capture',observation,row)
    return OriginalSpotStateFacts(raw)


def _sql_observations(value):
    if value['finance_session'] is None:return []
    from trading.native_training_qualification import _origin
    getter,_=_origin('trading.native_finance_capture','native_finance_capture_observations')
    inspector,_=_origin('trading.native_finance_journal','inspect_native_finance_commit_observation')
    return [inspector(obs).to_native() for obs in getter(value['finance_session'])]


def _trade_match(observation,trade,wal):
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.native_training_qualification import _origin
    params=dict(zip(TRADE_COLUMNS,observation['actual_params']))
    scope=wal['scope']
    if (params['bot_name'].removesuffix(' (SIM)')!=scope['bot'] or params['symbol']!=wal['symbol']
            or params['entry_id']!=wal['entry_id'] or params['is_partial']!=(1 if trade.get('is_partial') is True else 0) or params['is_futures']!=0
            or params['is_sim']!=(1 if scope['mode']=='SIM' else 0)):
        return False
    for field in ('buy_price','sell_price','profit_pct','profit_usdt','invested_usdt','fees_usdt'):
        actual,expected=params[field],trade.get(field)
        if type(expected) not in (int,float) or not math.isfinite(expected) or actual!=float(expected):return False
    timestamp,_=_origin('core.database','_trade_timestamp_db')
    for field in ('buy_time','sell_time'):
        if params[field]!=timestamp(trade[field],field)[0]:return False
    if params['reason']!=trade['reason']:return False
    order,_=_origin('core.database','_trade_exchange_order_id_db')
    return params['exchange_order_id']==order(trade.get('exchange_order_id'))


def _chains(value):
    observations=_sql_observations(value);chains=[]
    events=value['events']
    for index,wal in enumerate(events):
        if (wal['stage'] not in ('partial_wal','full_partial_wal') or wal['state']!='RECORDED'
                or not wal['original_caller_verified']):continue
        pending=wal['updates'].get('accounting_pending_partials')
        if type(pending) is not list or not pending:continue
        trade=pending[-1]
        matches=[obs for obs in observations if _trade_match(obs,trade,wal)]
        unique={(obs['commit_result']['data']['generation_id'],obs['commit_result']['data']['trade_id']):obs for obs in matches}
        clear=next((event for event in events[index+1:] if event['stage'] in ('partial_clear','recovery_clear','full_partial_clear')
            and event['state']=='RECORDED' and event['original_caller_verified']
            and event['writer_id']==wal['writer_id'] and event['entry_id']==wal['entry_id']
            and event['symbol']==wal['symbol'] and event['revision_before']>=wal['revision_after']
            and canonical(event['updates'].get('accounting_pending_partials'))==canonical(pending[:-1])),None)
        state='RECORDED' if len(unique)==1 and clear is not None else 'UNFINISHED'
        financial=next(iter(unique.values())) if len(unique)==1 else None
        if financial is not None and clear is not None:
            ack=financial['commit_result']['commit_ack_observation']
            if (ack is None or ack['monotonic_after_ns']<wal['monotonic_after_ns']
                    or ack['monotonic_after_ns']>clear['monotonic_before_ns']):state='UNFINISHED'
        spans=([wal['capture_after'],clear['capture_after'],financial['commit_result']['observation']['capture_after']]
            if state=='RECORDED' else [])
        available=(max(span['upper_ms'] for span in spans)
            if spans and all(span['status']=='known' for span in spans) else None)
        chains.append(dict(state=state,wal=wal,sql_observation=financial,clear=clear,available_by_ms=available,
            availability_policy='max_actual_wal_sql_clear_observations_no_backdating',
            verification_flags=dict(_FLAGS)))
    return chains


def _terminal_trade(wal):
    """Exact original WAL projection; absent operands remain absent/unknown."""
    before=wal.get('before');updates=wal.get('updates')
    if type(before) is not dict or type(updates) is not dict or updates.get('accounting_pending') is not True:
        return None
    trade={'buy_price':before.get('buy'),'buy_time':before.get('buy_time'),'is_partial':False}
    for name in ('sell_price','sell_time','profit_pct','profit_usdt','invested_usdt','fees_usdt','reason','exchange_order_id'):
        trade[name]=updates.get('accounting_pending_'+name)
    return trade


def _terminal_match(observation,wal):
    trade=_terminal_trade(wal)
    if trade is None or any(trade.get(name) is None for name in ('buy_time','sell_time','reason')):return False
    return _trade_match(observation,trade,wal)


def _terminal_chains(value):
    observations=_sql_observations(value);chains=[];events=value['events']
    for index,wal in enumerate(events):
        if (wal['stage'] not in ('terminal_wal','recovery_terminal_wal') or wal['state']!='RECORDED'
                or not wal['original_caller_verified'] or wal['updates'].get('accounting_pending') is not True):continue
        matches=[obs for obs in observations if _terminal_match(obs,wal)]
        unique={(obs['commit_result']['data']['generation_id'],obs['commit_result']['data']['trade_id']):obs for obs in matches}
        removal=next((event for event in events[index+1:]
            if event['stage'] in ('terminal_remove','recovery_terminal_remove') and event['state']=='RECORDED'
            and event['original_caller_verified'] and event['effect_outcome']=='removed'
            and event['writer_id']==wal['writer_id'] and event['entry_id']==wal['entry_id']
            and event['symbol']==wal['symbol'] and event['operation_id']==wal['operation_id']
            and event['invocation_id']==wal['invocation_id']
            and event['revision_before']>=wal['revision_after']),None)
        financial=next(iter(unique.values())) if len(unique)==1 else None
        state='RECORDED' if financial is not None and removal is not None else 'UNFINISHED'
        if state=='RECORDED':
            ack=financial['commit_result']['commit_ack_observation']
            if (ack is None or ack['monotonic_after_ns']<wal['monotonic_after_ns']
                    or ack['monotonic_after_ns']>removal['monotonic_before_ns']):state='UNFINISHED'
        spans=([wal['capture_after'],removal['capture_after'],financial['commit_result']['observation']['capture_after']]
            if state=='RECORDED' else [])
        available=(max(span['upper_ms'] for span in spans)
            if spans and all(span['status']=='known' for span in spans) else None)
        chains.append(dict(state=state,wal=wal,sql_observation=financial,removal=removal,available_by_ms=available,
            availability_policy='max_actual_wal_sql_removal_observations_no_backdating',verification_flags=dict(_FLAGS)))
    return chains


def inspect_original_spot_state_capture(session):
    value=_state(session)
    return OriginalSpotStateFacts(canonical(dict(kind='original_spot_state_capture_v1',schema_version=1,
        closed=value['closed'],scope=dict(value['context'].scope),events=value['events'],
        failures=value['failures'],overflow=value['overflow'],observed_bytes=value['bytes'],
        partial_chains=_chains(value),terminal_chains=_terminal_chains(value),verification_flags=dict(_FLAGS))))


def inspect_original_spot_state_observation_origin(observation,*,host,connection,journal_capability):
    inspect_original_spot_state_observation(observation)
    saved=_OBSERVATIONS[observation]
    if len(saved) not in (4,5):raise ValueError('historical state observation has no actual source origin')
    from trading.native_training_qualification import _origin
    inspect_origin,binding=_origin('trading.original_spot_entry_capture','_spot_cash_inspect_origin')
    facts=inspect_origin(saved[3],host=host,connection=connection,journal_capability=journal_capability)
    actual,_=_origin('trading.original_spot_entry_capture','_spot_cash_inspect_origin')
    if actual is not inspect_origin or not binding.matches(actual):raise ValueError('original source origin inspector changed')
    return OriginalSpotStateFacts(canonical(facts))


def _acquisition_capture_service(state):
    """Resolve the genuine existing service; no user callback is an authority."""
    from types import MethodType
    from trading.native_training_qualification import _origin
    session=_ACTIVE.get()
    if session is None:return None
    checked={}
    for name in ('_state','_host'):
        function,manifest=_origin('trading.original_spot_state_capture',name)
        if globals().get(name) is not function:raise ValueError('native state gate alias changed')
        checked[name]=(function,manifest)
    value=checked['_state'][0](session);checked['_host'][0](value)
    if value['context'].scope['bot']not in('SPOT','TREND'):return None
    if value['state'] is not state or value['finance_session'] is None:return None
    callback=value['event_callback']
    target,_=_origin('core.original_spot_capture_service','OriginalSpotCaptureService._on_state_observation')
    if type(callback) is not MethodType or callback.__func__ is not target:return None
    service=callback.__self__;operation=service._operation
    if (service.host is not value['host'] or service._state is not state or operation is None
            or operation.state_session is not session or operation.context is not value['context']):return None
    inspector,_=_origin('trading.native_finance_capture','_state')
    from trading.native_finance_capture import _ACTIVE as finance_active
    financial=inspector(value['finance_session'])
    if (finance_active.get() is not value['finance_session'] or financial['closed']
            or financial['host'] is not service.host or financial['connection'] is not service.connection
            or financial['capability'] is not service.journal_capability):return None
    for name,(function,manifest) in checked.items():
        actual,_=_origin('trading.original_spot_state_capture',name)
        if actual is not function or globals().get(name) is not function or not manifest.matches(actual):
            raise ValueError('native acquisition service gate changed')
    return service,operation,financial


def native_acquisition_capture_available(state):
    """Optional genuine witness availability; never selects financial policy."""
    try:
        from trading.native_training_qualification import _origin
        gate,manifest=_origin('trading.original_spot_state_capture','_acquisition_capture_service')
        result=gate(state)
        actual,_=_origin('trading.original_spot_state_capture','_acquisition_capture_service')
        return result is not None and actual is gate and manifest.matches(actual)
    except Exception:return False


def confirm_original_spot_acquisition_residual(state,symbol,row):
    """Require durable original Residual-WAL before operational dust removal.

    A bounded pending writer leaves the already-booked original state barrier
    intact. No receipt, ACK, clock or delivery is minted by this check.
    """
    try:
        from trading.native_training_qualification import _origin
        import inspect
        caller_roles=(('bot_utils.spot_exits','_remove_accounted_state'),
            ('core.spot_bot_exits','ExitsMixin._cleanup_accounted_close_state'))
        frame=inspect.currentframe().f_back;caller_binding=None;caller_role=None;caller_host=None
        try:
            for module,name in caller_roles:
                function,profile=_origin(module,name)
                if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:continue
                if module=='bot_utils.spot_exits':
                    if (frame.f_locals.get('state') is not state or frame.f_locals.get('sym')!=symbol
                            or frame.f_locals.get('expected_row') is not row):return False
                else:
                    caller_host=frame.f_locals.get('self')
                    if (caller_host is None or caller_host.state is not state
                            or frame.f_locals.get('sym')!=symbol or frame.f_locals.get('d') is not row):return False
                caller_binding=(function,profile);caller_role=(module,name);break
            if caller_binding is None:return False
        finally:del frame
        gate,binding=_origin('trading.original_spot_state_capture','_acquisition_capture_service')
        resolved=gate(state)
        if resolved is None:return False
        service,operation,financial=resolved
        if caller_host is not None and caller_host is not service.host:return False
        origins,origins_manifest=_origin('trading.original_spot_state_capture','_origins')
        if globals().get('_origins') is not origins:return False
        before,functions=origins(emergency=True)
        record=row.get('spot_close_acquisition_v1') if type(row) is dict else None
        if type(record) is not dict:return False
        reference_reader,reference_manifest=_origin('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references')
        inspect_delivery,delivery_manifest=_origin('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery')
        inspect_state,state_manifest=_origin('trading.original_spot_state_capture','inspect_original_spot_state_observation')
        prior,prior_manifest=_origin('trading.original_trend_worker_capture','original_trend_residual_references')
        stop=min(financial['deadline'],time.monotonic()+2.)
        while time.monotonic()<stop:
            current=reference_reader(service,operation)['observations']
            candidates=(*current,*prior(service))
            for reference in candidates:
                if reference.delivery is None:continue
                try:facts=inspect_state(reference.observation).to_native()
                except ValueError:continue  # Non-state receipts are not candidates.
                permitted=(facts['kind'],facts['stage']) in (
                    ('original_spot_state_write_observation_v3','emergency_wal'),
                    ('original_spot_state_write_observation_v2','terminal_wal'),
                    ('original_spot_state_write_observation_v2','recovery_terminal_wal'))
                if (not permitted or facts['state']!='RECORDED'
                        or facts['symbol']!=symbol or facts['entry_id']!=row.get('entry_id')
                        or facts['scope']!=dict(service.scope)
                        or facts['updates'].get('spot_close_acquisition_v1')!=record):continue
                proof=inspect_delivery(reference.delivery).to_native()
                persistence=proof['persistence_observation']
                if (proof['record_id']!=reference.record_id or proof['source_record']['observation']!=facts
                        or proof['source_record']['scope']!=dict(reference.context.scope)
                        or proof['source_record']['scope']!=dict(service.scope)
                        or proof['witness']['witness_kind']!='fact_commit_ack'
                        or not persistence['first_fact_commit_verified']
                        or not persistence['first_witness_commit_verified']):continue
                actual_origins,_=_origin('trading.original_spot_state_capture','_origins')
                if actual_origins is not origins or not origins_manifest.matches(actual_origins):return False
                after,_=origins(emergency=True)
                actual_caller,_=_origin(*caller_role)
                if actual_caller is not caller_binding[0] or not caller_binding[1].matches(actual_caller):return False
                actual,_=_origin('trading.original_spot_state_capture','_acquisition_capture_service')
                if before!=after or actual is not gate or not binding.matches(actual):return False
                for module,name,function,manifest in (
                        ('core.original_spot_capture_service','OriginalSpotCaptureService.receipt_references',reference_reader,reference_manifest),
                        ('trading.native_finance_receipt_producer','inspect_native_finance_receipt_delivery',inspect_delivery,delivery_manifest),
                        ('trading.original_spot_state_capture','inspect_original_spot_state_observation',inspect_state,state_manifest),
                        ('trading.original_trend_worker_capture','original_trend_residual_references',prior,prior_manifest)):
                    actual,_=_origin(module,name)
                    if actual is not function or not manifest.matches(actual):return False
                return True
            time.sleep(min(.01,max(0.,stop-time.monotonic())))
        return False
    except Exception:
        return False


def invoke_original_spot_emergency_update(function,state,symbol,updates,expected_row):
    session=_ACTIVE.get()
    if session is None or 'spot_close_acquisition_v1' not in updates:
        return function(state,symbol,updates,expected_row)
    host=_state(session)['host']
    return invoke_original_spot_state_update(host,'emergency_wal',function,state,symbol,updates,expected_row)


def invoke_original_spot_emergency_remove(function,state,symbol,fields,expected_row):
    session=_ACTIVE.get()
    if session is None:return function(state,symbol,fields,expected_row=expected_row)
    host=_state(session)['host']
    record=expected_row.get('spot_close_acquisition_v1') if type(expected_row) is dict else None
    allocation=record.get('allocation') if type(record) is dict else None
    stage='emergency_dust_remove' if type(allocation) is dict and allocation.get('operational_dust') is True else 'emergency_remove'
    return invoke_original_spot_state_remove(host,stage,function,state,symbol,fields,expected_row=expected_row)
