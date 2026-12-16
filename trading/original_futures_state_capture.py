"""Explicit DEV observations of original FUTURES state transitions.

Contracts, margin and signed funding are separate original operands. A native
state/SQL ACK supplies no private paid-fee, funding, account or label authority.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import inspect
import json
import math
import os
from pathlib import Path
from queue import Empty
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary
from _thread import LockType

from trading.original_persistence_receipts import OperationContext,ReceiptQueue,canonical,digest,original_operation
from trading.original_spot_state_capture import _origins,_methods,_readonly_row,_sample,_plain,_matches

_ACTIVE=ContextVar('original_futures_state_capture',default=None)
_SEAL=object();_SESSIONS=WeakKeyDictionary();_OBSERVATIONS=WeakKeyDictionary()
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,entry_fill_verified=False,
    paid_fee_knownness_verified=False,funding_knownness_verified=False,cash_label_qualified=False,serving_authorized=False)
_ROLES={
    'entry_promotion':('core.futures_bot_scan','FuturesScanMixin._try_open_trade'),
    'partial_wal':('trading.futures_partial_exit_policy','execute_futures_partial_tp'),
    'partial_clear':('trading.futures_partial_exit_policy','execute_futures_partial_tp'),
    'recovery_wal':('core.futures_bot_exits','FuturesExitsMixin._retry_pending_partial_accounting'),
    'recovery_clear':('core.futures_bot_exits','FuturesExitsMixin._retry_pending_partial_accounting'),
    'terminal_wal':('core.futures_bot_exits','FuturesExitsMixin._execute_full_close'),
    'recovery_terminal_wal':('core.futures_bot_reconcile','FuturesReconcileMixin._record_offline_close'),
    'terminal_remove':('core.futures_bot_exits','FuturesExitsMixin._cleanup_accounted_close_state'),
}


class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('native futures state token is not data')
        return super().__new__(cls)
    def __copy__(self):raise TypeError('native futures state token cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native futures state token cannot be copied')
    def __reduce__(self):raise TypeError('native futures state token cannot be serialized')


class OriginalFuturesStateSession(_Token):pass
class OriginalFuturesStateObservation(_Token):pass


@dataclass(frozen=True,slots=True)
class OriginalFuturesStateFacts:
    canonical_bytes:bytes
    def to_native(self):return json.loads(self.canonical_bytes)


def _state(session):
    if type(session) is not OriginalFuturesStateSession or session not in _SESSIONS:
        raise ValueError('registered original futures state session required')
    value=_SESSIONS[session]
    if (value['pid'],value['thread'])!=(os.getpid(),threading.get_ident()):raise ValueError('foreign futures state actor')
    return value


def _host(value):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_journal import _identity
    host=value['host'];state=value['state'];scope=dict(value['context'].scope)
    if (host.BOT_NAME!='FUTURES' or host.state is not state or type(state) is not TradeState
            or host.ex is not value['exchange'] or host.ex.id!=scope['venue']
            or type(host.simulation) is not bool or host.simulation!=(scope['mode']=='SIM')
            or state._is_futures is not True or state._bot_name!=(None if host.simulation else 'FUTURES')
            or Path(state._db_file).absolute()!=value['path']
            or _identity(value['root'],directory=True)!=value['root_identity']
            or _identity(value['path'].parent,directory=True)!=value['parent_identity']):
        raise ValueError('original futures state host/writer/namespace changed')


@contextmanager
def original_futures_state_capture_session(host,*,context,fixture_root,finance_session=None,event_callback=None):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_journal import _identity
    if type(context) is not OperationContext or _ACTIVE.get() is not None:raise ValueError('one explicit futures state context required')
    scope=dict(context.scope)
    if scope['bot']!='FUTURES' or scope['market_type']!='swap':raise ValueError('FUTURES swap scope required')
    if type(host.state) is not TradeState or type(host.state._lock) is not LockType:raise ValueError('original futures TradeState required')
    if event_callback is not None and not callable(event_callback):raise ValueError('native observation callback required')
    root=Path(fixture_root).absolute();path=Path(host.state._db_file).absolute();workspace=Path(__file__).resolve().parents[1]
    root_identity=_identity(root,directory=True)
    if root.is_relative_to(workspace) or workspace.is_relative_to(root) or not path.is_relative_to(root):
        raise ValueError('explicit isolated DEV futures state namespace required')
    if path.exists():_identity(path,directory=False)
    origins,functions=_origins();_methods(host.state,functions)
    if context.clock is not functions['trading.original_persistence_receipts.runtime_clock_sample']:
        raise ValueError('native original futures clock required')
    if finance_session is not None:
        from trading.native_finance_capture import _state as financial_state
        native=financial_state(finance_session)
        if native['host'] is not host or canonical(native['scope'])!=canonical(scope):raise ValueError('futures state/finance sessions differ')
    if len(_SESSIONS)>=128:raise ValueError('futures state session budget')
    session=OriginalFuturesStateSession(_SEAL)
    value=dict(host=host,state=host.state,state_lock=host.state._lock,exchange=host.ex,context=context,
        root=root,path=path,root_identity=root_identity,parent_identity=_identity(path.parent,directory=True),
        origins=origins,finance_session=finance_session,event_callback=event_callback,pid=os.getpid(),
        thread=threading.get_ident(),events=[],observations=[],failures=0,overflow=False,bytes=0,closed=False)
    _host(value);_SESSIONS[session]=value;token=_ACTIVE.set(session)
    try:yield session
    finally:value['closed']=True;_ACTIVE.reset(token)


def _caller(host,stage):
    from trading.native_training_qualification import _origin
    function,manifest=_origin(*_ROLES[stage]);frame=inspect.currentframe()
    try:
        while frame is not None:
            if (frame.f_code is function.__code__ and frame.f_globals is function.__globals__
                    and frame.f_locals.get('self') is host):return manifest.sha256
            frame=frame.f_back
        return None
    finally:del frame


def _position_basis(row):
    if row is None:return None
    return dict(entry_id=row.get('entry_id'),contracts=row.get('amount'),original_contracts=row.get('original_amount'),
        contract_size=row.get('entry_contract_size'),leverage=row.get('leverage'),margin=row.get('invested_usdt'),
        entry_price=row.get('buy'),entry_time=row.get('buy_time'),position_type=row.get('position_type'),
        provisional=row.get('provisional'),entry_price_unverified=row.get('entry_price_unverified'))


def _opening_matches_guard(row, guard):
    return (type(row) is dict and row.get('buy_time') == guard.get('buy_time')
            and ('position_type' not in guard or row.get('position_type') == guard['position_type']))


def _removal_records(records, symbol, entry_id, guard):
    removal = dict(marker_record_ids=[], absence_record_ids=[], restoration_record_ids=[])
    for record in records:
        snapshot = record['facts']['snapshot']
        row = snapshot.get(symbol)
        if symbol not in snapshot:
            removal['absence_record_ids'].append(record['record_id'])
        elif (type(row) is dict and row.get('entry_id') == entry_id
                and (guard is None or _opening_matches_guard(row, guard))):
            if removal['absence_record_ids']:
                removal['restoration_record_ids'].append(record['record_id'])
            elif row.get('claim_release_pending') is True:
                removal['marker_record_ids'].append(record['record_id'])
    return removal


def validate_original_futures_state_observation(value):
    from trading.native_finance_receipt_contract import _shape,_scope,_hex,_text,_clock
    _shape(value,('kind','schema_version','observation_id','target_service','stage','state','symbol','entry_id',
        'direction','scope','operation_id','invocation_id','declared_generation','writer_id','revision_before',
        'revision_after','before','after','updates','expected_row','call_kwargs','effect_outcome','removal',
        'state_records','queue_health','loaded_origin_sha256s','caller_manifest_sha256','original_caller_verified',
        'result','error_type','monotonic_before_ns','monotonic_after_ns','capture_before','capture_after','verification_flags',
        'position_basis_before','position_basis_after'))
    if value['kind']!='original_futures_state_write_observation_v1' or type(value['schema_version']) is not int or value['schema_version']!=1:
        raise ValueError('closed original futures state observation required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES' or value['scope']['market_type']!='swap' or value['stage'] not in _ROLES:
        raise ValueError('original futures state domain mismatch')
    target=('promote_position_generation' if value['stage']=='entry_promotion' else
        'remove_with_restore_fields' if value['stage']=='terminal_remove' else 'update_many_if_current')
    if value['target_service']!=target or value['state'] not in ('RECORDED','UNCONFIRMED'):raise ValueError('invalid futures state target/status')
    if value['direction'] not in ('LONG','SHORT',None):raise ValueError('invalid futures state direction')
    for key in ('symbol','operation_id','invocation_id'):_text(value[key])
    for key in ('entry_id','declared_generation','writer_id','error_type'):
        if value[key] is not None:_text(value[key])
    for key in ('before','after','expected_row'):
        if value[key] is not None and type(value[key]) is not dict:raise ValueError('original futures row required')
    if (canonical(value['position_basis_before'])!=canonical(_position_basis(value['before']))
            or canonical(value['position_basis_after'])!=canonical(_position_basis(value['after']))):
        raise ValueError('original futures position basis projection differs')
    if type(value['updates']) is not dict or type(value['call_kwargs']) is not dict:raise ValueError('original futures operands required')
    if target=='promote_position_generation':
        kwargs=value['call_kwargs'];_shape(kwargs,('create_fields','finalize_entry','create_if_absent'))
        if (kwargs['create_fields'] is not None and type(kwargs['create_fields']) is not dict
                or type(kwargs['finalize_entry']) is not bool or type(kwargs['create_if_absent']) is not bool):raise ValueError('closed futures promotion operands required')
    elif value['call_kwargs'] or value['stage'] in ('recovery_wal', 'recovery_clear'):
        expected = value['expected_row']
        if type(expected) is not dict:raise ValueError('original futures guard needs an expected row')
        buy_time = expected.get('buy_time')
        guards = {'buy_time': buy_time} if type(buy_time) is str and buy_time else {}
        observed_fields = value['call_kwargs'].get('expected_fields')
        if type(observed_fields) is dict and 'position_type' in observed_fields:
            side = expected.get('position_type')
            if ('buy_time' not in guards or value['stage'] not in ('terminal_wal', 'recovery_terminal_wal', 'terminal_remove')
                    or side not in ('LONG', 'SHORT') or side != value['direction']):
                raise ValueError('invalid original futures opening side')
            guards['position_type'] = side
        if value['stage'] in ('recovery_wal', 'recovery_clear'):
            pending = expected.get('accounting_pending_partials')
            if type(pending) not in (dict, list) or not pending:
                raise ValueError('partial replay guard needs an existing WAL')
            partial_key = 'accounting_pending_partials'
            updates = value['updates']
            if set(updates) != {partial_key} or type(updates[partial_key]) is not list:
                raise ValueError('partial replay can only write its WAL list')
            guards[partial_key] = pending
        elif value['stage'] not in ('partial_wal', 'terminal_wal', 'recovery_terminal_wal', 'terminal_remove') or not guards:
            raise ValueError('unexpected futures guarded operation')
        if canonical(value['call_kwargs']) != canonical({'expected_fields': guards}):
            raise ValueError('unexpected futures state keyword operands')
    for key in ('revision_before','revision_after','monotonic_before_ns','monotonic_after_ns'):
        if type(value[key]) is not int or value[key]<0:raise ValueError('invalid futures state revision/time')
    if value['revision_after']<value['revision_before'] or value['monotonic_after_ns']<value['monotonic_before_ns']:
        raise ValueError('reversed futures state interval')
    _clock(value['capture_before']);_clock(value['capture_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('futures state data cannot grant authority')
    if type(value['original_caller_verified']) is not bool or type(value['result']) not in (bool,type(None)):
        raise ValueError('invalid futures state flags')
    if value['caller_manifest_sha256'] is not None:_hex(value['caller_manifest_sha256'])
    if value['original_caller_verified']!=(value['caller_manifest_sha256'] is not None):raise ValueError('futures caller binding mismatch')
    from trading.original_spot_state_capture import _ROLES as writer_roles
    if type(value['loaded_origin_sha256s']) is not dict or set(value['loaded_origin_sha256s'])!={m+'.'+n for m,n in writer_roles}:
        raise ValueError('closed original state writer origins required')
    for sha in value['loaded_origin_sha256s'].values():_hex(sha)
    records=value['state_records']
    if type(records) is not list or len(records)>32:raise ValueError('futures state record budget')
    ids=set();last=value['revision_before']
    for record in records:
        if type(record) is not dict or record.get('kind')!='state_file_write_ack':raise ValueError('original state ACK required')
        facts=record.get('facts');_text(record.get('record_id'))
        if record['record_id'] in ids:
            raise ValueError('duplicate original futures state ACK')
        ids.add(record['record_id'])
        if (type(facts) is not dict or type(facts.get('snapshot')) is not dict or type(facts.get('revision')) is not int
                or not last<facts['revision']<=value['revision_after'] or facts.get('snapshot_sha256')!=digest(facts['snapshot'])
                or record.get('writer_id')!=value['writer_id'] or canonical(record.get('scope'))!=canonical(value['scope'])
                or record.get('operation_id')!=value['operation_id'] or record.get('invocation_id')!=value['invocation_id']):
            raise ValueError('futures state ACK binding mismatch')
        last=facts['revision']
    removal=value['removal'];_shape(removal,('marker_record_ids','absence_record_ids','restoration_record_ids'))
    for refs in removal.values():
        if type(refs) is not list or any(type(ref) is not str or ref not in ids for ref in refs) or len(set(refs))!=len(refs):
            raise ValueError('invalid futures removal ACK references')
    health=value['queue_health'];_shape(health,('accepted','dropped','queued_bytes','queued','closed'))
    if type(health['closed']) is not bool or any(type(health[k]) is not int or health[k]<0 for k in ('accepted','dropped','queued_bytes','queued')):
        raise ValueError('invalid futures receipt queue health')
    effects=({'removed','restored','pending_release','no_proven_removal'} if target=='remove_with_restore_fields'
        else {'promoted','no_proven_promotion'} if target=='promote_position_generation' else {'updated','no_proven_update'})
    if value['effect_outcome'] not in effects:raise ValueError('futures state effect mismatch')
    if value['state']=='RECORDED':
        _hex(value['observation_id'],32)
        if value['result'] is not True or value['error_type'] is not None or not records or health['dropped']!=0 or value['direction'] is None or value['entry_id'] is None:
            raise ValueError('incomplete original futures state observation')
        if target=='remove_with_restore_fields' and (value['after'] is not None or not removal['absence_record_ids'] or removal['restoration_record_ids']):
            raise ValueError('original futures removal requires non-restored native absence')
        if value['stage'] != 'entry_promotion' and (
                type(value['before']) is not dict or value['before'].get('position_type') != value['direction']):
            raise ValueError('original futures opening direction differs')
        guard = value['call_kwargs'].get('expected_fields')
        if guard is not None:
            def matches_opening(row):
                return _opening_matches_guard(row, guard) and row.get('entry_id') == value['entry_id']

            if not matches_opening(value['expected_row']) or not matches_opening(value['before']):
                raise ValueError('original futures receipt has a different source opening')
            partial_key = 'accounting_pending_partials'
            guarded_partial = partial_key in guard
            if guarded_partial:
                after = value['after']
                updated = value['updates'].get(partial_key)
                if (canonical(value['before'].get(partial_key)) != canonical(guard[partial_key])
                        or type(updated) is not list or type(after) is not dict
                        or canonical(after.get(partial_key)) != canonical(updated)):
                    raise ValueError('original futures partial replay has a different WAL')
            if target == 'remove_with_restore_fields':
                expected_records = set(removal['marker_record_ids'])
                absent_records = set(removal['absence_record_ids'])
            else:
                if not matches_opening(value['after']):
                    raise ValueError('original futures WAL has a different persisted opening')
                expected_records = ids
                absent_records = set()
            for record in records:
                snapshot = record['facts']['snapshot']
                if record['record_id'] in absent_records and value['symbol'] in snapshot:
                    raise ValueError('original futures absence ACK still contains the position')
                if record['record_id'] in expected_records:
                    row = snapshot.get(value['symbol'])
                    if not matches_opening(row):
                        raise ValueError('original futures ACK has a different opening')
                    if guarded_partial and canonical(row.get(partial_key)) != canonical(updated):
                        raise ValueError('original futures partial ACK has a different WAL')
                    if target == 'remove_with_restore_fields' and row.get('claim_release_pending') is not True:
                        raise ValueError('original futures removal marker was not persisted')
        if target == 'update_many_if_current' and (
                not _matches(value['after'], value['updates'], value['entry_id'])
                or any(canonical(record['facts']['snapshot'].get(value['symbol'])) != canonical(value['after'])
                       for record in records)):
            raise ValueError('original futures ACK does not cover the written operands')
    elif value['observation_id'] is not None:raise ValueError('unconfirmed futures state cannot carry an observation ID')
    if target == 'remove_with_restore_fields':
        expected_removal = _removal_records(records, value['symbol'], value['entry_id'],
                                            value['call_kwargs'].get('expected_fields'))
        if removal != expected_removal:
            raise ValueError('original futures removal ACK sequence differs')
    elif any(removal.values()):
        raise ValueError('original futures update cannot carry removal ACKs')
    return _plain(value)


def _invoke(host,stage,function,state,symbol,updates,expected_row,*,target_service,call_kwargs,port_role=None,recovery_role=None):
    def call():
        args=(state,symbol,updates,expected_row)
        if port_role is not None:
            if port_role!='state.clear_partial_accounting':raise ValueError('unsupported futures state port')
            from trading.original_service_port_capture import invoke_original_port
            return invoke_original_port(host,port_role,function,args,{})
        if recovery_role is not None:
            if recovery_role!='service.update_many_if_current':raise ValueError('unsupported futures recovery state port')
            from trading.original_recovery_capture import observe_native_recovery_call
            return observe_native_recovery_call(recovery_role,function,args,call_kwargs)
        if target_service=='remove_with_restore_fields':
            return function(state,symbol,updates,expected_row=expected_row,**call_kwargs)
        return function(*args,**call_kwargs)
    session=_ACTIVE.get()
    if session is None:return call(),None
    value=_state(session)
    if value['host'] is not host:return call(),None
    prepared=None;result=None;primary=None;observation=None
    try:
        if stage not in _ROLES or state is not value['state']:raise ValueError('futures state stage/owner differs')
        _host(value);origins,functions=_origins();_methods(state,functions)
        if origins!=value['origins'] or function is not functions['bot_utils.trade_state.'+target_service]:raise ValueError('original futures state target changed')
        before,revision,_,_=_readonly_row(value,symbol);expected=_plain(expected_row);fields=_plain(updates)
        entry=expected.get('entry_id') if type(expected) is dict else None
        direction=(fields.get('position_type') if stage=='entry_promotion' else (before or {}).get('position_type'))
        context=value['context'];queue=ReceiptQueue(max_items=32,max_bytes=8*1024*1024)
        private=OperationContext(operation_id=context.operation_id,invocation_id=context.invocation_id,
            request_sha256=context.request_sha256,source_policy_sha256=context.source_policy_sha256,
            scope=dict(context.scope),generation=context.generation,sink=queue,clock=context.clock,producer_id=context.producer_id)
        prepared=dict(before=before,revision=revision,expected=expected,updates=fields,entry=entry,direction=direction,
            kwargs=_plain(call_kwargs),queue=queue,context=private,caller=_caller(host,stage),start=time.monotonic_ns(),clock=_sample())
    except Exception:value['failures']+=1
    try:
        if prepared is None:return call(),None
        with original_operation(prepared['context']):result=call()
    except BaseException as error:primary=error;raise
    finally:
        if prepared is not None:
            try:
                _host(value);origins,functions=_origins();_methods(state,functions)
                if origins!=value['origins']:raise ValueError('futures writer source changed during original call')
                after,_,revision,writer=_readonly_row(value,symbol);records=[]
                while True:
                    try:raw=prepared['queue'].take(timeout=0)
                    except Empty:break
                    try:records.append(json.loads(raw))
                    finally:prepared['queue'].task_done()
                health=prepared['queue'].health();prepared['queue'].close();entry=prepared['entry']
                linked=[r for r in records if r.get('kind')=='state_file_write_ack' and r.get('writer_id')==writer
                    and canonical(r.get('scope'))==canonical(dict(value['context'].scope))
                    and r.get('operation_id')==value['context'].operation_id and r.get('invocation_id')==value['context'].invocation_id
                    and type(r.get('facts',{}).get('revision')) is int and prepared['revision']<r['facts']['revision']<=revision
                    and r['facts'].get('snapshot_sha256')==digest(r['facts'].get('snapshot'))]
                removal=dict(marker_record_ids=[],absence_record_ids=[],restoration_record_ids=[])
                guard = prepared['kwargs'].get('expected_fields')
                if target_service=='remove_with_restore_fields':
                    removal = _removal_records(linked, symbol, entry, guard)
                    match=after is None and bool(removal['absence_record_ids']) and not removal['restoration_record_ids']
                    effect=('removed' if match else 'restored' if removal['restoration_record_ids'] else
                        'pending_release' if removal['marker_record_ids'] else 'no_proven_removal')
                else:
                    match=(type(after) is dict and after.get('entry_id')==entry if target_service=='promote_position_generation'
                        else _matches(after,prepared['updates'],entry))
                    linked=[r for r in linked if canonical(r['facts']['snapshot'].get(symbol))==canonical(after)]
                    effect=('promoted' if target_service=='promote_position_generation' else 'updated') if match and linked else (
                        'no_proven_promotion' if target_service=='promote_position_generation' else 'no_proven_update')
                same=(type(prepared['before']) is dict and prepared['before'].get('entry_id')==entry
                    or stage=='entry_promotion' and prepared['before'] is None)
                if guard is not None:
                    same = same and _opening_matches_guard(prepared['before'], guard)
                    if 'accounting_pending_partials' in guard:
                        same = same and canonical(prepared['before'].get('accounting_pending_partials')) == canonical(guard['accounting_pending_partials'])
                    if target_service != 'remove_with_restore_fields':
                        match = match and _opening_matches_guard(after, guard)
                recorded=(primary is None and result is True and type(entry) is str and bool(entry)
                    and prepared['direction'] in ('LONG','SHORT') and same and match and bool(linked) and health['dropped']==0)
                clock=_sample();end=time.monotonic_ns()
                event=dict(kind='original_futures_state_write_observation_v1',schema_version=1,observation_id=uuid4().hex if recorded else None,
                    target_service=target_service,stage=stage,state='RECORDED' if recorded else 'UNCONFIRMED',symbol=symbol,entry_id=entry,
                    direction=prepared['direction'],scope=dict(value['context'].scope),operation_id=value['context'].operation_id,
                    invocation_id=value['context'].invocation_id,declared_generation=value['context'].generation,writer_id=writer,
                    revision_before=prepared['revision'],revision_after=revision,before=prepared['before'],after=after,updates=prepared['updates'],
                    position_basis_before=_position_basis(prepared['before']),position_basis_after=_position_basis(after),
                    expected_row=prepared['expected'],call_kwargs=prepared['kwargs'],effect_outcome=effect,removal=removal,state_records=linked,
                    queue_health=health,loaded_origin_sha256s=dict(value['origins']),caller_manifest_sha256=prepared['caller'],
                    original_caller_verified=prepared['caller'] is not None,result=result if type(result) in (bool,type(None)) else None,
                    error_type=None if primary is None else type(primary).__name__,monotonic_before_ns=prepared['start'],
                    monotonic_after_ns=end,capture_before=prepared['clock'],capture_after=clock,verification_flags=dict(_FLAGS))
                validate_original_futures_state_observation(event);raw=canonical(event)
                if len(value['events'])>=128 or value['bytes']+len(raw)>32*1024*1024:value['overflow']=True
                else:
                    value['bytes']+=len(raw);value['events'].append(json.loads(raw))
                    if recorded:
                        if len(_OBSERVATIONS)>=512:value['overflow']=True
                        else:
                            observation=OriginalFuturesStateObservation(_SEAL)
                            _OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),raw);value['observations'].append(observation)
                            if value['event_callback'] is not None:
                                try:value['event_callback'](observation)
                                except Exception:value['failures']+=1
            except BaseException as error:
                value['failures']+=1
                if primary is not None:primary.add_note('Futures state observer: '+type(error).__name__)
                elif not isinstance(error,Exception):raise
    return result,observation


def invoke_original_futures_state_update(host,stage,function,state,symbol,updates,expected_row,*,port_role=None,recovery_role=None,expected_fields=None):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    result,_=_invoke(host,stage,function,state,symbol,updates,expected_row,target_service='update_many_if_current',call_kwargs=guards,port_role=port_role,recovery_role=recovery_role)
    return result


def invoke_original_futures_state_active_update(function,state,symbol,updates,expected_row,*,expected_fields=None):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    session=_ACTIVE.get()
    if session is None or type(updates) is not dict or 'accounting_pending_partials' not in updates:
        return function(state,symbol,updates,expected_row,**guards)
    host=_state(session)['host']
    if _caller(host,'partial_wal') is None:
        return function(state,symbol,updates,expected_row,**guards)
    return invoke_original_futures_state_update(
        host,'partial_wal',function,state,symbol,updates,expected_row,expected_fields=expected_fields,
    )


def invoke_original_futures_state_remove(host,function,state,symbol,restore_fields,*,expected_row=None,expected_fields=None):
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    result,_=_invoke(host,'terminal_remove',function,state,symbol,restore_fields,expected_row,target_service='remove_with_restore_fields',call_kwargs=guards)
    return result


def invoke_original_futures_state_replay_update(function,state,symbol,updates,expected_row,*,expected_fields=None):
    session=_ACTIVE.get()
    if session is not None and type(updates) is dict and updates.get('accounting_pending') is True:
        host=_state(session)['host']
        if _caller(host,'recovery_terminal_wal') is not None:
            return invoke_original_futures_state_update(host,'recovery_terminal_wal',function,state,symbol,updates,expected_row,
                recovery_role='service.update_many_if_current',expected_fields=expected_fields)
    from trading.original_recovery_capture import observe_native_recovery_call
    guards = {} if expected_fields is None else {'expected_fields': expected_fields}
    return observe_native_recovery_call('service.update_many_if_current',function,(state,symbol,updates,expected_row),guards)


def invoke_original_futures_state_promotion(host,function,state,symbol,updates,expected_row,*,create_fields=None,finalize_entry=False,create_if_absent=True):
    result,observation=_invoke(host,'entry_promotion',function,state,symbol,updates,expected_row,
        target_service='promote_position_generation',call_kwargs=dict(create_fields=create_fields,finalize_entry=finalize_entry,create_if_absent=create_if_absent))
    if observation is not None:
        try:
            from trading.native_training_qualification import _origin
            callback,_=_origin('trading.original_futures_runtime_capture','record_original_futures_entry_promotion')
            callback(host,observation,result=result)
        except Exception:
            session=_ACTIVE.get()
            if session is not None:_state(session)['failures']+=1
    return result


def original_futures_state_observations(session):return tuple(_state(session)['observations'])


def inspect_original_futures_state_observation(observation):
    if type(observation) is not OriginalFuturesStateObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original futures state observation required')
    pid,thread,raw=_OBSERVATIONS[observation]
    if (pid,thread)!=(os.getpid(),threading.get_ident()):raise ValueError('foreign futures state observation')
    return OriginalFuturesStateFacts(raw)


def inspect_original_futures_state_capture(session):
    value=_state(session)
    return OriginalFuturesStateFacts(canonical(dict(kind='original_futures_state_capture_v1',schema_version=1,
        scope=dict(value['context'].scope),closed=value['closed'],events=value['events'],failures=value['failures'],
        overflow=value['overflow'],observed_bytes=value['bytes'],verification_flags=dict(_FLAGS))))


def _trade_match(observation,trade,wal):
    """Match original WAL operands to the actual normalized SQL tuple."""
    from trading.native_finance_journal import TRADE_COLUMNS
    from trading.native_training_qualification import _origin
    if type(trade) is not dict:return False
    params=dict(zip(TRADE_COLUMNS,observation['actual_params']));scope=wal['scope']
    partial=trade.get('is_partial') is True
    if (params['bot_name']!=('FUTURES (SIM)' if scope['mode']=='SIM' else 'FUTURES')
            or params['symbol']!=wal['symbol'] or params['entry_id']!=wal['entry_id']
            or params['is_futures']!=1 or params['is_partial']!=(1 if partial else 0)
            or params['is_sim']!=(1 if scope['mode']=='SIM' else 0)
            or params['position_type']!=wal['direction'] or trade.get('position_type')!=wal['direction']):return False
    for key in ('buy_price','sell_price','profit_pct','profit_usdt','invested_usdt','fees_usdt','funding_paid','leverage','liquidation_price'):
        expected=trade.get(key)
        if type(expected) not in (int,float) or not math.isfinite(expected) or params[key]!=float(expected):return False
    timestamp,_=_origin('core.database','_trade_timestamp_db')
    order,_=_origin('core.database','_trade_exchange_order_id_db')
    try:
        for key in ('buy_time','sell_time'):
            if params[key]!=timestamp(trade.get(key),key)[0]:return False
        if params['exchange_order_id']!=order(trade.get('exchange_order_id')) or params['reason']!=trade.get('reason'):return False
        expected=None
        if trade.get('funding_evidence') is not None:
            from trading.funding_evidence import serialize_funding_evidence
            expected=serialize_funding_evidence(trade['funding_evidence'],bot_name='FUTURES',mode_is_sim=scope['mode']=='SIM',
                symbol=wal['symbol'],entry_id=wal['entry_id'],buy_time=params['buy_time'],sell_time=params['sell_time'],
                is_futures=True,is_partial=partial,exchange_order_id=params['exchange_order_id'],funding_paid=params['funding_paid'])
        return params['funding_evidence_json']==expected
    except (TypeError,ValueError,OverflowError):return False


def _terminal_trade(wal):
    before=wal.get('before');updates=wal.get('updates')
    if type(before) is not dict or type(updates) is not dict or updates.get('accounting_pending') is not True:return None
    trade=dict(buy_price=before.get('buy'),buy_time=before.get('buy_time'),invested_usdt=before.get('invested_usdt'),
        position_type=before.get('position_type'),leverage=before.get('leverage'),liquidation_price=before.get('liquidation_price'),is_partial=False)
    for key in ('sell_price','sell_time','profit_pct','profit_usdt','fees_usdt','funding_paid','funding_evidence','exchange_order_id','reason'):
        trade[key]=updates.get('accounting_pending_'+key)
    return trade


def _terminal_match(observation,wal):
    trade=_terminal_trade(wal)
    return trade is not None and _trade_match(observation,trade,wal)
