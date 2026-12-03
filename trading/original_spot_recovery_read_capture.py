"""Observe the actual SPOT/TREND recovery myTrades call, without cash authority.

No collector or extra request is run. The original reply object and primary
exception are returned to the original aggregation code unchanged.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import inspect
import json
import math
import os
import sys
import threading
import time
from types import FunctionType, MethodType, MemberDescriptorType
from uuid import uuid4
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import OperationContext, canonical, digest, runtime_clock_sample
from trading.native_finance_receipt_contract import _shape, _hex, _text, _scope, _clock

_OBJECT=object;_TYPE=type;_VARS=vars;_CONTEXTVAR=ContextVar
_ACTIVE=ContextVar('original_spot_recovery_read',default=None)
_SEAL=object();_SESSIONS=WeakKeyDictionary();_OBSERVATIONS=WeakKeyDictionary()
_FALSE=('source_authority_verified','account_truth_verified','private_fill_verified',
        'fill_allocation_verified','state_ack_verified','cash_label_qualified','serving_authorized')
_NAMES=('_Token.__new__','_Token.__reduce__','_Token.__copy__','_Token.__deepcopy__',
        'OriginalSpotRecoveryReadFacts.__init__','OriginalSpotRecoveryReadFacts.__setattr__','OriginalSpotRecoveryReadFacts.to_native','original_spot_recovery_read_session.__wrapped__','_sample','_profiles','_guard','_actor','_callers',
        '_native','_project','_finish','invoke_original_spot_recovery_fetch_my_trades',
        'inspect_original_spot_recovery_read_capture','inspect_original_spot_recovery_read_observation','validate_original_spot_recovery_read_observation')

class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if object is not _OBJECT or type is not _TYPE or vars is not _VARS:
            raise TypeError('original recovery builtin dispatch changed')
        if seal is not _SEAL:raise TypeError('original recovery tokens cannot be reconstructed')
        return _OBJECT.__new__(cls)
    def __reduce__(self):raise TypeError('original recovery tokens cannot be serialized')
    def __copy__(self):raise TypeError('original recovery tokens cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('original recovery tokens cannot be copied')

class OriginalSpotRecoveryReadSession(_Token):pass
class OriginalSpotRecoveryReadObservation(_Token):pass

class OriginalSpotRecoveryReadFacts:
    __slots__=('canonical_bytes',)
    def __init__(self,raw):
        if (object is not _OBJECT or type is not _TYPE or vars is not _VARS
                or _TYPE(_VARS(_TYPE(self)).get('canonical_bytes')) is not MemberDescriptorType):
            raise TypeError('original recovery facts descriptor changed')
        _OBJECT.__setattr__(self,'canonical_bytes',raw)
    def __setattr__(self,name,value):raise TypeError('original recovery facts are immutable')
    def to_native(self):
        if (object is not _OBJECT or type is not _TYPE or vars is not _VARS
                or _TYPE(_VARS(_TYPE(self)).get('canonical_bytes')) is not MemberDescriptorType):
            raise TypeError('original recovery facts descriptor changed')
        return json.loads(_OBJECT.__getattribute__(self,'canonical_bytes'))


def _profiles():
    from trading.native_training_qualification import _origin
    if object is not _OBJECT or type is not _TYPE or vars is not _VARS or ContextVar is not _CONTEXTVAR:
        raise ValueError('original recovery builtin dispatch changed')
    if (type(_NAMES) is not tuple or any(type(v) is not str for v in _NAMES)
            or _NAMES != ('_Token.__new__', '_Token.__reduce__', '_Token.__copy__', '_Token.__deepcopy__', 'OriginalSpotRecoveryReadFacts.__init__', 'OriginalSpotRecoveryReadFacts.__setattr__', 'OriginalSpotRecoveryReadFacts.to_native', 'original_spot_recovery_read_session.__wrapped__', '_sample', '_profiles', '_guard', '_actor', '_callers', '_native', '_project', '_finish', 'invoke_original_spot_recovery_fetch_my_trades', 'inspect_original_spot_recovery_read_capture', 'inspect_original_spot_recovery_read_observation', 'validate_original_spot_recovery_read_observation')
            or type(_FALSE) is not tuple or any(type(v) is not str for v in _FALSE)
            or _FALSE != ('source_authority_verified', 'account_truth_verified', 'private_fill_verified', 'fill_allocation_verified', 'state_ack_verified', 'cash_label_qualified', 'serving_authorized')):
        raise ValueError('closed original recovery helper and flag roster changed')
    # Reject new foreign descriptor/constructor dispatch before origin lookup.
    if (type(_Token) is not type or (_Token.__bases__[1:] or _Token.__bases__[0] is not _OBJECT)
            or type(vars(_Token).get('__new__')) is not staticmethod
            or any(name in vars(_Token) for name in ('__init__','__getattribute__','__hash__','__eq__'))):
        raise ValueError('original recovery token class changed')
    for cls in (OriginalSpotRecoveryReadSession,OriginalSpotRecoveryReadObservation):
        if (type(cls) is not type or (cls.__bases__[1:] or cls.__bases__[0] is not _Token)
                or any(name in vars(cls) for name in ('__new__','__init__','__getattribute__','__hash__','__eq__'))):
            raise ValueError('original recovery observation class changed')
    if (type(OriginalSpotRecoveryReadFacts) is not type or (OriginalSpotRecoveryReadFacts.__bases__[1:] or OriginalSpotRecoveryReadFacts.__bases__[0] is not _OBJECT)
            or '__new__' in vars(OriginalSpotRecoveryReadFacts)
            or '__getattribute__' in vars(OriginalSpotRecoveryReadFacts)
            or type(vars(OriginalSpotRecoveryReadFacts).get('canonical_bytes')) is not MemberDescriptorType):
        raise ValueError('original recovery facts class changed')
    compiled={};marks={};functions={}
    paths=[(__name__,name) for name in _NAMES]+[
        ('core.spot_bot_reconcile',name) for name in ('_aggregate_spot_sell_trades',
        '_find_spot_external_close_price','_record_spot_external_partial','_record_spot_offline_close')]+[
        ('trading.spot_cash_native_collect','_receiver'),
        ('trading.spot_cash_native_collect','_same_lease'),
        ('trading.spot_cash_native_collect','_native_bindings'),
        ('trading.native_finance_capture','_state'),
        ('trading.original_persistence_receipts','runtime_clock_sample'),
        ('trading.original_feature_observation','_sample'),
        ('bot_utils.api_budget','try_consume_api_call'),('bot_utils.api_budget','record_api_error'),
        ('bot_utils.api_budget','_durable_endpoint_policy'),('bot_utils.api_budget','_resolve_bot_name')]
    for module,name in paths:
        fn,binding=_origin(module,name,compiled)
        key=module+'.'+name;marks[key]=binding.sha256
        functions[key]=(fn,fn.__code__,fn.__globals__,fn.__defaults__,fn.__kwdefaults__,
                        None if fn.__closure__ is None else tuple(c.cell_contents for c in fn.__closure__))
    aggregate=functions['core.spot_bot_reconcile._aggregate_spot_sell_trades'][0]
    budget=functions['bot_utils.api_budget.try_consume_api_call'][0]
    if (aggregate.__globals__.get('try_consume_api_call') is not budget
            or aggregate.__globals__.get('record_api_error') is not functions['bot_utils.api_budget.record_api_error'][0]
            or budget.__globals__.get('_durable_endpoint_policy') is not functions['bot_utils.api_budget._durable_endpoint_policy'][0]
            or budget.__globals__.get('_resolve_bot_name') is not functions['bot_utils.api_budget._resolve_bot_name'][0]):
        raise ValueError('actual original recovery budget dispatch changed')
    return marks,functions


def _guard(state):
    # Check held helper bodies before their first dispatch, including same-object
    # code/default changes. Source identities are freshly recomputed afterwards.
    for key,row in state['functions'].items():
        fn,code,namespace,defaults,kwdefaults,closure=row
        module,name=key.rsplit('.',1)
        if (fn.__code__ is not code or fn.__globals__ is not namespace
                or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults
                or (None if fn.__closure__ is None else tuple(c.cell_contents for c in fn.__closure__))!=closure):
            raise ValueError('held original recovery source changed')
    native=state['functions'][__name__+'._profiles'][0]
    if _profiles is not native:raise ValueError('original recovery profile alias changed')
    marks,current=native()
    if marks!=state['profiles'] or any(current[k][0] is not row[0] for k,row in state['functions'].items()):
        raise ValueError('original recovery source or alias changed')
    if (_Token.__getattribute__ is not object.__getattribute__ or _Token.__init__ is not object.__init__
            or type(_Token) is not type or (_Token.__bases__[1:] or _Token.__bases__[0] is not _OBJECT)
            or any(type(cls) is not type or (cls.__bases__[1:] or cls.__bases__[0] is not _Token)
                or any(name in vars(cls) for name in ('__new__','__init__','__getattribute__','__hash__','__eq__'))
                for cls in (OriginalSpotRecoveryReadSession,OriginalSpotRecoveryReadObservation))):
        raise ValueError('original recovery token dispatch changed')


def _sample(state):
    return state['functions']['trading.original_feature_observation._sample'][0]()[0]


def _actor(state,host):
    if (state['closed'] or state['host'] is not host or state['exchange'] is not host.ex or state['state'] is not host.state
            or (state['pid'],state['thread'])!=(os.getpid(),threading.get_ident())
            or type(host.simulation) is not bool or host.simulation!=(state['scope']['mode']=='SIM')
            or host.BOT_NAME!=state['scope']['bot']):raise ValueError('original recovery actor changed')
    financial=state['functions']['trading.native_finance_capture._state'][0](state['finance_session'])
    if (financial['host'] is not host or financial['scope']!=state['scope']
            or financial['receipt_context'] is not state['context'] or financial['closed']
            or time.monotonic()>=financial['deadline']):
        raise ValueError('original recovery finance scope changed')


@contextmanager
def original_spot_recovery_read_session(host,*,context,finance_session,on_observation=None):
    from trading.native_training_qualification import _origin
    if _ACTIVE.get() is not None or type(context) is not OperationContext:
        raise ValueError('one original recovery observation scope required')
    scope=dict(context.scope)
    if scope['bot'] not in ('SPOT','TREND') or scope['market_type']!='spot':
        raise ValueError('original recovery is restricted to SPOT/TREND')
    if on_observation is not None and not callable(on_observation):raise ValueError('original recovery callback required')
    profile,_=_origin(__name__,'_profiles')
    if profile is not _profiles:raise ValueError('original recovery profile alias changed')
    marks,functions=profile()
    state=dict(host=host,exchange=host.ex,state=host.state,context=context,scope=scope,finance_session=finance_session,
        callback=on_observation,pid=os.getpid(),thread=threading.get_ident(),closed=False,
        profiles=marks,functions=functions,observations=[],failures=0,bytes=0,overflow=False)
    if context.clock is not functions['trading.original_persistence_receipts.runtime_clock_sample'][0]:
        raise ValueError('genuine original recovery receipt clock required')
    _guard(state);_actor(state,host)
    if len(_SESSIONS)>=128:raise ValueError('original recovery session bound exceeded')
    session=OriginalSpotRecoveryReadSession(_SEAL);_SESSIONS[session]=state
    token=_ACTIVE.set(session)
    try:yield session
    finally:
        state['closed']=True;_ACTIVE.reset(token)
        # Closed proof inspection needs source bytes, not actor/session ownership.
        state['callback']=None
        state['host']=state['exchange']=state['state']=state['finance_session']=None


def _callers(state,host,frame,pair,target,buy_time,row,reservation):
    from bot_utils.api_budget import ApiCallReservation
    expected=state['functions']['core.spot_bot_reconcile._aggregate_spot_sell_trades'][0]
    if (frame.f_code is not expected.__code__ or frame.f_globals is not expected.__globals__
            or frame.f_locals.get('bot') is not host or frame.f_locals.get('pair')!=pair
            or frame.f_locals.get('target')!=target or frame.f_locals.get('buy_time')!=buy_time
            or frame.f_locals.get('state_row') is not row or frame.f_locals.get('api_reservation') is not reservation
            or type(reservation) is not ApiCallReservation or reservation.allowed is not True
            or type(reservation.row_id) is not int or reservation.row_id<=0
            or reservation.ledger_endpoint!='spot_reconcile_close_fetch_my_trades'):raise ValueError('actual original recovery caller required')
    find=frame.f_back;fn=state['functions']['core.spot_bot_reconcile._find_spot_external_close_price'][0]
    if (find is None or find.f_code is not fn.__code__ or find.f_globals is not fn.__globals__
            or find.f_locals.get('bot') is not host or find.f_locals.get('state_row') is not row
            or find.f_locals.get('buy_time')!=buy_time or find.f_locals.get('amount')!=target
            or type(find.f_locals.get('sym')) is not str or find.f_locals.get('sym')+'/USDT'!=pair):raise ValueError('actual original recovery finder required')
    parent=find.f_back
    choices=('_record_spot_external_partial','_record_spot_offline_close')
    selected=None
    for name in choices:
        fn=state['functions']['core.spot_bot_reconcile.'+name][0]
        if parent is not None and parent.f_code is fn.__code__ and parent.f_globals is fn.__globals__:
            selected=name;break
    if (selected is None or parent.f_locals.get('bot') is not host
            or parent.f_locals.get('state_row') is not row):raise ValueError('actual original recovery recorder required')
    if (type(row) is not dict or type(row.get('entry_id')) is not str
            or row.get('buy_time')!=buy_time or pair!=parent.f_locals.get('sym')+'/USDT'
            or type(target) not in (int,float) or not math.isfinite(target) or target<=0):
        raise ValueError('original recovery generation or operands changed')
    return selected


def _native(state,host,method):
    functions=state['functions'];receiver_fn=functions['trading.spot_cash_native_collect._receiver'][0]
    receiver,lease,router=receiver_fn(host.ex)
    if type(method) is not MethodType or method.__self__ is not receiver:
        raise ValueError('actual original SDK receiver required')
    from trading.native_training_qualification import _origin
    native,binding=_origin('ccxt.'+state['scope']['venue'],state['scope']['venue']+'.fetch_my_trades')
    if method.__func__ is not native:raise ValueError('actual original SDK myTrades body required')
    profiles,_,_,_=functions['trading.spot_cash_native_collect._native_bindings'][0](receiver)
    return receiver,lease,dict(profiles,**router,sdk_fetch_my_trades=binding.sha256)


def _project(reply):
    """Closed DATA projection, not parsed fill, allocation, fee or account proof."""
    if type(reply) is not list or len(reply)>200:raise ValueError('bounded original recovery reply required')
    fields=('id','order','orderId','order_id','orderID','symbol','side','timestamp','datetime','amount','price','cost')
    result=[]
    for row in reply:
        if type(row) is not dict:raise ValueError('original recovery trade object required')
        value={}
        for key in fields:
            item=row.get(key)
            if item is not None and (type(item) not in (bool,int,float,str)
                    or type(item) is int and item.bit_length()>256
                    or type(item) is str and len(item)>256
                    or type(item) is float and not math.isfinite(item)):
                raise ValueError('bounded original recovery trade scalar required')
            value[key]=item
        fee=row.get('fee')
        if fee is None:value['fee']=None
        elif type(fee) is dict:
            value['fee']={key:fee.get(key) for key in ('cost','currency','rate')}
        else:raise ValueError('original recovery fee projection requires native object')
        info=row.get('info')
        if info is None:value['info']=None
        elif type(info) is dict:
            value['info']={key:info.get(key) for key in ('side','symbol','orderId','order_id','orderID','ordId','id','tradeId')}
        else:raise ValueError('original recovery info projection requires native object')
        for nested in ('fee','info'):
            if value[nested] is not None:
                for item in value[nested].values():
                    if item is not None and (type(item) not in (bool,int,float,str)
                            or type(item) is int and item.bit_length()>256
                            or type(item) is str and len(item)>256
                            or type(item) is float and not math.isfinite(item)):
                        raise ValueError('bounded original recovery nested scalar required')
        result.append(value)
    if len(canonical(result))>1024*1024:raise ValueError('original recovery reply projection byte bound')
    return result


def _finish(state,pending,reply,error):
    _guard(state);_actor(state,state['host'])
    receiver,lease,profiles=_native(state,state['host'],pending['method'])
    if (receiver is not pending['receiver'] or profiles!=pending['native_profiles']
            or not state['functions']['trading.spot_cash_native_collect._same_lease'][0](lease,pending['lease'])):
        raise ValueError('original recovery SDK source or receiver changed')
    context=state['context'];projected=None if error is not None else _project(reply)
    after=_sample(state);end=time.monotonic_ns()
    facts=dict(schema_version=1,kind='original_spot_recovery_read_observation_v1',observation_id=uuid4().hex,
        invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
        scope=dict(state['scope']),entry_id=pending['entry_id'],symbol=pending['pair'],
        caller=pending['caller'],caller_profiles=dict(state['profiles']),native_profiles=profiles,
        request=dict(method='fetch_my_trades',pair=pending['pair'],limit=50,
            target_amount=pending['target'],buy_time=pending['buy_time'],reservation_bound=True,
            reservation_row_id=pending['reservation_row_id'],reservation_endpoint='spot_reconcile_close_fetch_my_trades'),
        outcome=dict(status='raised' if error is not None else 'returned',
            exception_class=None if error is None else type(error).__name__),
        reply_projection=projected,reply_projection_sha256=None if error is not None else digest(projected),
        observed_interval=dict(monotonic_before_ns=pending['start'],monotonic_after_ns=end,
            clock_before=pending['before'],clock_after=after),
        verification_flags={name:False for name in _FALSE})
    validate_original_spot_recovery_read_observation(facts);raw=canonical(facts)
    if len(_OBSERVATIONS)>=512 or len(state['observations'])>=128 or state['bytes']+len(raw)>8*1024*1024:
        state['overflow']=True;return
    observation=OriginalSpotRecoveryReadObservation(_SEAL)
    proof=dict(profiles=dict(state['profiles']),functions=dict(state['functions']))
    _OBSERVATIONS[observation]=(state['pid'],state['thread'],raw,proof)
    state['observations'].append(observation);state['bytes']+=len(raw)
    if state['callback'] is not None:state['callback'](observation)


def invoke_original_spot_recovery_fetch_my_trades(host,method,*,pair,target_amount,buy_time,state_row,reservation):
    state=None;pending=None
    try:
        if object is not _OBJECT or type is not _TYPE or vars is not _VARS or ContextVar is not _CONTEXTVAR:
            raise ValueError('original recovery builtin dispatch changed')
        if _TYPE(_Token) is not _TYPE or (_Token.__bases__[1:] or _Token.__bases__[0] is not _OBJECT):
            raise ValueError('original recovery token base changed')
        for cls in (_Token,OriginalSpotRecoveryReadSession,OriginalSpotRecoveryReadObservation):
            if (_TYPE(cls) is not _TYPE or (cls is not _Token and (cls.__bases__[1:] or cls.__bases__[0] is not _Token))
                    or '__hash__' in _VARS(cls) or '__eq__' in _VARS(cls)):
                raise ValueError('original recovery token hash or equality changed')
        if _TYPE(_ACTIVE) is not _CONTEXTVAR:raise ValueError('original recovery context changed')
        session=_ACTIVE.get()
        if _TYPE(session) is OriginalSpotRecoveryReadSession:
            state=_SESSIONS.get(session)
    except Exception:
        state=None
    def checked(name,*args):
        key=__name__+'.'+name
        fn,code,namespace,defaults,kwdefaults,closure=state['functions'][key]
        if (globals().get(name) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults
                or (None if fn.__closure__ is None else tuple(c.cell_contents for c in fn.__closure__))!=closure):
            raise ValueError('original recovery held helper changed before call')
        return fn(*args)
    if state is not None:
        try:
            checked('_guard',state);checked('_actor',state,host)
            frame=inspect.currentframe()
            try:caller=checked('_callers',state,host,frame.f_back,pair,target_amount,buy_time,state_row,reservation)
            finally:del frame
            receiver,lease,profiles=checked('_native',state,host,method)
            pending=dict(method=method,entry_id=state_row['entry_id'],pair=pair,target=target_amount,
                buy_time=buy_time,caller=caller,reservation_row_id=reservation.row_id,receiver=receiver,lease=lease,native_profiles=profiles,
                start=time.monotonic_ns(),before=checked('_sample',state))
        except Exception:state['failures']+=1
    try:
        reply=method(pair,limit=50)
    except BaseException as primary:
        if pending is not None:
            try:
                checked('_guard',state);checked('_finish',state,pending,None,primary)
            except BaseException:state['failures']+=1
        raise
    if pending is not None:
        try:
            checked('_guard',state);checked('_finish',state,pending,reply,None)
        except Exception:state['failures']+=1
    return reply


def inspect_original_spot_recovery_read_capture(session):
    if object is not _OBJECT or type is not _TYPE or vars is not _VARS or ContextVar is not _CONTEXTVAR:
        raise ValueError('original recovery builtin dispatch changed')
    if _TYPE(_Token) is not _TYPE or (_Token.__bases__[1:] or _Token.__bases__[0] is not _OBJECT):
        raise ValueError('original recovery token base changed')
    for cls in (_Token,OriginalSpotRecoveryReadSession,OriginalSpotRecoveryReadObservation):
        if (_TYPE(cls) is not _TYPE or (cls is not _Token and (cls.__bases__[1:] or cls.__bases__[0] is not _Token))
                    or '__hash__' in _VARS(cls) or '__eq__' in _VARS(cls)):
            raise ValueError('original recovery token hash or equality changed')
    if type(session) is not OriginalSpotRecoveryReadSession or session not in _SESSIONS:
        raise ValueError('registered original recovery read scope required')
    state=_SESSIONS[session]
    if (state['pid'],state['thread'])!=(os.getpid(),threading.get_ident()):
        raise ValueError('foreign original recovery read scope')
    guard,code,namespace,defaults,kwdefaults,closure=state['functions'][__name__+'._guard']
    if (_guard is not guard or guard.__code__ is not code or guard.__globals__ is not namespace
            or guard.__defaults__ is not None or guard.__kwdefaults__ is not None or guard.__closure__ is not None):
        raise ValueError('original recovery inspector guard changed')
    guard(state)
    return OriginalSpotRecoveryReadFacts(canonical(dict(kind='original_spot_recovery_read_scope_DATA_v1',
        observations=len(state['observations']),failures=state['failures'],overflow=state['overflow'],
        closed=state['closed'],verification_flags={name:False for name in _FALSE})))


def inspect_original_spot_recovery_read_observation(observation):
    if object is not _OBJECT or type is not _TYPE or vars is not _VARS or ContextVar is not _CONTEXTVAR:
        raise ValueError('original recovery builtin dispatch changed')
    if _TYPE(_Token) is not _TYPE or (_Token.__bases__[1:] or _Token.__bases__[0] is not _OBJECT):
        raise ValueError('original recovery token base changed')
    for cls in (_Token,OriginalSpotRecoveryReadSession,OriginalSpotRecoveryReadObservation):
        if (_TYPE(cls) is not _TYPE or (cls is not _Token and (cls.__bases__[1:] or cls.__bases__[0] is not _Token))
                    or '__hash__' in _VARS(cls) or '__eq__' in _VARS(cls)):
            raise ValueError('original recovery token hash or equality changed')
    if type(observation) is not OriginalSpotRecoveryReadObservation or observation not in _OBSERVATIONS:
        raise ValueError('registered original recovery observation required')
    pid,thread,raw,state=_OBSERVATIONS[observation]
    if (pid,thread)!=(os.getpid(),threading.get_ident()):raise ValueError('foreign original recovery actor')
    guard,code,namespace,defaults,kwdefaults,closure=state['functions'][__name__+'._guard']
    if (_guard is not guard or guard.__code__ is not code or guard.__globals__ is not namespace
            or guard.__defaults__ is not None or guard.__kwdefaults__ is not None or guard.__closure__ is not None):
        raise ValueError('original recovery inspector guard changed')
    guard(state)
    return OriginalSpotRecoveryReadFacts(raw)


def validate_original_spot_recovery_read_observation(value):
    _shape(value,('schema_version','kind','observation_id','invocation_id','context_request_sha256','scope',
        'entry_id','symbol','caller','caller_profiles','native_profiles','request','outcome','reply_projection',
        'reply_projection_sha256','observed_interval','verification_flags'))
    if type(value['schema_version']) is not int or value['schema_version']!=1 or value['kind']!='original_spot_recovery_read_observation_v1':
        raise ValueError('closed original recovery observation required')
    _scope(value['scope'])
    if value['scope']['bot'] not in ('SPOT','TREND') or value['scope']['market_type']!='spot':raise ValueError('spot recovery domain required')
    _hex(value['observation_id'],32);_hex(value['context_request_sha256']);_text(value['invocation_id'])
    _text(value['entry_id'],64);_text(value['symbol'],64)
    if value['caller'] not in ('_record_spot_external_partial','_record_spot_offline_close'):raise ValueError('original recovery recorder required')
    for name in ('caller_profiles','native_profiles'):
        if type(value[name]) is not dict or not value[name] or len(value[name])>128:raise ValueError('bounded recovery source profiles required')
        for key,sha in value[name].items():_text(key,256);_hex(sha)
    request=value['request'];_shape(request,('method','pair','limit','target_amount','buy_time','reservation_bound','reservation_row_id','reservation_endpoint'))
    if request['method']!='fetch_my_trades' or request['pair']!=value['symbol'] or type(request['limit']) is not int or request['limit']!=50 or request['reservation_bound'] is not True:
        raise ValueError('original recovery request differs')
    _text(request['buy_time'],64)
    if (type(request['reservation_row_id']) is not int or request['reservation_row_id']<=0
            or request['reservation_endpoint']!='spot_reconcile_close_fetch_my_trades'):
        raise ValueError('original recovery reservation operand required')
    if type(request['target_amount']) not in (int,float) or not math.isfinite(request['target_amount']) or request['target_amount']<=0:raise ValueError('original recovery quantity operand required')
    outcome=value['outcome'];_shape(outcome,('status','exception_class'))
    if outcome['status']=='returned':
        if outcome['exception_class'] is not None or _project(value['reply_projection'])!=value['reply_projection'] or digest(value['reply_projection'])!=value['reply_projection_sha256']:raise ValueError('original recovery reply projection differs')
    elif outcome['status']=='raised':
        _text(outcome['exception_class'],128)
        if value['reply_projection'] is not None or value['reply_projection_sha256'] is not None:raise ValueError('raised original recovery has no reply')
    else:raise ValueError('original recovery outcome required')
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if any(type(interval[k]) is not int or interval[k]<0 for k in ('monotonic_before_ns','monotonic_after_ns')) or interval['monotonic_after_ns']<interval['monotonic_before_ns']:raise ValueError('ordered original recovery interval required')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    flags=value['verification_flags']
    _shape(flags,('source_authority_verified','account_truth_verified','private_fill_verified',
        'fill_allocation_verified','state_ack_verified','cash_label_qualified','serving_authorized'))
    if any(v is not False for v in flags.values()):raise ValueError('recovery observations cannot grant authority')
    canonical(value);return value
