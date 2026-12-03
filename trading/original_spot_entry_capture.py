"""Explicit DEV observations of original spot entry results and their joins.

An original numeric result is not proof that a fallback fee was paid. State
durability is supplied separately by the original state writer observation.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import inspect
import json
import math
import os
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import OperationContext, canonical, digest
from trading.native_finance_receipt_contract import _shape, _scope, _hex, _text, _clock

_ACTIVE=ContextVar('original_spot_entry_capture',default=None)
_SEAL=object();_SESSIONS=WeakKeyDictionary();_OBSERVATIONS=WeakKeyDictionary();_PENDING=WeakKeyDictionary()
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,
    paid_fee_knownness_verified=False,serving_authorized=False)
_RESULT_KEYS=('net_amount','fill_price','gross_amount','invested_usdt','entry_fee','base_fee','basis_verified')
_ORDER_KEYS=('id','clientOrderId','symbol','side','type','status','timestamp','lastTradeTimestamp',
    'amount','filled','remaining','price','average','cost')
_NATIVE_KEYS=('symbol','orderId','clientOrderId','origClientOrderId','side','type','status',
    'origQty','qty','executedQty','cummulativeQuoteQty','cumulativeQuoteQty','price',
    'time','updateTime','transactTime','id','order','tradeId','commission','commissionAsset',
    'quoteQty','isBuyer','isMaker')


class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('native spot entry tokens are not data')
        return super().__new__(cls)
    def __copy__(self):raise TypeError('native spot entry tokens cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native spot entry tokens cannot be copied')
    def __reduce__(self):raise TypeError('native spot entry tokens cannot be serialized')


class OriginalSpotEntrySession(_Token):pass
class OriginalSpotEntryObservation(_Token):pass
class _Pending(_Token):pass


@dataclass(frozen=True,slots=True)
class OriginalSpotEntryFacts:
    canonical_bytes:bytes
    def to_native(self):return json.loads(self.canonical_bytes)


def _actor(state):
    if (state['pid'],state['thread'])!=(os.getpid(),threading.get_ident()):
        raise ValueError('foreign original spot entry actor')


def inspect_original_spot_entry_capture(session):
    if type(session) is not OriginalSpotEntrySession or session not in _SESSIONS:
        raise ValueError('genuine original spot entry session required')
    state=_SESSIONS[session];_actor(state)
    return OriginalSpotEntryFacts(canonical(dict(kind='original_spot_entry_capture_v1',schema_version=1,
        closed=state['closed'],failures=state['failures'],observations=state['observations'],
        verification_flags=_FLAGS)))


def inspect_original_spot_entry_observation(observation):
    if type(observation) is not OriginalSpotEntryObservation or observation not in _OBSERVATIONS:
        raise ValueError('genuine original spot entry observation required')
    row=_OBSERVATIONS[observation]
    pid,thread,raw=row[:3]
    if pid!=os.getpid():raise ValueError('foreign native observation process')
    if thread!=threading.get_ident() or (len(row)==5 and row[-1][2]() is not threading.current_thread()):
        from trading.native_training_qualification import _origin
        recipient,_=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        raw=recipient('trading.original_spot_entry_capture',observation,row)
    return OriginalSpotEntryFacts(raw)


def _sample():
    from trading.original_feature_observation import _sample as original
    import core.clock
    return original()[0]


def _loaded(module,name):
    from trading.native_training_qualification import _origin
    function,manifest=_origin(module,name)
    return function,manifest.sha256


def _matches(state):
    _actor(state);host=state['host'];scope=state['scope']
    return (host.ex is state['exchange'] and host.state is state['state']
        and host.BOT_NAME==scope['bot'] and type(host.simulation) is bool
        and host.simulation==(scope['mode']=='SIM') and host.ex.id==scope['venue']
        and getattr(host.state,'_is_futures',None) is False
        and getattr(host.state,'_bot_name',None)==(None if host.simulation else scope['bot']))


@contextmanager
def original_spot_entry_capture_session(host,*,context,on_observation=None,finance_session=None):
    if type(context) is not OperationContext or _ACTIVE.get() is not None:
        raise ValueError('one explicit original entry context required')
    scope=dict(context.scope);_scope(scope)
    if scope['bot'] not in ('SPOT','TREND') or scope['market_type']!='spot':raise ValueError('spot entry scope required')
    if on_observation is not None and not callable(on_observation):raise TypeError('observation callback required')
    state=dict(pid=os.getpid(),thread=threading.get_ident(),host=host,exchange=host.ex,state=host.state,
        scope=scope,context=context,callback=on_observation,closed=False,failures=0,observations=[],fills={},features={},
        finance_session=finance_session,cash_origin=None)
    try:
        make_origin,make_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_make_origin')
        origin=make_origin(host,finance_session)
        actual,actual_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_make_origin')
        if actual is not make_origin or actual_sha!=make_sha:raise ValueError('original origin issuer changed')
        state['cash_origin']=origin
    except Exception:
        # Old observation/return behavior survives; missing native origin can
        # never authorize the later explicit private cash sidecar.
        state['cash_origin']=None
    if not _matches(state):raise ValueError('original entry host scope mismatch')
    session=OriginalSpotEntrySession(_SEAL);_SESSIONS[session]=state;token=_ACTIVE.set(session)
    try:yield session
    finally:
        state['closed']=True;_ACTIVE.reset(token)
        # No original frame, order object or connection is retained.
        state['fills'].clear()
        state['features'].clear()


def _current(host):
    session=_ACTIVE.get();state=_SESSIONS.get(session)
    if state is None or state['closed'] or state['host'] is not host or not _matches(state):return None
    return state


def _runtime_invocation(state,entry_id,symbol):
    from trading import original_spot_runtime_capture as runtime
    invocation=runtime._CURRENT.get()
    if (type(invocation) is not dict or invocation['capture'].host is not state['host']
            or not invocation['capture']._matches()
            or canonical(invocation['capture'].scope)!=canonical(state['scope'])):
        raise ValueError('active original feature invocation required')
    function,manifest=_loaded(*runtime._DOMAINS[state['scope']['bot']][3])
    if invocation['function'] is not function or invocation['manifest_sha256']!=manifest:
        raise ValueError('original entry invocation source changed')
    frame=inspect.currentframe().f_back
    try:
        for _ in range(64):
            if frame is None:break
            if (frame.f_code is function.__code__ and frame.f_globals is function.__globals__
                    and frame.f_locals.get('self') is state['host']
                    and frame.f_locals.get('entry_id')==entry_id and frame.f_locals.get('sym')==symbol):
                return invocation
            frame=frame.f_back
        raise ValueError('original entry generation frame required')
    finally:del frame


def bind_original_spot_entry_feature(session,observation):
    """Bind one actual pre-entry token while its original caller is active."""
    if type(session) is not OriginalSpotEntrySession or _ACTIVE.get() is not session:
        raise ValueError('active original entry session required')
    state=_SESSIONS.get(session)
    if state is None or state['closed'] or not _matches(state):raise ValueError('original entry session changed')
    from trading.original_spot_runtime_capture import inspect_original_spot_observation
    feature=inspect_original_spot_observation(observation).to_native()
    if (feature['kind']!='original_spot_feature_observation_v1'
            or canonical(feature['scope'])!=canonical(state['scope']) or not feature['symbol'].endswith('/USDT')):
        raise ValueError('matching original pre-entry feature required')
    entry=feature['entry_id'];symbol=feature['symbol'].removesuffix('/USDT')
    if state['context'].generation not in (None,entry):raise ValueError('original feature generation differs')
    invocation=_runtime_invocation(state,entry,symbol)
    bound=time.monotonic_ns()
    if (feature['invocation_id']!=invocation['identity']
            or feature['observed_interval']['monotonic_after_ns']>bound):
        raise ValueError('original feature invocation or timing differs')
    previous=state['features'].get(entry)
    if previous is not None:
        if previous['observation'] is not observation:raise ValueError('original entry feature already bound')
        return None
    if len(state['features'])>=128:raise ValueError('bounded original entry feature registry full')
    state['features'][entry]=dict(observation=observation,raw=canonical(feature),invocation=invocation,bound=bound)
    return None


def _leaf(value):
    if value is None or type(value) is bool:return value
    if type(value) is str:return value if len(value)<=256 else {'unavailable':'oversized_string'}
    if type(value) in (int,float):return value if math.isfinite(value) else {'unavailable':'nonfinite'}
    return {'unavailable':'unsupported_type'}


def _projection(value,keys):
    return {key:_leaf(value.get(key)) for key in keys} if type(value) is dict else None


def _fee(value):return _projection(value,('cost','currency','rate'))


def _order(order):
    if order is None:return None
    if not isinstance(order,dict):raise ValueError('original order dictionary required')
    trades=order.get('trades') or []
    if type(trades) is not list or len(trades)>128:raise ValueError('bounded original trade rows required')
    projected=[]
    for row in trades:
        if type(row) is not dict:raise ValueError('original trade dictionary required')
        projected.append(dict(unified=_projection(row,('id','order','symbol','side','timestamp','price','amount','cost')),
            fee=_fee(row.get('fee')),native=_projection(row.get('info'),_NATIVE_KEYS)))
    return dict(unified=_projection(order,_ORDER_KEYS),native=_projection(order.get('info'),_NATIVE_KEYS),
        fee=_fee(order.get('fee')),trades=projected)


def begin_original_spot_entry_order(host,*,entry_id,symbol):
    state=None
    try:
        state=_current(host)
        if state is None:return None
        frame=inspect.currentframe().f_back
        function,sha=_loaded('core.spot_bot_scan','ScanMixin._place_buy_order')
        if frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__:
            raise ValueError('original spot order frame required')
        if frame.f_locals.get('self') is not host or frame.f_locals.get('entry_id')!=entry_id or frame.f_locals.get('sym')!=symbol:
            raise ValueError('original spot entry operands required')
        _text(entry_id,64);_text(symbol,64)
        if state['context'].generation not in (None,entry_id):raise ValueError('entry context generation mismatch')
        feature=state['features'].get(entry_id)
        if feature is None:return None
        invocation=_runtime_invocation(state,entry_id,symbol)
        if invocation is not feature['invocation']:raise ValueError('original feature invocation changed before buy')
        feature_facts=json.loads(feature['raw'])
        if feature_facts['symbol']!=symbol+'/USDT':raise ValueError('original feature symbol differs before buy')
        if len(_PENDING)>=256:raise ValueError('bounded entry pending registry full')
        start=time.monotonic_ns();before=_sample();pending=_Pending(_SEAL)
        _PENDING[pending]=dict(state=state,frame_id=id(frame),entry_id=entry_id,symbol=symbol,
            caller_loaded=dict(module='core.spot_bot_scan',qualname='ScanMixin._place_buy_order',manifest_sha256=sha),
            start=start,before=before,feature=feature)
        return pending
    except Exception:
        if state is not None:state['failures']+=1
        return None


def _base(state,pending,kind):
    after=_sample();end=time.monotonic_ns();context=state['context']
    return dict(schema_version=1,kind=kind,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
        feature_observation_id=pending['feature_observation_id'],
        feature_observation_sha256=pending['feature_observation_sha256'],entry_invocation_id=pending['entry_invocation_id'],
        scope=dict(state['scope']),entry_id=pending['entry_id'],symbol=pending['symbol']+'/USDT',direction='LONG',
        caller_loaded=pending['caller_loaded'],observed_interval=dict(monotonic_before_ns=pending['start'],
            monotonic_after_ns=end,clock_before=pending['before'],clock_after=after),verification_flags=dict(_FLAGS))


def _publish(state,facts):
    validate_original_spot_entry_observation(facts);raw=canonical(facts)
    if len(raw)>2*1024*1024 or len(state['observations'])>=1024:raise ValueError('entry observation budget')
    observation=OriginalSpotEntryObservation(_SEAL)
    _OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),raw,state.get('cash_origin'))
    state['observations'].append(facts)
    if state['callback'] is not None:
        try:state['callback'](observation)
        except Exception:state['failures']+=1
    return observation


def finish_original_spot_entry_order(host,pending,*,result,order,base_fee):
    state=None
    try:
        state=_current(host)
        if pending is None:return None
        if type(pending) is not _Pending or pending not in _PENDING:raise ValueError('genuine pending entry required')
        saved=_PENDING.pop(pending);frame=inspect.currentframe().f_back
        if state is None or saved['state'] is not state or saved['frame_id']!=id(frame):raise ValueError('original entry frame changed')
        native,_=_loaded('core.spot_bot_scan','ScanMixin._place_buy_order')
        if frame.f_code is not native.__code__ or frame.f_globals is not native.__globals__:raise ValueError('original entry source changed')
        if frame.f_locals.get('entry_id')!=saved['entry_id'] or frame.f_locals.get('sym')!=saved['symbol']:raise ValueError('entry generation changed')
        invocation=_runtime_invocation(state,saved['entry_id'],saved['symbol'])
        if invocation is not saved['feature']['invocation']:raise ValueError('original invocation changed during buy')
        feature=json.loads(saved['feature']['raw'])
        saved.update(feature_observation_id=feature['observation_id'],feature_observation_sha256=digest(feature),
            entry_invocation_id=feature['invocation_id'])
        if len(result)!=5:raise ValueError('original five-value buy result required')
        expected=(frame.f_locals.get('amount'),frame.f_locals.get('sim_fill_price') if host.simulation else frame.f_locals.get('fill_price'),
            frame.f_locals.get('amount') if host.simulation else frame.f_locals.get('gross_amount'),
            frame.f_locals.get('invested_usdt'),frame.f_locals.get('entry_fee'))
        if canonical(list(result))!=canonical(list(expected)):raise ValueError('original result operands changed')
        if host.simulation:
            if order is not None or base_fee is not None:raise ValueError('SIM has no private order or paid base fee')
        elif frame.f_locals.get('order') is not order or frame.f_locals.get('base_fee')!=base_fee:
            raise ValueError('original order and base fee operands changed')
        values=dict(zip(_RESULT_KEYS[:5],result));values.update(base_fee=base_fee,basis_verified=getattr(result,'basis_verified',True))
        facts=_base(state,saved,'original_spot_entry_fill_observation_v1')
        facts.update(original_order=_order(order),native_result=values)
        observation=_publish(state,facts)
        state['fills'][saved['entry_id']]=(observation,canonical(list(result)))
        return observation
    except Exception:
        if state is not None:state['failures']+=1
        return None


def record_original_spot_entry_promotion(host,observation,*,result):
    """Join only the opaque ACK delivered by its still-active original wrapper."""
    state=None
    try:
        state=_current(host)
        if state is None:return None
        start=time.monotonic_ns();before=_sample();frame=inspect.currentframe().f_back
        native,manifest=_loaded('trading.original_spot_state_capture','invoke_original_spot_state_promotion')
        if (frame.f_code is not native.__code__ or frame.f_globals is not native.__globals__
                or frame.f_locals.get('host') is not host or frame.f_locals.get('observation') is not observation
                or frame.f_locals.get('result') is not result or result is not True):
            raise ValueError('original state promotion wrapper required')
        from trading.original_spot_state_capture import inspect_original_spot_state_observation
        event=inspect_original_spot_state_observation(observation).to_native()
        if (event.get('kind')!='original_spot_state_write_observation_v2' or event.get('schema_version')!=2
                or event.get('stage')!='entry_promotion' or event.get('state')!='RECORDED'
                or event.get('target_service')!='promote_position_generation'
                or canonical(event.get('scope'))!=canonical(state['scope'])
                or event.get('invocation_id')!=state['context'].invocation_id):
            raise ValueError('matching original promotion ACK required')
        fill=state['fills'].get(event.get('entry_id'))
        if fill is None:return None
        binding=state['features'].get(event['entry_id'])
        if binding is None or _runtime_invocation(state,event['entry_id'],event['symbol']) is not binding['invocation']:
            raise ValueError('original feature invocation changed before promotion')
        fill_facts=inspect_original_spot_entry_observation(fill[0]).to_native()
        if event.get('symbol')+'/USDT'!=fill_facts['symbol']:raise ValueError('promotion symbol changed')
        updates=event.get('updates',{})
        for result_key,state_key in (('net_amount','amount'),('fill_price','buy'),
                ('invested_usdt','invested_usdt'),('entry_fee','initial_entry_fee')):
            if canonical(updates.get(state_key))!=canonical(fill_facts['native_result'][result_key]):
                raise ValueError('promotion differs from original entry result')
        pending=dict(entry_id=event['entry_id'],symbol=event['symbol'],start=start,before=before,
            feature_observation_id=fill_facts['feature_observation_id'],
            feature_observation_sha256=fill_facts['feature_observation_sha256'],entry_invocation_id=fill_facts['entry_invocation_id'],
            caller_loaded=dict(module='trading.original_spot_state_capture',
                qualname='invoke_original_spot_state_promotion',manifest_sha256=manifest))
        facts=_base(state,pending,'original_spot_entry_promotion_observation_v1')
        facts.update(fill_observation_id=fill_facts['observation_id'],fill_observation_sha256=digest(fill_facts),
            native_result=fill_facts['native_result'],actual_state_result=result,
            state_event_ref=dict(kind=event['kind'],id=event['observation_id'],sha256=digest(event),
                writer_id=event['writer_id'],revision=event['revision_after']))
        return _publish(state,facts)
    except Exception:
        if state is not None:state['failures']+=1
        return None


def validate_original_spot_entry_observation(value):
    if value.get('kind')=='original_spot_cash_read_observation_v1':
        from trading.original_spot_cash_contract import validate_original_spot_cash_read
        return validate_original_spot_cash_read(value)
    promotion=value.get('kind')=='original_spot_entry_promotion_observation_v1'
    fields={'schema_version','kind','observation_id','invocation_id','context_request_sha256','scope',
        'entry_id','symbol','direction','caller_loaded','observed_interval','verification_flags','native_result',
        'feature_observation_id','feature_observation_sha256','entry_invocation_id'}
    _shape(value,fields|({'fill_observation_id','fill_observation_sha256','actual_state_result','state_event_ref'} if promotion else {'original_order'}))
    if type(value['schema_version']) is not int or value['schema_version']!=1 or value['kind'] not in (
            'original_spot_entry_fill_observation_v1','original_spot_entry_promotion_observation_v1'):
        raise ValueError('closed original entry observation required')
    _scope(value['scope'])
    if value['scope']['bot'] not in ('SPOT','TREND') or value['scope']['market_type']!='spot' or value['direction']!='LONG':raise ValueError('spot entry domain required')
    _hex(value['observation_id'],32);_text(value['invocation_id']);_hex(value['context_request_sha256'])
    _hex(value['feature_observation_id'],32);_hex(value['feature_observation_sha256']);_hex(value['entry_invocation_id'],32)
    _text(value['entry_id'],64);_text(value['symbol'],64)
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    expected_role=(('trading.original_spot_state_capture','invoke_original_spot_state_promotion') if promotion
        else ('core.spot_bot_scan','ScanMixin._place_buy_order'))
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=expected_role:
        raise ValueError('original order caller required')
    _hex(value['caller_loaded']['manifest_sha256'])
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if any(type(interval[key]) is not int or interval[key]<0 for key in ('monotonic_before_ns','monotonic_after_ns')) or interval['monotonic_after_ns']<interval['monotonic_before_ns']:
        raise ValueError('native ordered interval required')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    _shape(value['native_result'],_RESULT_KEYS)
    for name in _RESULT_KEYS[:-1]:
        number=value['native_result'][name]
        if number is None and name=='base_fee':continue
        if type(number) not in (int,float) or not math.isfinite(number) or number<0:raise ValueError('finite original result required')
    if type(value['native_result']['basis_verified']) is not bool:raise ValueError('original basis state required')
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('entry observation cannot grant authority')
    if promotion:
        _hex(value['fill_observation_id'],32);_hex(value['fill_observation_sha256'])
        if value['actual_state_result'] is not True:raise ValueError('observed original promotion return required')
        ref=value['state_event_ref'];_shape(ref,('kind','id','sha256','writer_id','revision'))
        if ref['kind']!='original_spot_state_write_observation_v2':raise ValueError('original state event required')
        _hex(ref['id'],32);_hex(ref['sha256']);_text(ref['writer_id'])
        if type(ref['revision']) is not int or ref['revision']<1:raise ValueError('original state revision required')
    elif value['scope']['mode']=='SIM' and value['original_order'] is not None:raise ValueError('SIM has no private order')
    if not promotion and value['original_order'] is not None:
        order=value['original_order'];_shape(order,('unified','native','fee','trades'))
        _shape(order['unified'],_ORDER_KEYS)
        if order['native'] is not None:_shape(order['native'],_NATIVE_KEYS)
        if order['fee'] is not None:_shape(order['fee'],('cost','currency','rate'))
        if type(order['trades']) is not list or len(order['trades'])>128:raise ValueError('bounded original trades required')
        for trade in order['trades']:
            _shape(trade,('unified','native','fee'));_shape(trade['unified'],('id','order','symbol','side','timestamp','price','amount','cost'))
            if trade['native'] is not None:_shape(trade['native'],_NATIVE_KEYS)
            if trade['fee'] is not None:_shape(trade['fee'],('cost','currency','rate'))
        def leaf(item):
            if item is None or type(item) is bool:return
            if type(item) in (int,float) and math.isfinite(item):return
            if type(item) is str and len(item)<=256:return
            if type(item) is dict and set(item)=={'unavailable'} and item['unavailable'] in ('oversized_string','nonfinite','unsupported_type'):return
            raise ValueError('closed scalar order projection required')
        for group in (order['unified'],order['native'],order['fee']):
            if group is not None:
                for item in group.values():leaf(item)
        for trade in order['trades']:
            for group in trade.values():
                if group is not None:
                    for item in group.values():leaf(item)
    if len(canonical(value))>2*1024*1024:raise ValueError('entry observation byte budget')
    return value


def _spot_cash_original_source(host,observation):
    current=_current(host)
    if current is None or current['finance_session']is None:raise ValueError('genuine live finance session required')
    inspect_finance,_=_loaded('trading.native_finance_capture','_state')
    financial=inspect_finance(current['finance_session'])
    if financial['closed']or financial['host']is not host:raise ValueError('current actual finance actor differs')
    source=None;origin_facts=None
    for module,name in (
            ('trading.original_spot_entry_capture','inspect_original_spot_entry_observation'),
            ('trading.original_spot_state_capture','inspect_original_spot_state_observation')):
        inspector,_=_loaded(module,name)
        try:source=inspector(observation).to_native()
        except ValueError:continue
        origin_inspector,_=_loaded(module,name+'_origin')
        origin_facts=origin_inspector(observation,host=host,connection=financial['connection'],
            journal_capability=financial['capability']).to_native()
        break
    if source is None:raise ValueError('genuine original spot fill/WAL observation required')
    kind=source['kind']
    if kind=='original_spot_entry_fill_observation_v1':
        order=source['original_order']
        if type(order)is not dict:raise ValueError('original LIVE buy order missing')
        unified=order['unified'];order_id=unified.get('id');client_id=unified.get('clientOrderId')
        role,side,symbol='entry','BUY',source['symbol']
    elif kind=='original_spot_state_write_observation_v2':
        stage=source['stage']
        if stage in ('partial_wal','full_partial_wal','recovery_wal'):
            values=source['updates'].get('accounting_pending_partials')
            if type(values)is not list or not values:raise ValueError('actual original partial WAL missing')
            trade=values[-1];role='partial'
        elif stage in ('terminal_wal','recovery_terminal_wal'):
            project,_=_loaded('trading.original_spot_state_capture','_terminal_trade')
            trade=project(source);role='terminal'
        else:raise ValueError('original cash source must be a fill or accounting WAL')
        if type(trade)is not dict:raise ValueError('original native accounting operands missing')
        order_id=trade.get('exchange_order_id');client_id=None
        side,symbol='SELL',source['symbol']+'/USDT'
    else:raise ValueError('unrelated original observation cannot bind private cash')
    if type(order_id)is not str or not 0<len(order_id)<=160:raise ValueError('actual original order ID missing')
    return source,dict(role=role,side=side,symbol=symbol,order_id=order_id,client_order_id=client_id),origin_facts


def collect_original_spot_cash_read(host,source_observation,dev_authority,*,limits):
    """Called only by explicit DEV Service sidecar OUTSIDE a financial txn.

    One actual existing native collector call; repeats become NEW observations
    with their OWN capture/receipt availability, never historical settlement.
    """
    state=_current(host)
    if state is None:raise ValueError('active genuine original spot entry session required')
    try:
        from trading.native_training_qualification import _origin
        compiled={}
        authorize,authority_binding=_origin('trading.spot_cash_native_collect','inspect_dev_spot_cash_collect_authority',compiled)
        collector,collector_binding=_origin('trading.spot_cash_native_collect','collect_spot_cash_native_order',compiled)
        inspector,inspector_binding=_origin('trading.spot_cash_native_collect','inspect_spot_cash_native_read',compiled)
        source_function,source_binding=_origin('trading.original_spot_entry_capture','_spot_cash_original_source',compiled)
        source,target,source_origin=source_function(host,source_observation)
        source_ref=dict(kind=source['kind'],observation_id=source['observation_id'],sha256=digest(source))
        source_origin_sha=digest(source_origin)
        if source['scope']!=state['scope']or state['scope']['mode']!='LIVE':raise ValueError('actual LIVE source scope differs')
        if state['context'].generation is not None and state['context'].generation!=source['entry_id']:raise ValueError('sidecar generation differs')
        authority=authorize(dev_authority,host=host).to_native()
        expected=dict(state['scope'],symbol=target['symbol'])
        for name,value in expected.items():
            if authority['scope'][name]!=value:raise ValueError('collector/source/host domain differs')
        start=time.monotonic_ns();before=_sample()
        read=collector(dev_authority,order_id=target['order_id'],client_order_id=target['client_order_id'],limits=limits)
        post={}
        for name,function,binding in (
                ('inspect_dev_spot_cash_collect_authority',authorize,authority_binding),
                ('collect_spot_cash_native_order',collector,collector_binding),
                ('inspect_spot_cash_native_read',inspector,inspector_binding)):
            actual,_=_origin('trading.spot_cash_native_collect',name,post)
            if actual is not function or not binding.matches(actual):raise ValueError('native collector source changed')
        authorize(dev_authority,host=host)
        actual_source,_=_origin('trading.original_spot_entry_capture','_spot_cash_original_source',post)
        if actual_source is not source_function or not source_binding.matches(actual_source):raise ValueError('original source target changed')
        # Same registered token, actual host/state/exchange, current finance
        # capability and physical generation are checked AGAIN after the RPC.
        post_source,post_target,post_origin=source_function(host,source_observation)
        post_ref=dict(kind=post_source['kind'],observation_id=post_source['observation_id'],sha256=digest(post_source))
        if (canonical(post_source)!=canonical(source)or canonical(post_target)!=canonical(target)
                or canonical(post_ref)!=canonical(source_ref)or digest(post_origin)!=source_origin_sha):
            raise ValueError('original source token/origin changed during native read')
        actual_source,_=_origin('trading.original_spot_entry_capture','_spot_cash_original_source',{})
        if actual_source is not source_function or not source_binding.matches(actual_source):raise ValueError('original source target changed')
        native=inspector(read).to_native()
        if native['order_id']!=target['order_id']or native['scope']!=authority['scope']:raise ValueError('actual collector target differs')
        parsed=native['parsed_data']
        if parsed['data']is not None and parsed['data']['side']!=target['side']:raise ValueError('native order side contradicts original effect')
        after=_sample();end=time.monotonic_ns();context=state['context']
        facts=dict(schema_version=1,kind='original_spot_cash_read_observation_v1',observation_id=uuid4().hex,
            invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,scope=dict(state['scope']),
            entry_id=source['entry_id'],symbol=target['symbol'],direction='LONG',source_original_ref=dict(
                kind=source['kind'],observation_id=source['observation_id'],sha256=digest(source)),
            original_target=target,native_read=native,collector_loaded_manifest_sha256=collector_binding.sha256,
            source_origin_sha256=source_origin_sha,
            finance_generation_registration_sha256=source_origin['finance_generation_registration_sha256'],
            observed_interval=dict(monotonic_before_ns=start,monotonic_after_ns=end,clock_before=before,clock_after=after),
            verification_flags=dict(_FLAGS))
        # Existing _publish registry and Service callback create the ordinary
        # schema3 Fact/Witness/Delivery. No direct SQL or collector Read->ACK.
        return _publish(state,facts)
    except Exception:
        state['failures']+=1
        return None


"""Append to existing Entry issuer: private origin metadata, no new registry."""


def _spot_cash_generation(registration):
    data=dict(registration)
    data.pop('native_read_observation',None)
    return canonical(data)


def _spot_cash_make_origin(host,finance_session):
    """Retain weak actual objects at ORIGINAL issuer time; legacy may be None."""
    try:
        from weakref import ref
        from pathlib import Path
        from trading.native_training_qualification import _origin
        from trading.native_finance_capture import _ACTIVE as finance_active
        from trading.native_finance_journal import _identity
        state=host.state;exchange=host.ex
        origin=dict(host=ref(host),state=ref(state),exchange=ref(exchange),
            state_path=str(Path(state._db_file).resolve(strict=False)),
            state_parent=_identity(Path(state._db_file).parent,directory=True),
            capability=None,connection_id=None,generation=None)
        if finance_session is not None:
            inspect_session,_=_origin('trading.native_finance_capture','_state')
            financial=inspect_session(finance_session)
            if(finance_active.get()is not finance_session or financial['closed']or financial['host']is not host
                    or financial['scope']['bot']not in ('SPOT','TREND')or financial['scope']['market_type']!='spot'):
                return None
            inspect_journal,_=_origin('trading.native_finance_journal','inspect_native_finance_journal')
            registration=inspect_journal(financial['capability'],connection=financial['connection']).to_native()
            generation_function,generation_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_generation')
            generation=generation_function(registration)
            actual,actual_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_generation')
            if actual is not generation_function or actual_sha!=generation_sha:raise ValueError('original generation projection changed')
            origin.update(capability=ref(financial['capability']),connection_id=id(financial['connection']),generation=generation)
        return origin
    except Exception:
        # Preserve old observation/return semantics. Cash inspection refuses
        # missing object/generation origin; no guessed identity is substituted.
        return None


def _spot_cash_inspect_origin(origin,*,host,connection,journal_capability):
    from pathlib import Path
    from trading.native_training_qualification import _origin
    from trading.native_finance_journal import _identity
    if(type(origin)is not dict or origin['host']()is not host or origin['state']()is not host.state
            or origin['exchange']()is not host.ex or origin['capability']is None
            or origin['capability']()is not journal_capability or origin['connection_id']!=id(connection)):
        raise ValueError('original actual host/state/exchange/finance capability differs')
    path=Path(host.state._db_file).resolve(strict=False)
    if str(path)!=origin['state_path']or canonical(_identity(path.parent,directory=True))!=canonical(origin['state_parent']):
        raise ValueError('original state namespace changed')
    inspect_journal,_=_origin('trading.native_finance_journal','inspect_native_finance_journal')
    current=inspect_journal(journal_capability,connection=connection).to_native()
    generation_function,generation_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_generation')
    stable=generation_function(current)
    actual,actual_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_generation')
    if actual is not generation_function or actual_sha!=generation_sha:raise ValueError('original generation projection changed')
    if origin['generation']is None or stable!=origin['generation']:
        raise ValueError('original actual registered finance generation differs')
    return dict(kind='original_spot_source_origin_read_v1',finance_generation_registration_sha256=digest(json.loads(stable)),
        scope_binding='actual_host_state_exchange_and_registered_finance_objects',
        verification_flags=dict(_FLAGS))


def inspect_original_spot_entry_observation_origin(observation,*,host,connection,journal_capability):
    # Existing inspector enforces exact registered type plus native PID/thread.
    inspect_original_spot_entry_observation(observation)
    saved=_OBSERVATIONS[observation]
    if len(saved) not in (4,5):raise ValueError('historical observation has no object/generation origin')
    inspect_origin,origin_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_inspect_origin')
    facts=inspect_origin(saved[3],host=host,connection=connection,journal_capability=journal_capability)
    actual,actual_sha=_loaded('trading.original_spot_entry_capture','_spot_cash_inspect_origin')
    if actual is not inspect_origin or actual_sha!=origin_sha:raise ValueError('original source origin inspector changed')
    return OriginalSpotEntryFacts(canonical(facts))
