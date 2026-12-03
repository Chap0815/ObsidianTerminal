"""Explicit DEV SPOT/TREND pre-entry observations, without serving authority."""
from contextvars import ContextVar
from dataclasses import dataclass
import hashlib
import inspect
import math
from numbers import Real
import os
import threading
import sys
from uuid import uuid4
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import canonical,digest
from trading.native_finance_receipt_contract import _shape,_hex,_text,_scope,_clock,_integer

_CURRENT=ContextVar('original_spot_preentry_capture',default=None)
_SEAL=object();_OBSERVATIONS=WeakKeyDictionary()
_PENDING=WeakKeyDictionary()
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,serving_authorized=False)
_DOMAINS={
    'SPOT':('original_spot_preentry_v1',('score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h'),
        ('quality_score_points_0_100','confidence_ratio_0_05_1','percentage_points','rsi_points_0_100','rsi_points_0_100','rsi_points_0_100'),
        ('core.spot_bot_scan','ScanMixin._try_open_trade')),
    'TREND':('original_trend_preentry_v1',('trend_votes','realized_vol','size_multiplier'),
        ('count','simple_bar_return_std_ratio','position_size_multiplier_ratio'),('core.trend_bot','TrendBot._trend_buy_pass'))}


class OriginalSpotObservation:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('original spot observations cannot be reconstructed')
        return super().__new__(cls)
    def __copy__(self):raise TypeError('original spot observations cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('original spot observations cannot be copied')
    def __reduce__(self):raise TypeError('original spot observations cannot be serialized')


class _FeaturePending(OriginalSpotObservation):pass


@dataclass(frozen=True,slots=True)
class OriginalSpotFacts:
    canonical_bytes:bytes
    def to_native(self):
        import json
        return json.loads(self.canonical_bytes)


def inspect_original_spot_observation(handle):
    if type(handle) is not OriginalSpotObservation or handle not in _OBSERVATIONS:
        raise ValueError('registered original spot observation required')
    pid,thread,raw=_OBSERVATIONS[handle]
    if pid!=os.getpid():raise ValueError('foreign original spot observation process')
    if thread!=threading.get_ident():
        from trading.native_training_qualification import _origin
        receive,binding=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        raw=receive(__name__,handle,_OBSERVATIONS[handle])
        actual,_=_origin('trading.original_trend_worker_capture','inspect_original_trend_received_observation')
        if actual is not receive or not binding.matches(actual):raise ValueError('original closed-source receiver changed')
    return OriginalSpotFacts(raw)


def _loaded(module,qualname):
    from trading.native_training_qualification import _origin
    function,binding=_origin(module,qualname)
    return function,binding.sha256


def _sample():
    from trading.original_feature_observation import _sample as sample
    import core.clock
    return sample()[0]


def _leaf(value):
    if value is None:return None,'missing','none'
    if type(value) is bool:return value,'invalid_type','boolean'
    if isinstance(value,Real):
        try:number=float(value)
        except (ValueError,TypeError,OverflowError):return None,'invalid_type','number'
        if not math.isfinite(number):return {'nonfinite':True},'invalid_nonfinite','number'
        return number,'known_numeric','number'
    if type(value) is str:
        if len(value)>256:return None,'invalid_type','oversized_string'
        return value,'empty' if value=='' else 'invalid_type','string'
    return None,'invalid_type',('object' if type(value) is dict else 'array' if type(value) in (list,tuple) else 'unsupported')


def _number(value):
    leaf,status,_=_leaf(value)
    return leaf if status=='known_numeric' else None


def _interval(start,before):
    after=_sample()
    return dict(monotonic_before_ns=start,monotonic_after_ns=__import__('time').monotonic_ns(),
        clock_before=before,clock_after=after)


class OriginalSpotRuntimeCapture:
    def __init__(self,host,*,scope,on_feature=None,on_admission=None,on_observation=None,on_finish=None,service_owner=None):
        _scope(scope)
        if scope['bot'] not in _DOMAINS or scope['market_type']!='spot':raise ValueError('explicit SPOT/TREND scope required')
        if any(callback is not None and not callable(callback) for callback in (on_feature,on_admission,on_observation,on_finish)):
            raise ValueError('explicit observation callbacks required')
        self.host=host;self.scope=__import__('json').loads(canonical(scope))
        self.exchange=getattr(host,'ex',None);self.state=getattr(host,'state',None)
        self.callbacks=(on_feature,on_admission,on_observation);self.on_finish=on_finish
        if service_owner is not None:
            from core.original_spot_capture_service import OriginalSpotCaptureService
            if type(service_owner) is not OriginalSpotCaptureService or service_owner.host is not host or service_owner.scope != scope:
                raise ValueError('exact original upstream service owner required')
            service_owner._host()
        self._upstream_service_owner=service_owner
        self.pid=os.getpid();self.thread=threading.get_ident()
        self.counts=dict(started=0,finished=0,features=0,admissions=0,failures=0)
        if not self._matches():raise ValueError('original spot host scope mismatch')

    def _matches(self):
        return (self.pid==os.getpid() and self.thread==threading.get_ident()
            and getattr(self.host,'BOT_NAME',None)==self.scope['bot']
            and type(getattr(self.host,'simulation',None)) is bool
            and self.host.simulation==(self.scope['mode']=='SIM')
            and getattr(self.host,'ex',None) is self.exchange and getattr(self.exchange,'id',None)==self.scope['venue']
            and getattr(self.host,'state',None) is self.state and getattr(self.state,'_is_futures',None) is False
            and getattr(self.state,'_bot_name',None) in ((None,self.scope['bot']) if self.host.simulation else (self.scope['bot'],)))

    def health(self):return dict(self.counts,**_FLAGS)

    def invoke_entry(self,function,args=(),kwargs=None):
        options={} if kwargs is None else kwargs
        invocation=None
        try:
            role=_DOMAINS[self.scope['bot']][3];native,sha=_loaded(*role)
            if (not self._matches() or getattr(function,'__func__',None) is not native
                    or getattr(function,'__self__',None) is not self.host or _CURRENT.get() is not None):
                raise ValueError('exact native spot entry caller required')
            invocation=dict(capture=self,identity=uuid4().hex,function=native,manifest_sha256=sha)
        except Exception:self.counts['failures']+=1
        token=_CURRENT.set(invocation);self.counts['started']+=1
        try:
            from trading.spot_upstream_capture import original_feature_pass_data
            with original_feature_pass_data(self):
                return function(*args,**options)
        finally:
            primary=sys.exception()
            try:
                try:
                    from trading.spot_upstream_capture import discard_original_feature_computation
                    discard_original_feature_computation(self)
                except Exception:self.counts['upstream_failures']=self.counts.get('upstream_failures',0)+1
                if self.on_finish is not None:self.on_finish()
            except Exception:self.counts['failures']+=1
            except BaseException as error:
                if primary is None:raise
                primary.add_note('Spot capture callback cleanup: '+type(error).__name__)
            finally:
                _CURRENT.reset(token);self.counts['finished']+=1


def _active(host,frame):
    invocation=_CURRENT.get()
    if (type(invocation) is not dict or invocation['capture'].host is not host or not invocation['capture']._matches()
            or frame.f_code is not invocation['function'].__code__ or frame.f_globals is not invocation['function'].__globals__):
        return None
    return invocation


def begin_original_spot_features(host,*,entry_id,symbol,raw_features,producer_inputs=None):
    frame=inspect.currentframe().f_back;invocation=_active(host,frame)
    if invocation is None:return None
    try:
        _text(entry_id,64);_text(symbol,64)
        if frame.f_locals.get('entry_id')!=entry_id or symbol!=str(frame.f_locals.get('sym'))+'/USDT':
            raise ValueError('original entry generation or symbol mismatch')
        bot=invocation['capture'].scope['bot'];expected=set(_DOMAINS[bot][1])-({'score'} if bot=='SPOT' else {'size_multiplier'})
        if type(raw_features) is not dict or set(raw_features)!=expected:raise ValueError('closed original feature inputs required')
        inputs={} if producer_inputs is None else producer_inputs
        allowed={'vol_target_enabled','basket_median_vol'} if bot=='TREND' else set()
        if type(inputs) is not dict or set(inputs)-allowed:raise ValueError('closed original policy inputs required')
        policies=dict(feature_value_sha256=None,quality_sha256=None,vol_target_sha256=None)
        feature_function,policies['feature_value_sha256']=_loaded('trading.expectancy_telemetry','expectancy_feature_value')
        quality_function=None;vol_function=None
        if bot=='SPOT':
            quality_function,sha=_loaded('core.spot_bot_scan','ScanMixin._score_spot_entry_quality')
            bound_quality=getattr(host,'_score_spot_entry_quality',None)
            if getattr(bound_quality,'__func__',None) is quality_function and getattr(bound_quality,'__self__',None) is host:
                policies['quality_sha256']=sha
        else:
            vol_function,sha=_loaded('trading.vol_target','vol_target_multiplier')
            if frame.f_globals.get('vol_target_multiplier') is vol_function:policies['vol_target_sha256']=sha
        import time
        start=time.monotonic_ns();before=_sample()
        if len(_PENDING)>=256:raise ValueError('bounded pending spot observations full')
        pending=_FeaturePending(_SEAL)
        _PENDING[pending]=dict(invocation=invocation,frame_id=id(frame),entry_id=entry_id,symbol=symbol,
            raw={key:_leaf(value) for key,value in raw_features.items()},
            producer_inputs={key:(_leaf(value)[0] if key!='vol_target_enabled' else value) for key,value in inputs.items()},
            policy_loaded=policies,feature_function=feature_function,quality_function=quality_function,
            vol_function=vol_function,start=start,before=before)
        return pending
    except Exception:
        invocation['capture'].counts['failures']+=1
        return None


def _publish(invocation,facts,feature):
    validate_original_spot_observation(facts)
    if len(_OBSERVATIONS)>=2048:raise ValueError('bounded spot observation registry full')
    handle=OriginalSpotObservation(_SEAL)
    _OBSERVATIONS[handle]=(os.getpid(),threading.get_ident(),canonical(facts))
    capture=invocation['capture'];capture.counts['features' if feature else 'admissions']+=1
    for callback in (capture.callbacks[0 if feature else 1],capture.callbacks[2]):
        if callback is not None:
            try:callback(handle)
            except Exception:capture.counts['failures']+=1
    return handle


def _base(invocation,entry_id,symbol,kind,interval):
    role=_DOMAINS[invocation['capture'].scope['bot']][3]
    return dict(schema_version=1,kind=kind,observation_id=uuid4().hex,invocation_id=invocation['identity'],
        scope=dict(invocation['capture'].scope),entry_id=entry_id,symbol=symbol,direction='LONG',
        caller_loaded=dict(module=role[0],qualname=role[1],manifest_sha256=invocation['manifest_sha256']),
        observed_interval=interval,verification_flags=dict(_FLAGS))


def finish_original_spot_features(host,handle,*,features,raw_score=None,raw_size_multiplier=None):
    if handle is None:return None
    frame=inspect.currentframe().f_back;invocation=_active(host,frame)
    try:
        if type(handle) is not _FeaturePending or handle not in _PENDING:raise ValueError('genuine pending feature observation required')
        handle=_PENDING.pop(handle)
        if invocation is None or handle['invocation'] is not invocation or id(frame)!=handle['frame_id']:
            raise ValueError('original feature caller changed')
        if frame.f_locals.get('expectancy_features') is not features:raise ValueError('native feature vector identity mismatch')
        bot=invocation['capture'].scope['bot'];schema,order,units,_=_DOMAINS[bot]
        if frame.f_locals.get('expectancy_feature_value') is not handle['feature_function']:
            handle['policy_loaded']['feature_value_sha256']=None
        if bot=='SPOT':
            bound_quality=getattr(host,'_score_spot_entry_quality',None)
            if getattr(bound_quality,'__func__',None) is not handle['quality_function'] or getattr(bound_quality,'__self__',None) is not host:
                handle['policy_loaded']['quality_sha256']=None
        if bot=='TREND' and frame.f_globals.get('vol_target_multiplier') is not handle['vol_function']:
            handle['policy_loaded']['vol_target_sha256']=None
        raw=dict(handle['raw']);raw['score' if bot=='SPOT' else 'size_multiplier']=_leaf(raw_score if bot=='SPOT' else raw_size_multiplier)
        result=[]
        for name,unit in zip(order,units):
            value,status,kind=raw[name];known=handle['policy_loaded']['feature_value_sha256'] is not None
            if name=='confidence' and type(value) is str and value.strip().upper() in ('LOW','MEDIUM','HIGH'):
                status='known_category'
            elif name=='confidence':status='invalid_type' if status not in ('missing','empty') else status
            if name=='score':
                known=known and handle['policy_loaded']['quality_sha256'] is not None
                if 'score_error' in getattr(frame.f_locals.get('quality'),'reasons',()):status='native_policy_fallback'
            if name=='size_multiplier':
                known=known and handle['policy_loaded']['vol_target_sha256'] is not None
                inputs=handle['producer_inputs']
                if inputs.get('vol_target_enabled') is True and (raw['realized_vol'][1]!='known_numeric'
                        or _number(inputs.get('basket_median_vol')) is None):status='native_policy_fallback'
            result.append(dict(name=name,unit=unit,raw_status=status,raw_type=kind,raw_value=value,
                derived_scalar=_number(features.get(name)),policy_known=known))
        facts=_base(invocation,handle['entry_id'],handle['symbol'],'original_spot_feature_observation_v1',_interval(handle['start'],handle['before']))
        facts.update(feature_schema=schema,feature_order=list(order),features=result,
            policy_loaded=handle['policy_loaded'],producer_inputs=handle['producer_inputs'])
        result=_publish(invocation,facts,True)
        try:_publish_original_spot_upstream(invocation,result)
        except Exception:self_capture=invocation['capture'];self_capture.counts['upstream_failures']=self_capture.counts.get('upstream_failures',0)+1
        return result
    except Exception:
        if invocation is not None:invocation['capture'].counts['failures']+=1
        return None


def invoke_original_spot_admission(host,feature_handle,function,**kwargs):
    frame=inspect.currentframe().f_back;invocation=_active(host,frame);prepared=None
    try:
        if invocation is not None and feature_handle is not None:
            feature=inspect_original_spot_observation(feature_handle).to_native()
            native,sha=_loaded('trading.entry_admission','evaluate_entry_admission')
            if (function is not native or feature['invocation_id']!=invocation['identity']
                    or kwargs.get('exchange') is not host.ex or kwargs.get('intent_id')!=feature['entry_id']
                    or kwargs.get('features') is not frame.f_locals.get('expectancy_features')
                    or kwargs.get('symbol')!=feature['symbol'] or kwargs.get('account_type')!='spot'
                    or kwargs.get('bot_name')!=host.BOT_NAME or kwargs.get('side')!='LONG' or host.simulation):
                raise ValueError('native matching LIVE admission required')
            import time
            prepared=(feature,sha,time.monotonic_ns(),_sample())
    except Exception:
        if invocation is not None:invocation['capture'].counts['failures']+=1
    result=None;error=None
    try:
        result=function(**kwargs)
        return result
    except BaseException as caught:
        error=caught
        raise
    finally:
        if prepared is not None:
            try:
                feature,sha,start,before=prepared
                facts=_base(invocation,feature['entry_id'],feature['symbol'],'original_spot_admission_observation_v1',_interval(start,before))
                request={key:kwargs[key] for key in ('intent_id','bot_name','symbol','side','requested_notional',
                    'portfolio_mode','expectancy_mode','account_type')}
                request['features']={key:_number(value) for key,value in kwargs['features'].items()}
                response=None
                if error is None:
                    expectancy={key:getattr(result.expectancy,key) for key in ('allowed','shadow_allowed','expected_net_bps',
                        'probability_positive','model_version','reason')}
                    response=dict(allowed=result.allowed,portfolio_allowed=result.portfolio.allowed,
                        portfolio_shadow_allowed=result.portfolio.shadow_allowed,expectancy=expectancy)
                facts.update(feature_observation_id=feature['observation_id'],feature_observation_sha256=digest(feature),
                    request=request,response=response,exception_type=None if error is None else type(error).__name__,admission_loaded_sha256=sha)
                _publish(invocation,facts,False)
            except Exception:invocation['capture'].counts['failures']+=1
            except BaseException as capture_error:
                invocation['capture'].counts['failures']+=1
                if error is None:raise
                error.add_note('Spot admission capture: '+type(capture_error).__name__)


def validate_original_spot_observation(value):
    if value.get('kind')in('original_spot_public_producer_observation_v1','original_spot_upstream_observation_v1'):
        return _validate_original_spot_upstream_observation(value)
    common={'schema_version','kind','observation_id','invocation_id','scope','entry_id','symbol','direction',
        'caller_loaded','observed_interval','verification_flags'}
    feature=value.get('kind')=='original_spot_feature_observation_v1'
    extra={'feature_schema','feature_order','features','policy_loaded','producer_inputs'} if feature else {
        'feature_observation_id','feature_observation_sha256','request','response','exception_type','admission_loaded_sha256'}
    _shape(value,common|extra)
    if type(value['schema_version']) is not int or value['schema_version']!=1 or value['kind'] not in (
            'original_spot_feature_observation_v1','original_spot_admission_observation_v1'):raise ValueError('closed spot observation required')
    _scope(value['scope']);bot=value['scope']['bot']
    if bot not in _DOMAINS or value['scope']['market_type']!='spot' or value['direction']!='LONG':raise ValueError('spot domain required')
    for key in ('observation_id','invocation_id'):_hex(value[key],32)
    _text(value['entry_id'],64);_text(value['symbol'],64)
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    role=_DOMAINS[bot][3]
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=role:raise ValueError('wrong original caller domain')
    _hex(value['caller_loaded']['manifest_sha256'])
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    for key in ('monotonic_before_ns','monotonic_after_ns'):_integer(interval[key])
    if interval['monotonic_before_ns']>interval['monotonic_after_ns']:raise ValueError('reversed native feature interval')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('observation cannot grant authority')
    if feature:
        schema,order,units,_=_DOMAINS[bot]
        if value['feature_schema']!=schema or value['feature_order']!=list(order) or type(value['features']) is not list or len(value['features'])!=len(order):raise ValueError('wrong spot feature domain')
        for item,name,unit in zip(value['features'],order,units):
            _shape(item,('name','unit','raw_status','raw_type','raw_value','derived_scalar','policy_known'))
            if item['name']!=name or item['unit']!=unit or type(item['policy_known']) is not bool:raise ValueError('wrong native feature identity')
            if item['raw_status'] not in ('missing','empty','invalid_type','invalid_nonfinite','known_numeric','known_category','native_policy_fallback'):raise ValueError('unknown raw status')
            if item['derived_scalar'] is not None and _number(item['derived_scalar']) is None:raise ValueError('nonfinite native feature output')
        _shape(value['policy_loaded'],('feature_value_sha256','quality_sha256','vol_target_sha256'))
        for sha in value['policy_loaded'].values():
            if sha is not None:_hex(sha)
    else:
        if value['scope']['mode']!='LIVE':raise ValueError('SIM cannot claim LIVE admission')
        _hex(value['feature_observation_id'],32);_hex(value['feature_observation_sha256']);_hex(value['admission_loaded_sha256'])
        _shape(value['request'],('intent_id','bot_name','symbol','side','requested_notional','portfolio_mode','expectancy_mode','account_type','features'))
        if value['request']['intent_id']!=value['entry_id'] or value['request']['symbol']!=value['symbol'] or value['request']['bot_name']!=bot:raise ValueError('admission subject mismatch')
        if value['response'] is not None:
            _shape(value['response'],('allowed','portfolio_allowed','portfolio_shadow_allowed','expectancy'))
            _shape(value['response']['expectancy'],('allowed','shadow_allowed','expected_net_bps','probability_positive','model_version','reason'))
        _text(value['exception_type'],nullable=True)
    canonical(value)
    return value


def publish_original_spot_public_producer(host,root,node):
    """Seal DATA only on the original parent actor after real source transfer."""
    from trading import spot_upstream_capture as upstream
    frame=inspect.currentframe().f_back
    try:
        function,binding=__import__('trading.native_training_qualification',fromlist=['_origin'])._origin(
            'trading.spot_upstream_capture','_publish_node')
        if (frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or upstream._SCAN.get()is not root or root['host_id']!=id(host)
                or threading.get_ident()!=root['parent_thread_id']
                or not any(item is node for item in root['nodes'])):
            raise ValueError('actual original public parent/producer required')
        upstream.validate_public_node(node)
        upstream._public_interval(node['interval'])
        service=upstream._current_service(host)
        if service is None:return None
        start=__import__('time').monotonic_ns();before=_sample()
        facts=dict(schema_version=1,kind='original_spot_public_producer_observation_v1',
            observation_id=uuid4().hex,invocation_id=root['scan_id'],scope=dict(root['scope']),
            entry_id=None,symbol=node['symbol'],direction=None,
            caller_loaded=dict(module=function.__module__,qualname=function.__qualname__,manifest_sha256=binding.sha256),
            observed_interval=_interval(start,before),verification_flags=dict(_FLAGS),producer=node)
        validate_original_spot_observation(facts)
        if len(_OBSERVATIONS)>=2048:raise ValueError('bounded original observation registry full')
        handle=OriginalSpotObservation(_SEAL)
        _OBSERVATIONS[handle]=(os.getpid(),threading.get_ident(),canonical(facts))
        reference=service.retain_public_producer(handle)
        if reference is None:return None
        return dict(node_id=node['node_id'],node_sha256=node['node_sha256'],
            record_id=reference['record_id'],observation_id=facts['observation_id'],
            observation_sha256=digest(facts))
    finally:del frame


def _publish_original_spot_upstream(invocation,feature_handle):
    """Existing sealed ledger/writer, separate receipt, no Feature-v1 mutation."""
    from trading import spot_upstream_capture as upstream
    frame=inspect.currentframe().f_back
    try:
        function,sha=_loaded(__name__,'finish_original_spot_features')
        if(frame.f_code is not function.__code__ or frame.f_globals is not function.__globals__
                or _CURRENT.get()is not invocation or not invocation['capture']._matches()):
            raise ValueError('actual original feature completion required')
    finally:del frame
    feature=inspect_original_spot_observation(feature_handle).to_native()
    graph=upstream.build_feature_graph(invocation['capture'].host,feature)
    if graph is None:return None
    start=__import__('time').monotonic_ns();before=_sample()
    facts=_base(invocation,feature['entry_id'],feature['symbol'],
        'original_spot_upstream_observation_v1',_interval(start,before))
    facts.update(feature_observation_id=feature['observation_id'],feature_observation_sha256=digest(feature),
        vector_sha256=digest({item['name']:item['derived_scalar']for item in feature['features']}),upstream=graph)
    validate_original_spot_observation(facts)
    if len(_OBSERVATIONS)>=2048:raise ValueError('bounded original observation registry full')
    handle=OriginalSpotObservation(_SEAL)
    _OBSERVATIONS[handle]=(os.getpid(),threading.get_ident(),canonical(facts))
    callback=invocation['capture'].callbacks[2]
    if callback is not None:callback(handle)
    return handle


def _validate_original_spot_upstream_observation(value):
    """Closed additive families; old Feature/Admission validation is unchanged."""
    from trading import spot_upstream_capture as upstream
    common={'schema_version','kind','observation_id','invocation_id','scope','entry_id','symbol','direction',
        'caller_loaded','observed_interval','verification_flags'}
    public=value.get('kind')=='original_spot_public_producer_observation_v1'
    extra={'producer'}if public else{'feature_observation_id','feature_observation_sha256','vector_sha256','upstream'}
    _shape(value,common|extra)
    if type(value['schema_version'])is not int or value['schema_version']!=1:raise ValueError('upstream observation version required')
    _scope(value['scope'])
    if value['scope']['bot']not in _DOMAINS or value['scope']['market_type']!='spot':raise ValueError('closed upstream spot domain required')
    for key in('observation_id','invocation_id'):_hex(value[key],32)
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    _hex(value['caller_loaded']['manifest_sha256'])
    _text(value['symbol'],64,nullable=public)
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    for key in('monotonic_before_ns','monotonic_after_ns'):_integer(interval[key])
    if interval['monotonic_before_ns']>interval['monotonic_after_ns']:raise ValueError('reversed upstream publication interval')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('upstream DATA cannot grant authority')
    if public:
        if value['entry_id']is not None or value['direction']is not None:raise ValueError('public producer cannot manufacture a trade generation')
        if(value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=('trading.spot_upstream_capture','_publish_node'):
            raise ValueError('closed public producer caller required')
        upstream.validate_public_node(value['producer'])
        upstream._public_interval(value['producer']['interval'])
        if value['producer']['symbol']!=value['symbol']:raise ValueError('original producer symbol differs')
    else:
        _text(value['entry_id'],64)
        if value['direction']!='LONG':raise ValueError('closed upstream direction required')
        role=_DOMAINS[value['scope']['bot']][3]
        if(value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=role:raise ValueError('closed actual upstream caller required')
        _hex(value['feature_observation_id'],32)
        _hex(value['feature_observation_sha256']);_hex(value['vector_sha256'])
        graph=upstream.validate_upstream_graph(value['upstream'])
        if graph['bot']!=value['scope']['bot']:raise ValueError('upstream graph domain differs')
    canonical(value)
    return value
