"""Explicit DEV original FUTURES LONG/SHORT observations; no serving grant.

Contracts, contract size and entry margin retain their swap units. Public
funding-rate observations are never private funding-payment labels.
"""
from contextvars import ContextVar
from dataclasses import dataclass,field
import inspect
import json
import math
from numbers import Real
import os
import sys
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary,ref

from trading.original_persistence_receipts import OperationContext,canonical,digest
from trading.native_finance_receipt_contract import _shape,_scope,_hex,_text,_clock

_CURRENT=ContextVar('original_futures_runtime_capture',default=None)
_SEAL=object();_OBSERVATIONS=WeakKeyDictionary();_PENDING=WeakKeyDictionary()
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,
    paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False)
FEATURE_ORDER=('score','spread_bps','funding_rate_pct','oi_change_pct','change_pct','btc_change_pct')
FEATURE_UNITS=('quality_score_points_0_100','basis_points','percentage_points','percentage_points','percentage_points','percentage_points')
_ROLE=('core.futures_bot_scan','FuturesScanMixin._try_open_trade')
_KINDS=('original_futures_feature_observation_v1','original_futures_decision_observation_v1',
    'original_futures_entry_observation_v1','original_futures_promotion_observation_v1')


class OriginalFuturesObservation:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('original futures observation is not data')
        return super().__new__(cls)
    def __copy__(self):raise TypeError('original futures observation cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('original futures observation cannot be copied')
    def __reduce__(self):raise TypeError('original futures observation cannot be serialized')


class _Pending(OriginalFuturesObservation):pass


@dataclass(frozen=True,slots=True)
class OriginalFuturesFacts:
    canonical_bytes:bytes
    market_reference:tuple[str,str]|None=field(default=None,repr=False,compare=False)
    def to_native(self):return json.loads(self.canonical_bytes)


def inspect_original_futures_observation(value):
    if type(value) is not OriginalFuturesObservation or value not in _OBSERVATIONS:
        raise ValueError('genuine original futures observation required')
    row=_OBSERVATIONS[value]
    if len(row) not in (3,4):raise ValueError('closed original FUTURES opaque registry row required')
    pid,thread,raw=row[:3]
    if (pid,thread)!=(os.getpid(),threading.get_ident()):raise ValueError('foreign original futures actor')
    facts=json.loads(raw)
    kind=facts['kind']
    if kind in ('original_futures_public_source_observation_v1','original_futures_public_source_link_observation_v1') and len(row)!=4:
        raise ValueError('genuine original public source origin required')
    if kind=='original_futures_entry_admin_observation_v1':
        if len(row)!=4 or row[3].get('token') is None or row[3]['token']() is not value:
            raise ValueError('genuine retained original admin issuer required')
        from trading.native_training_qualification import _origin
        inspector,binding=_origin(__name__,'_admin_inspect')
        if not row[3]['bindings']['_match'](binding,inspector):raise ValueError('current admin inspector required')
        result=inspector(row[3],facts)
        if not row[3]['bindings']['_match'](binding,inspector):raise ValueError('admin inspector changed')
        return result
    if len(row)==4:
        from trading.native_training_qualification import _origin
        if kind=='original_futures_public_source_observation_v1':
            inspector,_=_origin(__name__,'_inspect_original_futures_public_origin')
            inspector(row[3],facts)
            return OriginalFuturesFacts(raw)
        if kind=='original_futures_public_source_link_observation_v1':
            inspector,_=_origin(__name__,'_inspect_original_futures_public_link_origin')
            inspector(row[3],facts)
            return OriginalFuturesFacts(raw)
        if kind=='original_futures_market_source_observation_v1':
            inspector,_=_origin(__name__,'_inspect_original_futures_market_origin')
            market_reference = facts['observation_id'], facts['phase']
            inspector(row[3],facts)
            return OriginalFuturesFacts(raw,market_reference=market_reference)
        if kind==_KINDS[2]:
            inspector,_=_origin(__name__,'_inspect_futures_entry_private_origin')
            inspector(row[3],facts)
            return OriginalFuturesFacts(raw)
        if kind=='original_futures_private_cost_read_observation_v1':
            inspector,_=_origin(__name__,'_inspect_original_futures_private_cost_origin')
            return inspector(row[3],facts)
        group,_=_origin(__name__,'_cost_group');functions,manifests=group()
        facts=functions['validate_original_futures_fragment_cost'](facts)
        functions['_cost_inspect_origin'](row[3],facts,functions)
        after,post=group()
        if post!=manifests or any(after[key] is not functions[key] for key in functions):
            raise ValueError('original cost inspection source changed')
    return OriginalFuturesFacts(raw)


def _loaded(module,name):
    from trading.native_training_qualification import _origin
    function,manifest=_origin(module,name)
    return function,manifest.sha256


def _sample():
    from trading.original_feature_observation import _sample as native
    import core.clock
    return native()[0]


def _leaf(value):
    if value is None:return None,'missing'
    if type(value) is bool:return value,'invalid_type'
    if isinstance(value,Real):
        try:number=float(value)
        except (ValueError,TypeError,OverflowError):return {'unavailable':'unsupported_number'},'invalid_type'
        if math.isfinite(number):return number,'known_numeric'
        return {'unavailable':'nonfinite'},'invalid_nonfinite'
    if type(value) is str and len(value)<=256:return value,'empty' if value=='' else 'invalid_type'
    return {'unavailable':'unsupported_type'},'invalid_type'


def _number(value):
    projected,status=_leaf(value)
    return projected if status=='known_numeric' else None


def _bound(value):
    raw=canonical(value)
    if len(raw)>2*1024*1024:raise ValueError('original futures observation byte limit')
    return json.loads(raw)


def _validate_leaf(value):
    if value is None or type(value) is bool:return
    if type(value) in (int,float) and math.isfinite(value):return
    if type(value) is str and len(value)<=256:return
    if type(value) is dict and set(value)=={'unavailable'} and value['unavailable'] in ('unsupported_number','nonfinite','unsupported_type'):return
    raise ValueError('closed original scalar projection required')


class OriginalFuturesRuntimeCapture:
    def __init__(self,host,*,context,on_feature=None,on_observation=None,on_finish=None,public_source_cache=None,public_sources_enabled=False):
        if type(context) is not OperationContext:raise ValueError('explicit original futures operation context required')
        _scope(dict(context.scope))
        if context.scope['bot']!='FUTURES' or context.scope['market_type']!='swap':raise ValueError('FUTURES swap scope required')
        if any(cb is not None and not callable(cb) for cb in (on_feature,on_observation,on_finish)):
            raise TypeError('original futures callbacks required')
        self.host=host;self.context=context;self.exchange=host.ex;self.state=host.state
        self.pid=os.getpid();self.thread=threading.get_ident();self.callbacks=(on_feature,on_observation)
        self.on_finish=on_finish;self.observations=[]
        self.entry_admin_enabled=False
        if type(public_sources_enabled) is not bool:raise ValueError('explicit public source capture flag required')
        self.public_sources_enabled=public_sources_enabled
        if public_source_cache is not None and not public_sources_enabled:raise ValueError('inactive public source cache is forbidden')
        self.public_source_cache=public_source_cache
        if public_source_cache is not None:
            from trading.native_training_qualification import _origin
            factory,binding=_origin('core.original_futures_capture_service','OriginalFuturesCaptureService._runtime_capture')
            caller=inspect.currentframe().f_back
            try:
                service=caller.f_locals.get('self');operation=caller.f_locals.get('operation')
                if (caller.f_code is not factory.__code__ or caller.f_globals is not factory.__globals__
                        or service._operation is not operation or operation.context is not context
                        or service.host is not host or service._public_source_cache is not public_source_cache
                        or public_source_cache['owner_ref']() is not service
                        or (public_source_cache['pid'],public_source_cache['thread'])!=(os.getpid(),threading.get_ident())
                        or public_source_cache['scope']!=canonical(dict(context.scope)) or not binding.matches(factory)):
                    raise ValueError('actual original FUTURES source cache owner required')
            finally:del caller
        self.counts=dict(started=0,finished=0,features=0,decisions=0,entries=0,promotions=0,failures=0)
        if not self._matches():raise ValueError('original futures host scope mismatch')
    def _matches(self):
        scope=self.context.scope
        return ((self.pid,self.thread)==(os.getpid(),threading.get_ident()) and self.host.BOT_NAME=='FUTURES'
            and type(self.host.simulation) is bool and self.host.simulation==(scope['mode']=='SIM')
            and self.host.ex is self.exchange and self.host.state is self.state and self.exchange.id==scope['venue']
            and getattr(self.state,'_is_futures',None) is True
            and getattr(self.state,'_bot_name',None)==(None if self.host.simulation else 'FUTURES'))
    def health(self):return dict(self.counts,**_FLAGS)
    def invoke_entry(self,function,args=(),kwargs=None):
        from trading.native_training_qualification import OriginalQuoteSourceDeadlineExpired, original_quote_source_deadline

        options={} if kwargs is None else kwargs;invocation=None
        deadline = options.get('deadline_monotonic') if type(options) is dict else None
        if type(deadline) not in (int, float) or not deadline < math.inf:
            deadline = None
        source_expired = False
        try:
            # Bind the entry source check before the original function runs its own deadline gate.
            with original_quote_source_deadline(deadline):
                native,manifest=_loaded(*_ROLE)
            if (_CURRENT.get() is not None or not self._matches() or getattr(function,'__func__',None) is not native
                    or getattr(function,'__self__',None) is not self.host):raise ValueError('exact original FUTURES caller required')
            invocation=dict(capture=self,identity=uuid4().hex,function=native,manifest=manifest,
                funding=None,public_funding=None,public_source_observation=None,features={},decisions={},entries={})
        except OriginalQuoteSourceDeadlineExpired:
            self.counts['failures']+=1
            source_expired = deadline is not None
        except Exception:self.counts['failures']+=1
        token=_CURRENT.set(invocation);self.counts['started']+=1
        admin_marker=vars(_ADMIN_ACTIVE)
        admin_previous=admin_marker.get('capture')
        admin_armed=invocation is not None and self.entry_admin_enabled is True and admin_previous is None
        if admin_armed:admin_marker['capture']=self
        primary=None;interruption=None
        try:
            if source_expired:
                return None
            return function(*args,**options)
        except BaseException as error:primary=error;raise
        finally:
            try:
                if self.on_finish is not None:self.on_finish()
            except Exception:self.counts['failures']+=1
            except BaseException as cleanup:
                if primary is None:interruption=cleanup
                else:
                    try:BaseException.add_note(primary,'FUTURES capture cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            try:_CURRENT.reset(token)
            except BaseException as cleanup:
                self.counts['failures']+=1
                selected=primary if primary is not None else interruption
                if selected is None:interruption=cleanup
                else:
                    try:BaseException.add_note(selected,'FUTURES capture reset: '+type(cleanup).__name__)
                    except BaseException:pass
            finally:
                if admin_armed and admin_marker.get('capture') is self:admin_marker.pop('capture',None)
                self.counts['finished']+=1
            if primary is None and interruption is not None:raise interruption


def _active(host,frame,*,walk=False):
    value=_CURRENT.get()
    if type(value) is not dict or value['capture'].host is not host or not value['capture']._matches():return None
    native=value['function']
    for _ in range(64 if walk else 1):
        if frame is None:break
        if frame.f_code is native.__code__ and frame.f_globals is native.__globals__ and frame.f_locals.get('self') is host:return value
        frame=frame.f_back
    return None


def _interval(start,before):
    after=_sample()
    return dict(monotonic_before_ns=start,monotonic_after_ns=time.monotonic_ns(),clock_before=before,clock_after=after)


def _base(value,frame,kind,interval):
    context=value['capture'].context;entry=frame.f_locals['entry_id'];symbol=frame.f_locals['symbol_full']
    if context.generation not in (None,entry):raise ValueError('original FUTURES generation differs')
    return dict(schema_version=1,kind=kind,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,entry_invocation_id=value['identity'],context_request_sha256=context.request_sha256,
        scope=dict(context.scope),entry_id=entry,symbol=symbol,direction=frame.f_locals['direction'],
        caller_loaded=dict(module=_ROLE[0],qualname=_ROLE[1],manifest_sha256=value['manifest']),
        observed_interval=interval,verification_flags=dict(_FLAGS))


def _publish(value,facts,*,native_origin=None):
    if facts.get('kind')=='original_futures_entry_admin_observation_v1':
        from trading.native_training_qualification import _origin
        issuer,binding=_origin(__name__,'finish_original_futures_entry_admin_call')
        frame=inspect.currentframe().f_back
        try:
            if (frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
                    or frame.f_locals.get('origin') is not native_origin or frame.f_locals.get('value') is not value
                    or native_origin is None or native_origin.get('token') is not None or not native_origin['bindings']['_match'](binding,issuer)):
                raise ValueError('actual one-shot original admin issuer required')
            inspector,held=_origin(__name__,'_admin_inspect')
            if not native_origin['bindings']['_match'](held,inspector):raise ValueError('current admin publisher checker required')
            inspector(native_origin,facts)
            if not native_origin['bindings']['_match'](held,inspector):raise ValueError('admin publisher checker changed')
        finally:del frame
    elif facts.get('kind') in ('original_futures_public_source_observation_v1','original_futures_public_source_link_observation_v1'):
        if type(native_origin) is not dict or 'functions' not in native_origin:
            raise ValueError('genuine original public source issuer origin required')
        from trading.native_training_qualification import _origin
        name='_record_original_futures_public_source' if facts['kind']=='original_futures_public_source_observation_v1' else '_link_original_futures_public_source'
        issuer,binding=_origin(__name__,name)
        frame=inspect.currentframe().f_back
        try:
            if frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__ or not binding.matches(issuer):
                raise ValueError('actual original public source issuer required before function consumption')
            inspector,_=_origin(__name__,'_inspect_original_futures_public_origin' if facts['kind']=='original_futures_public_source_observation_v1' else '_inspect_original_futures_public_link_origin')
            inspector(native_origin,facts)
        finally:del frame
        native_origin['functions']['runtime.validate_original_futures_public_source' if facts['kind']=='original_futures_public_source_observation_v1' else 'runtime.validate_original_futures_public_source_link'](facts)
    else:validate_original_futures_observation(facts)
    capture=value['capture']
    if len(capture.observations)>=1024 or len(_OBSERVATIONS)>=2048:raise ValueError('bounded FUTURES observation registry full')
    token=OriginalFuturesObservation(_SEAL)
    row=(os.getpid(),threading.get_ident(),canonical(facts))
    if native_origin is not None and facts['kind'] in ('original_futures_public_source_observation_v1','original_futures_public_source_link_observation_v1'):
        from trading.native_training_qualification import _origin
        name='_record_original_futures_public_source' if facts['kind']=='original_futures_public_source_observation_v1' else '_link_original_futures_public_source'
        issuer,binding=_origin(__name__,name)
        frame=inspect.currentframe().f_back
        try:
            if frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__ or not binding.matches(issuer):
                raise ValueError('actual original FUTURES public source emitter required')
            native_origin['functions']['runtime._inspect_original_futures_public_origin' if facts['kind']=='original_futures_public_source_observation_v1' else 'runtime._inspect_original_futures_public_link_origin'](native_origin,facts)
        finally:del frame
        row=row+(native_origin,)
    elif native_origin is not None and facts['kind']=='original_futures_entry_admin_observation_v1':
        native_origin['token']=ref(token)
        row=row+(native_origin,)
    elif native_origin is not None:
        from trading.native_training_qualification import _origin
        issuer,binding=_origin(__name__,'record_original_futures_entry')
        frame=inspect.currentframe().f_back
        try:
            if (frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
                    or facts['kind']!=_KINDS[2] or native_origin.get('kind')!='native_futures_entry_origin_v1'
                    or native_origin.get('entry_token') is not None):
                raise ValueError('fresh original Entry issuer required')
            native_origin['entry_facts_sha256']=digest(facts);native_origin['entry_token']=ref(token)
            _inspect_futures_entry_private_origin(native_origin,facts)
            if not binding.matches(issuer):raise ValueError('original Entry issuer changed')
        finally:del frame
        row=row+(native_origin,)
    _OBSERVATIONS[token]=row
    capture.observations.append(token)
    field='admin' if facts['kind']=='original_futures_entry_admin_observation_v1' else 'public_sources' if facts['kind'] in ('original_futures_public_source_observation_v1','original_futures_public_source_link_observation_v1') else ('features','decisions','entries','promotions')[_KINDS.index(facts['kind'])]
    capture.counts[field]=capture.counts.get(field,0)+1
    for callback in ((capture.callbacks[0],capture.callbacks[1]) if facts['kind']==_KINDS[0] else (capture.callbacks[1],)):
        if callback is not None:
            try:callback(token)
            except Exception:capture.counts['failures']+=1
    return token


def invoke_original_futures_funding(host,function,*args,**kwargs):
    """Observe this real helper return frame; no second public/private RPC."""
    frame=inspect.currentframe().f_back;value=_active(host,frame);prepared=None
    try:
        if value is not None:
            native,manifest=_loaded('bot_utils.futures_funding','get_funding_info')
            if function is not native or len(args)!=2 or args[0] is not host.ex or args[1]!=frame.f_locals['symbol_full']:
                raise ValueError('original funding helper/operands required')
            prepared=(native,manifest,time.monotonic_ns(),_sample())
    except Exception:
        if value is not None:value['capture'].counts['failures']+=1
    if prepared is None:return function(*args,**kwargs)
    native,manifest,start,before=prepared;previous=sys.getprofile();captured=[]
    if previous is not None and not callable(previous):
        # C profilers own a native callback, not a Python-callable delegate.
        # Preserve that profiler and run the original helper exactly once.
        value['capture'].counts['failures']+=1
        return function(*args,**kwargs)
    holder=dict(active=True,capture_ref=ref(value['capture']),invocation_id=value['identity'],symbol=args[1])
    def observe(callee,event,arg):
        if previous is not None:previous(callee,event,arg)
        if not holder.get('active') or captured:return
        if event=='return' and callee.f_code is native.__code__ and callee.f_globals is native.__globals__:
            current=_CURRENT.get();actor=holder['capture_ref']()
            if (actor is None or type(current) is not dict or current.get('identity')!=holder['invocation_id']
                    or current.get('capture') is not actor or callee.f_locals.get('ex') is not actor.exchange
                    or callee.f_locals.get('symbol_full')!=holder['symbol']):return
            try:
                locals_=callee.f_locals
                funding=locals_.get('funding');oi=locals_.get('oi');closest=locals_.get('closest')
                captured.append(dict(funding_rate_raw=_leaf(funding.get('fundingRate') if type(funding) is dict else None)[0],
                    parsed_rate=_number(locals_.get('parsed_rate')),returned_rate_pct=_number(locals_.get('rate')),
                    oi_value_raw=_leaf(oi.get('openInterestValue') if type(oi) is dict else None)[0],
                    oi_change_pct=_number(locals_.get('oi_change')),
                    oi_baseline=None if type(closest) not in (tuple,list) or len(closest)!=2 else [_number(item) for item in closest],
                    producer_monotonic=_number(locals_.get('now'))))
            except Exception:actor.counts['failures']+=1
    def restore(primary):
        # A pre-existing profiler may intentionally replace/disable itself.
        # Never overwrite a replacement that this observer does not own.
        if sys.getprofile() is not observe:return True
        try:sys.setprofile(previous);return True
        except Exception as cleanup:
            value['capture'].counts['failures']+=1
            if primary is not None:
                try:BaseException.add_note(primary,'FUTURES profile restoration: '+type(cleanup).__name__)
                except BaseException:pass
            return False
        except BaseException as cleanup:
            value['capture'].counts['failures']+=1
            if primary is None:raise
            try:BaseException.add_note(primary,'FUTURES profile restoration: '+type(cleanup).__name__)
            except BaseException:pass
            return False
    try:sys.setprofile(observe)
    except Exception:
        value['capture'].counts['failures']+=1
        try:restore(None)
        finally:holder.clear();captured.clear()
        return function(*args,**kwargs)
    public=None;public_close=None;public_emit=None;own_primary=None;completed=False;interruption=None
    try:
        if value['capture'].public_sources_enabled:
            try:
                from trading.native_training_qualification import _origin
                begin,begin_binding=_origin('trading.original_futures_public_capture','_begin_original_futures_public_source')
                public_close,close_binding=_origin('trading.original_futures_public_capture','_close_original_futures_public_source')
                public=begin(value,native,args[1])
                public_emit=public['functions']['runtime._record_original_futures_public_source']
            except Exception:
                value['capture'].counts['failures']+=1
                cache=value['capture'].public_source_cache
                owner=None if cache is None else cache['owner_ref']()
                if owner is not None and owner._operation is not None and owner._operation.feature_capture is value['capture']:
                    owner._failures+=1
        result=function(*args,**kwargs);completed=True
        return result
    except BaseException as error:
        own_primary=error
        raise
    finally:
        try:
            if public is not None:
                try:value['public_funding']=public_close(public,own_primary)
                except Exception:value['capture'].counts['failures']+=1
                except BaseException as cleanup:
                    if own_primary is None:interruption=cleanup
                    else:
                        try:BaseException.add_note(own_primary,'FUTURES public capture cleanup: '+type(cleanup).__name__)
                        except BaseException:pass
            primary=own_primary if own_primary is not None else interruption
            restored=False
            try:restored=restore(primary)
            except BaseException as cleanup:
                if primary is None:interruption=cleanup
                else:
                    try:BaseException.add_note(primary,'FUTURES outer profile cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            try:
                if restored and len(captured)==1:value['funding']=dict(loaded_manifest_sha256=manifest,
                    observed_interval=_interval(start,before),inputs=captured[0])
                if completed and own_primary is None and interruption is None and value['public_funding'] is not None:
                    public_emit(value,frame)
            except Exception:value['capture'].counts['failures']+=1
            except BaseException as cleanup:
                primary=own_primary if own_primary is not None else interruption
                if primary is None:interruption=cleanup
                else:
                    try:BaseException.add_note(primary,'FUTURES funding observation: '+type(cleanup).__name__)
                    except BaseException:pass
        finally:
            holder.clear();captured.clear()
        if own_primary is None and interruption is not None:raise interruption

def begin_original_futures_features(host,*,entry_id,symbol,direction,raw_features):
    frame=inspect.currentframe().f_back;value=_active(host,frame)
    if value is None:return None
    try:
        if (frame.f_locals.get('entry_id')!=entry_id or frame.f_locals.get('symbol_full')!=symbol
                or frame.f_locals.get('direction')!=direction or type(raw_features) is not dict
                or set(raw_features)!=set(FEATURE_ORDER)-{'score'}):raise ValueError('original Raw6 operands required')
        policies={};targets={}
        for module,name in (('trading.entry_quality','score_futures_entry'),('trading.expectancy_telemetry','expectancy_feature_value'),
                ('trading.expectancy_telemetry','expectancy_feature_bps')):
            native,sha=_loaded(module,name);targets[name]=native
            actual=frame.f_globals.get(name) if name=='score_futures_entry' else native
            policies[name]=sha if actual is native else None
        start=time.monotonic_ns();before=_sample();pending=_Pending(_SEAL)
        _PENDING[pending]=dict(invocation=value,frame_id=id(frame),raw={key:_leaf(item) for key,item in raw_features.items()},
            start=start,before=before,policies=policies,targets=targets)
        return pending
    except Exception:value['capture'].counts['failures']+=1;return None


def finish_original_futures_features(host,pending,*,features,raw_score):
    frame=inspect.currentframe().f_back;value=_active(host,frame)
    try:
        if pending is None:return None
        if type(pending) is not _Pending or pending not in _PENDING:raise ValueError('genuine original futures pending required')
        saved=_PENDING.pop(pending)
        if value is None or saved['invocation'] is not value or saved['frame_id']!=id(frame) or frame.f_locals.get('expectancy_features') is not features:
            raise ValueError('original Raw6 frame/vector changed')
        raw=dict(saved['raw']);raw['score']=_leaf(raw_score)
        policies=dict(saved['policies'])
        for name,native in saved['targets'].items():
            actual=frame.f_locals.get(name,frame.f_globals.get(name))
            if actual is not native:policies[name]=None
        rows=[]
        funding=value['funding']
        for name,unit in zip(FEATURE_ORDER,FEATURE_UNITS):
            operand,status=raw[name];known=all(item is not None for item in policies.values())
            if name=='funding_rate_pct' and (funding is None or funding['inputs']['parsed_rate'] is None):status='native_policy_fallback'
            if name=='oi_change_pct' and (funding is None or funding['inputs']['oi_change_pct'] is None):status='native_policy_fallback'
            if name=='score' and 'score_error' in getattr(frame.f_locals.get('quality'),'reasons',()):status='native_policy_fallback'
            rows.append(dict(name=name,unit=unit,raw_value=operand,raw_status=status,derived_scalar=_number(features.get(name)),
                policy_known=known,known=known and status=='known_numeric'))
        facts=_base(value,frame,_KINDS[0],_interval(saved['start'],saved['before']))
        facts.update(feature_schema='original_futures_preentry_v1',feature_order=list(FEATURE_ORDER),features=rows,
            policy_loaded=policies,funding_producer=funding)
        token=_publish(value,facts);value['features'][facts['entry_id']]=token
        try:
            source=value.get('public_funding')
            if source is not None:source['functions']['runtime._link_original_futures_public_source'](value,frame,token)
        except Exception:value['capture'].counts['failures']+=1
        if getattr(value['capture'],'market_sources_enabled',False)is True:
            try:
                from trading.original_futures_market_capture import link_original_futures_market_features
                link_original_futures_market_features(value,frame,token)
            except Exception:value['capture'].counts['failures']+=1
        return token
    except Exception:
        if value is not None:value['capture'].counts['failures']+=1
        return None


def invoke_original_futures_expectancy(host,feature_token,function,**kwargs):
    frame=inspect.currentframe().f_back;value=_active(host,frame);prepared=None
    try:
        if value is not None and feature_token is not None:
            feature=inspect_original_futures_observation(feature_token).to_native()
            native,manifest=_loaded('trading.expectancy_runtime','evaluate_runtime_expectancy')
            if (function is not native or kwargs.get('features') is not frame.f_locals.get('expectancy_features')
                    or feature['entry_id']!=frame.f_locals.get('entry_id') or feature['entry_invocation_id']!=value['identity']
                    or feature['symbol']!=frame.f_locals.get('symbol_full') or feature['direction']!=frame.f_locals.get('direction')):
                raise ValueError('native FUTURES expectancy target/vector required')
            prepared=(feature,manifest,time.monotonic_ns(),_sample())
    except Exception:
        if value is not None:value['capture'].counts['failures']+=1
    result=None;error=None
    try:
        result=function(**kwargs);return result
    except BaseException as caught:error=caught;raise
    finally:
        if prepared is not None:
            try:
                feature,manifest,start,before=prepared
                from trading.entry_model_pin import current_entry_model_context,entry_model_protocol_ready
                context=current_entry_model_context();outcome=None if context is None else context.outcome
                if context is not frame.f_locals.get('model_context') or context is not None and (
                        context.entry_id!=frame.f_locals['entry_id'] or outcome is not None and error is None and outcome.decision is not result):
                    raise ValueError('actual original decision/pin context required')
                pin=None if outcome is None else dict(protocol_state=outcome.protocol_state,
                    protocol_ready=entry_model_protocol_ready(context),record=outcome.record(),
                    record_observation=None if outcome.record_observation_bytes is None else json.loads(outcome.record_observation_bytes))
                facts=_base(value,frame,_KINDS[1],_interval(start,before))
                facts.update(feature_observation_id=feature['observation_id'],feature_observation_sha256=digest(feature),
                    gate_mode=kwargs['mode'],decision=None if error is not None else {key:getattr(result,key) for key in
                        ('allowed','shadow_allowed','expected_net_bps','probability_positive','model_version','reason')},
                    exception_type=None if error is None else type(error).__name__,model_pin=pin,expectancy_loaded_sha256=manifest)
                token=_publish(value,facts);value['decisions'][facts['entry_id']]=token
            except Exception:value['capture'].counts['failures']+=1
            except BaseException as cleanup:
                if error is None:raise
                error.add_note('FUTURES decision observation: '+type(cleanup).__name__)


def record_original_futures_entry(host):
    frame=inspect.currentframe().f_back;value=_active(host,frame)
    if value is None:return None
    try:
        entry=frame.f_locals['entry_id'];feature=value['features'].get(entry);decision=value['decisions'].get(entry)
        if feature is None or decision is None:return None
        from trading.original_spot_entry_capture import _order
        result=dict(contracts=frame.f_locals['amount'],contract_size=frame.f_locals['_csize'],fill_price=frame.f_locals['fill_price'],
            leverage=frame.f_locals['leverage'],margin_usdt=frame.f_locals['actual_margin'],fees_paid=frame.f_locals['fees_paid'],
            entry_verified=frame.f_locals['entry_verified'],margin_from_fill=frame.f_locals['margin_from_fill'])
        f=inspect_original_futures_observation(feature).to_native();d=inspect_original_futures_observation(decision).to_native()
        # Observe original unprojected result legs before the shared order codec.
        origin=None
        if not host.simulation:
            try:origin=_new_futures_entry_private_origin(host,frame,value,result)
            except Exception:pass  # Keep ordinary evidence; absent fresh origin stays unknown.
        facts=_base(value,frame,_KINDS[2],_interval(time.monotonic_ns(),_sample()))
        facts.update(feature_observation_id=f['observation_id'],feature_observation_sha256=digest(f),
            decision_observation_id=d['observation_id'],decision_observation_sha256=digest(d),native_result=result,
            original_order=None if host.simulation else _order(frame.f_locals.get('order')))
        token=_publish(value,facts,native_origin=origin);value['entries'][entry]=token
        return token
    except Exception:value['capture'].counts['failures']+=1;return None


def record_original_futures_entry_promotion(host,observation,*,result):
    frame=inspect.currentframe().f_back;value=_active(host,frame,walk=True)
    if value is None:return None
    try:
        native,_=_loaded('trading.original_futures_state_capture','invoke_original_futures_state_promotion')
        if (frame.f_code is not native.__code__ or frame.f_globals is not native.__globals__
                or frame.f_locals.get('host') is not host or frame.f_locals.get('observation') is not observation
                or frame.f_locals.get('result') is not result or result is not True):raise ValueError('genuine FUTURES promotion wrapper required')
        from trading.original_futures_state_capture import inspect_original_futures_state_observation
        event=inspect_original_futures_state_observation(observation).to_native()
        token=value['entries'].get(event['entry_id'])
        if token is None:return None
        entry=inspect_original_futures_observation(token).to_native()
        if (event.get('kind')!='original_futures_state_write_observation_v1' or event.get('schema_version')!=1
                or event.get('stage')!='entry_promotion' or event.get('state')!='RECORDED'
                or event.get('target_service')!='promote_position_generation'
                or event.get('invocation_id')!=value['capture'].context.invocation_id
                or canonical(event.get('scope'))!=canonical(dict(value['capture'].context.scope))
                or event.get('direction')!=entry['direction'] or event.get('symbol')+'/USDT:USDT'!=entry['symbol']):
            raise ValueError('matching genuine FUTURES promotion ACK required')
        for name,key in (('contracts','amount'),('fill_price','buy'),('margin_usdt','invested_usdt'),('leverage','leverage')):
            if canonical(event['updates'][key])!=canonical(entry['native_result'][name]):raise ValueError('original FUTURES promotion/result differs')
        caller=frame
        while caller is not None and caller.f_code is not value['function'].__code__:caller=caller.f_back
        if caller is None:raise ValueError('original FUTURES entry frame required')
        facts=_base(value,caller,_KINDS[3],_interval(time.monotonic_ns(),_sample()))
        facts.update(entry_observation_id=entry['observation_id'],entry_observation_sha256=digest(entry),native_result=entry['native_result'],
            state_event_ref=dict(kind=event['kind'],id=event['observation_id'],sha256=digest(event),writer_id=event['writer_id'],revision=event['revision_after']))
        promotion=_publish(value,facts)
        _bind_futures_entry_private_promotion(token,promotion,observation,host)
        return promotion
    except Exception:value['capture'].counts['failures']+=1;return None


def validate_original_futures_observation(value):
    if type(value) is dict and value.get('kind')=='original_futures_entry_admin_observation_v1':
        return validate_original_futures_entry_admin(value)
    if type(value) is dict and value.get('kind')=='original_futures_public_source_link_observation_v1':
        return validate_original_futures_public_source_link(value)
    if type(value) is dict and value.get('kind')=='original_futures_public_source_observation_v1':
        return validate_original_futures_public_source(value)
    if type(value) is dict and value.get('kind')=='original_futures_private_cost_read_observation_v1':
        return validate_original_futures_private_cost_read(value)
    if type(value) is dict and value.get('kind')==_COST_KIND:
        return validate_original_futures_fragment_cost(value)
    common={'schema_version','kind','observation_id','invocation_id','entry_invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','caller_loaded','observed_interval','verification_flags'}
    extras=({'feature_schema','feature_order','features','policy_loaded','funding_producer'},
        {'feature_observation_id','feature_observation_sha256','gate_mode','decision','exception_type','model_pin','expectancy_loaded_sha256'},
        {'feature_observation_id','feature_observation_sha256','decision_observation_id','decision_observation_sha256','native_result','original_order'},
        {'entry_observation_id','entry_observation_sha256','native_result','state_event_ref'})
    if type(value) is not dict or value.get('kind') not in _KINDS:raise ValueError('closed original FUTURES kind required')
    index=_KINDS.index(value['kind']);_shape(value,common|extras[index])
    if type(value['schema_version']) is not int or value['schema_version']!=1:raise ValueError('original FUTURES schema required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES' or value['scope']['market_type']!='swap' or value['direction'] not in ('LONG','SHORT'):
        raise ValueError('original FUTURES LONG/SHORT domain required')
    for key in ('observation_id','entry_invocation_id'):_hex(value[key],32)
    _text(value['invocation_id']);_hex(value['context_request_sha256']);_text(value['entry_id'],64);_text(value['symbol'],80)
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=_ROLE:raise ValueError('original FUTURES caller required')
    _hex(value['caller_loaded']['manifest_sha256'])
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if any(type(interval[key]) is not int or interval[key]<0 for key in ('monotonic_before_ns','monotonic_after_ns')) or interval['monotonic_before_ns']>interval['monotonic_after_ns']:
        raise ValueError('ordered original FUTURES span required')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('FUTURES observation cannot grant authority')
    for key in extras[index]:
        if key.endswith('_sha256'):_hex(value[key])
        elif key.endswith('_observation_id'):_hex(value[key],32)
    if index==0:
        if value['feature_schema']!='original_futures_preentry_v1' or value['feature_order']!=list(FEATURE_ORDER):raise ValueError('original Raw6 schema required')
        if type(value['features']) is not list or len(value['features'])!=6:raise ValueError('six original features required')
        for item,name,unit in zip(value['features'],FEATURE_ORDER,FEATURE_UNITS):
            _shape(item,('name','unit','raw_value','raw_status','derived_scalar','policy_known','known'))
            if item['name']!=name or item['unit']!=unit or type(item['policy_known']) is not bool or type(item['known']) is not bool:raise ValueError('original Raw6 identity required')
            if item['raw_status'] not in ('missing','empty','invalid_type','invalid_nonfinite','known_numeric','native_policy_fallback'):raise ValueError('original raw knownness required')
            _validate_leaf(item['raw_value'])
            if item['raw_status']=='known_numeric' and _number(item['raw_value']) is None:raise ValueError('raw numeric observation required')
            if item['derived_scalar'] is not None and _number(item['derived_scalar']) is None:raise ValueError('finite native feature required')
            if item['known']!=(item['policy_known'] and item['raw_status']=='known_numeric'):raise ValueError('original raw knownness differs')
        _shape(value['policy_loaded'],('score_futures_entry','expectancy_feature_value','expectancy_feature_bps'))
        for manifest in value['policy_loaded'].values():
            if manifest is not None:_hex(manifest)
        producer=value['funding_producer']
        if producer is not None:
            _shape(producer,('loaded_manifest_sha256','observed_interval','inputs'));_hex(producer['loaded_manifest_sha256'])
            span=producer['observed_interval'];_shape(span,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
            if any(type(span[key]) is not int or span[key]<0 for key in ('monotonic_before_ns','monotonic_after_ns')) or span['monotonic_after_ns']<span['monotonic_before_ns']:
                raise ValueError('original funding producer interval required')
            _clock(span['clock_before']);_clock(span['clock_after'])
            inputs=producer['inputs'];_shape(inputs,('funding_rate_raw','parsed_rate','returned_rate_pct','oi_value_raw','oi_change_pct','oi_baseline','producer_monotonic'))
            for key in ('funding_rate_raw','oi_value_raw'):_validate_leaf(inputs[key])
            for key in ('parsed_rate','returned_rate_pct','oi_change_pct','producer_monotonic'):
                if inputs[key] is not None and _number(inputs[key]) is None:raise ValueError('finite original funding operand required')
            if inputs['oi_baseline'] is not None and (type(inputs['oi_baseline']) is not list or len(inputs['oi_baseline'])!=2
                    or any(item is not None and _number(item) is None for item in inputs['oi_baseline'])):
                raise ValueError('original bounded OI baseline required')
    elif index==1:
        if value['gate_mode'] not in ('disabled','shadow','enforce'):raise ValueError('original gate mode required')
        _text(value['exception_type'],nullable=True)
        if value['model_pin'] is not None:
            _shape(value['model_pin'],('protocol_state','protocol_ready','record','record_observation'))
            _text(value['model_pin']['protocol_state'])
            if type(value['model_pin']['protocol_ready']) is not bool:raise ValueError('native pin protocol state required')
        if value['decision'] is not None:
            _shape(value['decision'],('allowed','shadow_allowed','expected_net_bps','probability_positive','model_version','reason'))
            for key in ('allowed','shadow_allowed'):
                if type(value['decision'][key]) is not bool:raise ValueError('native decision boolean required')
            for key in ('expected_net_bps','probability_positive'):
                if value['decision'][key] is not None and _number(value['decision'][key]) is None:raise ValueError('finite original decision scalar required')
            _text(value['decision']['model_version'],nullable=True);_text(value['decision']['reason'])
    else:
        result=value['native_result'];_shape(result,('contracts','contract_size','fill_price','leverage','margin_usdt','fees_paid','entry_verified','margin_from_fill'))
        for key in ('contracts','contract_size','fill_price','leverage','margin_usdt','fees_paid'):
            if _number(result[key]) is None or result[key]<0:raise ValueError('finite native swap result required')
        for key in ('entry_verified','margin_from_fill'):
            if type(result[key]) is not bool:raise ValueError('native entry state required')
        if index==3:
            ref=value['state_event_ref'];_shape(ref,('kind','id','sha256','writer_id','revision'))
            if ref['kind']!='original_futures_state_write_observation_v1':raise ValueError('native futures state event required')
            _hex(ref['id'],32);_hex(ref['sha256']);_text(ref['writer_id'])
            if type(ref['revision']) is not int or ref['revision']<1:raise ValueError('native state revision required')
    _bound(value)
    return value


# Brain-only candidate addition to original_futures_runtime_capture.py.
# Source arithmetic evidence, never a private cash/payment or UTC grant.
_COST_KIND='original_futures_fragment_cost_observation_v1'
_COST_POLICY='original_futures_booked_scalar_cost_v1'
_COST_GEN_KEYS=('generation_id','registration_ref','registry_namespace_sha256',
    'database_identity','registry_identity')
_COST_CALLERS={
    'terminal':('core.futures_bot_exits','FuturesExitsMixin._execute_full_close'),
    'partial':('trading.futures_partial_exit_policy','execute_futures_partial_tp'),
}
_COST_HELPERS={
    'prepare':('trading.native_finance_capture','prepare_native_finance_capture'),
    'save':('core.database','save_trade_db'),
    'preinsert':('trading.native_spot_owner_checkpoint','_preinsert'),
    'journal':('trading.native_finance_journal','inspect_native_finance_journal'),
    'receiver':('bot_utils.funding_schedule','_native_receiver'),
    'sample':('trading.original_feature_observation','_sample'),
    'pnl':('trading.futures_math','calc_unrealized_pnl'),
    'fee':('trading.fee_math','safe_proportional_fee'),
    'state_ctor':('bot_utils.trade_state','TradeState.__init__'),
    'native_create':('ccxt.binance','binance.create_order'),
    'native_fetch':('ccxt.binance','binance.fetch_order'),
}


def _cost_finite(value,positive=False):
    if type(value) not in (int,float):raise ValueError('original cost finite native numeric required')
    try:valid=math.isfinite(value)
    except OverflowError:valid=False
    if not valid or positive and value<=0:raise ValueError('original cost finite numeric domain')
    return value


def _cost_equal(left,right):
    _cost_finite(left);_cost_finite(right)
    if left!=right:raise ValueError('original cost operand differs')


def _cost_group(*, compiled=None):
    from trading.native_training_qualification import _origin
    compiled={}if compiled is None else compiled;functions={};manifests={}
    roles=dict(_COST_HELPERS)
    roles.update({'caller_'+key:role for key,role in _COST_CALLERS.items()})
    for name in ('_cost_finite','_cost_equal','_cost_direct_caller','_cost_state_origin',
            '_cost_inspect_origin','_cost_projection','validate_original_futures_fragment_cost',
            '_cost_group'):
        roles[name]=(__name__,name)
    for key,role in roles.items():
        function,manifest=_origin(*role,compiled=compiled)
        functions[key]=function;manifests[key]=manifest.sha256
    return functions,manifests


def _cost_direct_caller(functions,connection,actual_params,host):
    frame=inspect.currentframe()
    prepared=False;saved=False
    try:
        for _ in range(64):
            if frame is None:break
            prepare=functions['prepare'];save=functions['save']
            if frame.f_code is prepare.__code__ and frame.f_globals is prepare.__globals__:
                if (frame.f_locals.get('connection') is not connection
                        or frame.f_locals.get('actual_params') is not actual_params):
                    raise ValueError('foreign actual native finance prepare')
                prepared=True
            elif frame.f_code is save.__code__ and frame.f_globals is save.__globals__:
                if (not prepared or frame.f_locals.get('conn') is not connection
                        or frame.f_locals.get('native_finance_sql_params') is not actual_params):
                    raise ValueError('foreign original SQL request frame')
                saved=True
            elif saved:
                for role in _COST_CALLERS:
                    fn=functions['caller_'+role]
                    if frame.f_code is fn.__code__ and frame.f_globals is fn.__globals__:
                        if frame.f_locals.get('self') is not host:
                            raise ValueError('foreign original FUTURES financial host')
                        return role,frame
            frame=frame.f_back
        raise ValueError('original FUTURES direct partial/terminal SQL caller unavailable')
    finally:del frame


def _cost_state_origin(host,connection,capability,scope,entry_id,functions,deadline):
    # No state.get, market/network read, config default, clone factory or mutation.
    from types import MethodType
    from threading import Lock
    if (getattr(host,'BOT_NAME',None)!='FUTURES' or type(getattr(host,'simulation',None)) is not bool
            or host.simulation!=(scope['mode']=='SIM') or scope['bot']!='FUTURES'
            or scope['market_type']!='swap'):
        raise ValueError('explicit original FUTURES scope required')
    state=getattr(host,'state',None);exchange=getattr(host,'ex',None)
    if (getattr(state,'_is_futures',None) is not True
            or getattr(state,'_bot_name',None)!=('FUTURES' if scope['mode']=='LIVE' else None)):
        raise ValueError('original FUTURES state/exchange scope differs')
    receiver,local,generation=functions['receiver'](exchange)
    if scope['venue']!='binanceusdm' or inspect.getattr_static(receiver,'id',None)!=scope['venue']:
        raise ValueError('cost v1 requires explicit existing native Binance UM receiver')
    native_targets={}
    for key,name in (('native_create','create_order'),('native_fetch','fetch_order')):
        bound=getattr(receiver,name,None)
        if type(bound) is not MethodType or bound.__self__ is not receiver or bound.__func__ is not functions[key]:
            raise ValueError('original cost requires exact existing native SDK receiver')
        native_targets[name]=bound.__func__
    native_class=functions['state_ctor'].__globals__.get('TradeState')
    if type(state) is not native_class or type(state).__init__ is not functions['state_ctor']:
        raise ValueError('original native TradeState required')
    lock=getattr(state,'_lock',None)
    if type(lock) is not type(Lock()):raise ValueError('genuine original state native lock required')
    # The caller already owns BEGIN IMMEDIATE. Optional capture must never
    # wait indefinitely for the original state lock or scan an unbounded map.
    if type(deadline) not in (int,float) or not math.isfinite(deadline):
        raise ValueError('finite original cost state deadline required')
    remaining=deadline-time.monotonic()
    if remaining<=0:raise TimeoutError('original cost state deadline before lock')
    acquired=False
    try:
        acquired=lock.acquire(timeout=min(remaining,0.050))
        if acquired is not True:raise TimeoutError('original cost native state lock unavailable within budget')
        if time.monotonic()>=deadline:raise TimeoutError('original cost state deadline after lock')
        trades=getattr(state,'_trades',None)
        if type(trades) is not dict or len(trades)>128:
            raise ValueError('bounded original state trade mapping required')
        matches=[]
        for value in trades.values():
            if time.monotonic()>=deadline:raise TimeoutError('original cost state scan deadline')
            if type(value) is not dict:continue
            current_entry=value.get('entry_id')
            if type(current_entry) is str and len(current_entry)<=64 and current_entry==entry_id:
                matches.append(value)
                if len(matches)>1:raise ValueError('ambiguous original state entry generation')
        if len(matches)!=1:raise ValueError('current original state entry generation unavailable')
        fields=('entry_id','buy_time','buy','amount','original_amount','entry_contract_size','leverage',
            'invested_usdt','position_type','initial_entry_fee','fees_paid','margin_mode')
        row={key:matches[0].get(key) for key in fields}
        for value in row.values():
            if value is not None and (type(value) not in (str,int,float,bool)
                    or type(value) is str and len(value)>256):
                raise ValueError('bounded native state projection required')
        if time.monotonic()>=deadline:raise TimeoutError('original cost state projection deadline')
    finally:
        if acquired is True:
            primary=sys.exception()
            try:lock.release()
            except BaseException as cleanup:
                if primary is None:raise
                primary.add_note('Original cost native state lock release: '+type(cleanup).__name__)
    registration=functions['journal'](capability,connection=connection).to_native()
    stable={key:registration[key] for key in _COST_GEN_KEYS}
    return dict(host=ref(host),state=ref(state),exchange=ref(exchange),receiver=ref(receiver),
        local=local,clone_generation=generation,connection=connection,capability=capability,
        registration=stable,state_entry_sha256=digest(row),native_targets=native_targets)


def _cost_inspect_origin(origin,facts,functions):
    if (facts['scope']['bot']!='FUTURES' or facts['scope']['market_type']!='swap'
            or origin['host']() is None):raise ValueError('original cost origin expired')
    host=origin['host']()
    if (getattr(host,'state',None) is not origin['state']()
            or getattr(host,'ex',None) is not origin['exchange']()):
        raise ValueError('foreign original cost host/state/exchange generation')
    current=functions['receiver'](origin['exchange']())
    if (current[0] is not origin['receiver']() or current[1] is not origin['local']
            or current[2]!=origin['clone_generation']):
        raise ValueError('original existing TLS receiver changed')
    from types import MethodType
    for key,name in (('native_create','create_order'),('native_fetch','fetch_order')):
        bound=getattr(current[0],name,None)
        if (type(bound) is not MethodType or bound.__self__ is not current[0]
                or bound.__func__ is not functions[key] or bound.__func__ is not origin['native_targets'][name]):
            raise ValueError('original cost native SDK target changed')
    registration=functions['journal'](origin['capability'],connection=origin['connection']).to_native()
    if canonical({key:registration[key] for key in _COST_GEN_KEYS})!=canonical(origin['registration']):
        raise ValueError('original cost finance generation changed')
    if canonical(origin['registration'])!=canonical(facts['generation_registration']):
        raise ValueError('original cost serialized generation differs')
    if (host.BOT_NAME!='FUTURES' or type(host.simulation) is not bool
            or host.simulation!=(facts['scope']['mode']=='SIM')
            or inspect.getattr_static(current[0],'id',None)!=facts['scope']['venue']):
        raise ValueError('original cost actor scope changed')


def _cost_projection(role,frame,values,functions):
    loc=frame.f_locals;row=loc.get('d')
    if type(row) is not dict or row.get('entry_id')!=values['entry_id']:
        raise ValueError('original financial source entry differs')
    if loc.get('sym')!=values['symbol'] or loc.get('pos_type')!=values['position_type']:
        raise ValueError('original financial source symbol/direction differs')
    for key in ('entry','fill_price','lev','contract_size','original_amount','initial_entry_fee'):
        functions['_cost_finite'](loc.get(key),positive=key!='initial_entry_fee')
    # Resolve the exact helpers actually consumed by the original caller.
    lookup=loc if role=='partial' else frame.f_globals
    for key,name in (('pnl','calc_unrealized_pnl'),('fee','safe_proportional_fee')):
        if lookup.get(name) is not functions[key]:raise ValueError('original financial helper alias changed')
    contracts=loc.get('partial_amount' if role=='partial' else 'current_amount')
    functions['_cost_finite'](contracts,positive=True)
    entry=loc['entry'];price=loc['fill_price'];lev=loc['lev'];cs=loc['contract_size']
    if role=='partial':
        notional=contracts*cs*entry
        functions['_cost_equal'](loc.get('notional_partial'),notional)
        margin=notional/max(lev,1)
        gross=loc.get('pnl_partial');entry_fee=loc.get('prop_entry_fee')
        exit_fee=loc.get('partial_fee');funding=loc.get('funding_partial')
        net=loc.get('profit_partial');partial_sold=False
        requested=loc.get('partial_trade')
    else:
        margin=loc.get('margin');gross=loc.get('pnl_real')
        entry_fee=loc.get('proportional_entry_fee');exit_fee=loc.get('close_fee')
        funding=loc.get('funding_pd');net=loc.get('profit_usdt')
        partial_sold=loc.get('partial_sold');requested=loc.get('trade_row')
        if type(partial_sold) is not bool:raise ValueError('original partial-sold operand required')
    for value in (margin,gross,entry_fee,exit_fee,funding,net):functions['_cost_finite'](value)
    functions['_cost_finite'](margin,positive=True)
    # Pure source math is recomputed for verification; no runtime result is replaced.
    expected_gross=functions['pnl'](entry,price,margin,lev,loc['pos_type'])[0]
    expected_entry_fee=functions['fee'](loc['initial_entry_fee'],contracts,loc['original_amount'],
        partial_sold=partial_sold)
    for left,right in ((gross,expected_gross),(entry_fee,expected_entry_fee),
            (net,round(gross-entry_fee-exit_fee-funding,2) if role=='partial'
                else round(gross-(entry_fee+exit_fee)-funding,2))):functions['_cost_equal'](left,right)
    if type(requested) is not dict:raise ValueError('actual original financial request mapping required')
    for key,expected in (('entry_id',values['entry_id']),('symbol',values['symbol']),
            ('position_type',values['position_type']),('exchange_order_id',values['exchange_order_id'])):
        if requested.get(key)!=expected:raise ValueError('original financial request identity differs')
    for key,expected in (('buy_price',entry),('sell_price',price),('invested_usdt',margin),
            ('leverage',lev),('fees_usdt',entry_fee+exit_fee),('funding_paid',funding),('profit_usdt',net)):
        functions['_cost_equal'](values[key],expected)
        functions['_cost_equal'](requested.get(key),expected)
    if values['is_partial']!=(1 if role=='partial' else 0) or values['is_futures']!=1:
        raise ValueError('original financial fragment SQL role differs')
    return dict(contracts=contracts,contract_size=cs,original_contracts=loc['original_amount'],
        entry_price=entry,exit_price=price,leverage=lev,allocated_margin_usdt=margin,
        gross_pnl_usdt=gross,initial_entry_fee_scalar_usdt=loc['initial_entry_fee'],
        entry_fee_allocation_usdt=entry_fee,exit_fee_scalar_usdt=exit_fee,
        fees_scalar_usdt=entry_fee+exit_fee,funding_scalar_usdt=funding,net_profit_usdt=net,
        exchange_order_id=values['exchange_order_id'],sql_buy_time=values['buy_time'],
        sql_sell_time=values['sell_time'],sql_funding_evidence_sha256=digest(values['funding_evidence_json']),
        private_fee_knownness='unknown',private_funding_knownness='unknown')


def observe_original_futures_fragment_cost(host,*,connection,journal_capability,
        transaction_guard,actual_params,expected_scope,context,deadline):
    """Only genuine original Finance.prepare -> SQL37 -> financial source frames.

    Called once per opted-in original request, before INSERT. Returns an existing
    Runtime opaque type; it does not write/commit/rollback or retry financial SQL.
    """
    from trading.native_training_qualification import _origin
    group_fn,_=_origin(__name__,'_cost_group')
    functions,manifests=group_fn()
    if type(context) is not OperationContext or canonical(dict(context.scope))!=canonical(expected_scope):
        raise ValueError('exact original operation context required')
    if (type(deadline) not in (int,float) or not math.isfinite(deadline)
            or time.monotonic()>=deadline):raise TimeoutError('original cost capture deadline')
    start=time.monotonic_ns();before=functions['sample']()[0]
    guard,values=functions['preinsert'](transaction_guard,connection,journal_capability,actual_params)
    if values['bot_name']!='FUTURES' or values['position_type'] not in ('LONG','SHORT'):
        raise ValueError('original FUTURES financial domain required')
    if values['is_sim']!=(1 if expected_scope['mode']=='SIM' else 0):
        raise ValueError('original FUTURES SQL simulation scope differs')
    role,frame=functions['_cost_direct_caller'](functions,connection,actual_params,host)
    try:
        fragment=functions['_cost_projection'](role,frame,values,functions)
        # Retain the ACTUAL original symbol operand while that frame exists.
        private_symbol=frame.f_locals.get('symbol_full')
        if type(private_symbol)is not str or not 0<len(private_symbol)<=80:private_symbol=None
    finally:del frame
    origin=functions['_cost_state_origin'](host,connection,journal_capability,
        expected_scope,values['entry_id'],functions,deadline)
    # Origin metadata only. Existing serialized scalar facts stay the SAME hull;
    # old tokens do not acquire these new origin fields retrospectively.
    origin['private_source_symbol_full']=private_symbol
    native_receiver=origin['receiver']()
    origin['private_source_auth_objects']=tuple((name,inspect.getattr_static(native_receiver,name,None))
        for name in('apiKey','secret','password','uid'))
    actual_issuer,issuer_manifest=_origin(__name__,'observe_original_futures_fragment_cost')
    if actual_issuer.__code__ is not sys._getframe().f_code or actual_issuer.__globals__ is not globals():
        raise ValueError('actual original native cost issuer frame required')
    origin['private_source_issuer_manifest_sha256']=issuer_manifest.sha256
    after=functions['sample']()[0]
    facts=dict(schema_version=1,kind=_COST_KIND,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
        scope=dict(expected_scope),entry_id=values['entry_id'],symbol=values['symbol'],
        direction=values['position_type'],cost_policy=_COST_POLICY,fragment_role=role,
        caller_loaded=dict(module=_COST_CALLERS[role][0],qualname=_COST_CALLERS[role][1],
            manifest_sha256=manifests['caller_'+role]),helpers_loaded_sha256s=manifests,
        request_frame_id=guard['request_frame_id'],actual_params_sha256=guard['actual_params_sha256'],
        generation_registration=origin['registration'],state_entry_sha256=origin['state_entry_sha256'],
        fragment=fragment,observed_interval=dict(monotonic_before_ns=start,
            monotonic_after_ns=time.monotonic_ns(),clock_before=before,clock_after=after),
        verification_flags=dict(_FLAGS))
    functions['validate_original_futures_fragment_cost'](facts)
    functions['_cost_inspect_origin'](origin,facts,functions)
    end_guard,_=functions['preinsert'](transaction_guard,connection,journal_capability,actual_params)
    if canonical(end_guard)!=canonical(guard):raise ValueError('original cost SQL guard changed')
    post,post_manifests=group_fn()
    if post_manifests!=manifests or any(post[key] is not functions[key] for key in functions):
        raise ValueError('original cost source group changed')
    if time.monotonic()>=deadline:raise TimeoutError('original cost capture deadline after source checks')
    raw=canonical(facts)
    if len(raw)>65536:raise ValueError('original cost observation exceeds byte budget')
    # Same existing Runtime registry; no JSON token constructor or second queue.
    token=OriginalFuturesObservation(_SEAL)
    _OBSERVATIONS[token]=(os.getpid(),threading.get_ident(),raw,origin)
    return token


def validate_original_futures_fragment_cost(value):
    _shape(value,('schema_version','kind','observation_id','invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','cost_policy','fragment_role','caller_loaded',
        'helpers_loaded_sha256s','request_frame_id','actual_params_sha256','generation_registration',
        'state_entry_sha256','fragment','observed_interval','verification_flags'))
    if (type(value['schema_version']) is not int or value['schema_version']!=1
            or value['kind']!=_COST_KIND or value['cost_policy']!=_COST_POLICY
            or value['fragment_role'] not in _COST_CALLERS):raise ValueError('closed original cost kind/policy required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES' or value['scope']['market_type']!='swap' or value['direction'] not in ('LONG','SHORT'):
        raise ValueError('closed original FUTURES cost domain required')
    for key in ('observation_id','request_frame_id'):_hex(value[key],32)
    for key in ('context_request_sha256','actual_params_sha256','state_entry_sha256'):_hex(value[key])
    for key in ('entry_id','symbol','invocation_id'):_text(value[key],256)
    if '/' in value['symbol']:raise ValueError('original accounting BASE symbol required')
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    role=_COST_CALLERS[value['fragment_role']]
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=role:
        raise ValueError('closed original fragment source caller required')
    _hex(value['caller_loaded']['manifest_sha256'])
    expected_roles=set(_COST_HELPERS)|{'caller_'+key for key in _COST_CALLERS}|{
        '_cost_finite','_cost_equal','_cost_direct_caller','_cost_state_origin',
        '_cost_inspect_origin','_cost_projection','validate_original_futures_fragment_cost','_cost_group'}
    _shape(value['helpers_loaded_sha256s'],expected_roles)
    for fingerprint in value['helpers_loaded_sha256s'].values():_hex(fingerprint)
    _shape(value['generation_registration'],_COST_GEN_KEYS)
    # Same closed physical identities as existing native Finance registration.
    from trading.native_finance_receipt_contract import validate_native_file_identity
    _hex(value['generation_registration']['generation_id'],32)
    for key in ('registration_ref','registry_namespace_sha256'):_hex(value['generation_registration'][key])
    for key in ('database_identity','registry_identity'):validate_native_file_identity(value['generation_registration'][key])
    fragment=value['fragment'];numeric=('contracts','contract_size','original_contracts','entry_price',
        'exit_price','leverage','allocated_margin_usdt','gross_pnl_usdt','initial_entry_fee_scalar_usdt',
        'entry_fee_allocation_usdt','exit_fee_scalar_usdt','fees_scalar_usdt','funding_scalar_usdt','net_profit_usdt')
    _shape(fragment,(*numeric,'exchange_order_id','sql_buy_time','sql_sell_time','sql_funding_evidence_sha256',
        'private_fee_knownness','private_funding_knownness'))
    for key in numeric:_cost_finite(fragment[key],positive=key in numeric[:7])
    for key in ('exchange_order_id','sql_buy_time','sql_sell_time'):_text(fragment[key],256)
    _hex(fragment['sql_funding_evidence_sha256'])
    for key in ('private_fee_knownness','private_funding_knownness'):
        if fragment[key]!='unknown':raise ValueError('original booked scalar cannot mint paid cost source')
    interval=value['observed_interval']
    _shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    for key in ('monotonic_before_ns','monotonic_after_ns'):
        if type(interval[key]) is not int or interval[key]<0:raise ValueError('native monotonic span required')
    if interval['monotonic_before_ns']>interval['monotonic_after_ns']:raise ValueError('ordered native cost span required')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('cost evidence cannot grant authority')
    if len(canonical(value))>65536:raise ValueError('original cost contract byte limit')
    return value


"""Additive functions in the existing FUTURES opaque issuer/registry."""
_PRIVATE_COST_KIND='original_futures_private_cost_read_observation_v1'


def _private_cost_group(*, compiled=None):
    from trading.native_training_qualification import _origin
    specs={
        'cost_group':(__name__,'_cost_group'),
        'original_cost_issuer':(__name__,'observe_original_futures_fragment_cost'),
        'commit':('trading.native_finance_journal','inspect_native_finance_commit_observation'),
        'clock':('trading.original_feature_observation','_sample'),
        'authorize':('trading.spot_cash_native_collect','authorize_dev_futures_private_cost_collect'),
        'authorize_entry':('trading.spot_cash_native_collect','authorize_dev_futures_entry_private_collect'),
        'entry_issuer':(__name__,'record_original_futures_entry'),
        'entry_service_observer':('core.original_futures_capture_service','OriginalFuturesCaptureService._on_observation'),
        'entry_limits_validator':('trading.spot_cash_native_collect','FuturesPrivateCostLimits.validate'),
        'promotion_issuer':(__name__,'record_original_futures_entry_promotion'),
        'entry_caller':_ROLE,
        'entry_executor':('trading.entry_executor','execute_entry_order'),
        'entry_order_ids':('bot_utils.futures_order','_explicit_order_ids'),
        'entry_order_projection':('trading.original_spot_entry_capture','_order'),
        'finance_state':('trading.native_finance_capture','_state'),
        'owner_state':('trading.native_owner_write_capture','_state'),
        'owner_observations':('trading.native_owner_write_capture','native_owner_write_observations'),
        'owner_inspect':('trading.native_owner_write_journal','inspect_native_owner_write_observation'),
        'state_inspect':('trading.original_futures_state_capture','inspect_original_futures_state_observation'),
        'collector_bindings':('trading.spot_cash_native_collect','_futures_private_bindings'),
        'collector_receiver':('trading.spot_cash_native_collect','_receiver'),
        'collector_same_lease':('trading.spot_cash_native_collect','_same_lease'),
        'journal':('trading.native_finance_journal','inspect_native_finance_journal'),
        'read':('trading.spot_cash_native_collect','collect_futures_private_cost_read'),
        'inspect_read':('trading.spot_cash_native_collect','inspect_futures_private_cost_read'),
        'read_validator':('trading.spot_cash_native_collect','validate_futures_private_cost_read'),
        'cap_inspect':('trading.spot_cash_native_collect','_inspect_futures_private_capability'),
        'collector_group':('trading.spot_cash_native_collect','_futures_private_group'),
        'canonical':('trading.original_persistence_receipts','canonical'),
        'digest':('trading.original_persistence_receipts','digest'),
    }
    for name in ('_private_cost_group','inspect_original_futures_private_cost_source',
            '_inspect_original_futures_private_cost_origin','validate_original_futures_private_cost_read',
            '_new_futures_entry_private_origin','_inspect_futures_entry_private_origin',
            '_bind_futures_entry_private_promotion','_futures_entry_native_legs',
            'inspect_original_futures_entry_private_source','collect_original_futures_entry_private_reads',
            '_entry_private_observation','_entry_private_roles_unchanged',
            '_validate_original_futures_entry_private_read'):
        specs[name]=(__name__,name)
    functions={};profiles={};compiled={}if compiled is None else compiled
    for key,role in specs.items():
        function,binding=_origin(*role,compiled=compiled)
        if role[0]==__name__ and globals().get(role[1])is not function:
            raise ValueError('actual private-cost issuer alias changed')
        if key in('canonical','digest')and globals().get(key)is not function:
            raise ValueError('actual original canonical/hash alias changed')
        functions[key]=function;profiles[key]=binding.sha256
    return functions,profiles


def inspect_original_futures_private_cost_source(source_observation,commit_observation,*,host,
        connection,journal_capability, compiled=None):
    """Genuine PREINSERT source + SAME real original COMMIT, not supplied facts.

    Missing original ACK is still missing. This v1 automatic path intentionally
    does not mint that ACK from a later SQL read; a future read-only recovery
    path must expose its own later observation separately.
    """
    from trading.native_training_qualification import _origin
    from trading.native_finance_journal import TRADE_COLUMNS
    group,_=_origin(__name__,'_private_cost_group',compiled=compiled);functions,profiles=group(compiled=compiled)
    if type(source_observation)is not OriginalFuturesObservation or source_observation not in _OBSERVATIONS:
        raise ValueError('genuine original fragment source required')
    row=_OBSERVATIONS[source_observation]
    if len(row)!=4 or row[:2]!=(os.getpid(),threading.get_ident()):raise ValueError('native source actor/origin unavailable')
    source=json.loads(row[2]);origin=row[3]
    if source['kind']!=_COST_KIND:raise ValueError('original bookkeeping fragment source required')
    cost_functions,cost_profiles=functions['cost_group'](compiled=compiled)
    cost_functions['validate_original_futures_fragment_cost'](source)
    cost_functions['_cost_inspect_origin'](origin,source,cost_functions)
    if (origin['host']()is not host or origin['connection']is not connection
            or origin['capability']is not journal_capability):
        raise ValueError('same genuine source host/finance capability required')
    if origin.get('private_source_issuer_manifest_sha256')!=profiles['original_cost_issuer']:
        raise ValueError('source token predates this actual native-origin issuance profile')
    commit=functions['commit'](commit_observation).to_native()
    params=commit['actual_params']
    if type(params)is not list or len(params)!=37 or len(TRADE_COLUMNS)!=37:
        raise ValueError('exact original normalized37 required')
    if (commit['request_frame_id']!=source['request_frame_id']
            or functions['digest'](params)!=source['actual_params_sha256']):
        raise ValueError('genuine COMMIT belongs to another original request')
    for key in _COST_GEN_KEYS:
        if canonical(commit['generation_registration'][key])!=canonical(source['generation_registration'][key]):
            raise ValueError('actual finance generation differs')
    result=commit['commit_result'];ack=result['commit_ack_observation'];data=result['data']
    if ack is None or ack['first_ack_verified']is not True:
        raise ValueError('actual original COMMIT return unavailable; no reconstruction')
    if source['observed_interval']['monotonic_after_ns']>ack['monotonic_before_ns']:
        raise ValueError('native source/COMMIT causal order differs')
    actual=dict(zip(TRADE_COLUMNS,params))
    if (actual['bot_name']!='FUTURES'or actual['symbol']!=source['symbol']
            or actual['position_type']!=source['direction']or actual['entry_id']!=source['entry_id']
            or actual['is_sim']!=(1 if source['scope']['mode']=='SIM'else 0)
            or actual['exchange_order_id']!=source['fragment']['exchange_order_id']):
        raise ValueError('actual original SQL37/entry/scope/order differs')
    full=origin.get('private_source_symbol_full')
    if type(full)is not str or not 0<len(full)<=80:raise ValueError('original caller full-symbol operand unavailable')
    receiver=origin['receiver']();markets=inspect.getattr_static(receiver,'markets',None)
    if type(markets)is not dict:raise ValueError('already consumed native market metadata unavailable')
    market=markets.get(full)
    if (type(market)is not dict or market.get('symbol')!=full or market.get('linear')is not True
            or market.get('contract')is not True or market.get('settle')!='USDT'
            or market.get('quote')!='USDT'or market.get('base')!=source['symbol']
            or type(market.get('id'))is not str or not 0<len(market['id'])<=80
            or type(market.get('contractSize'))not in(int,float)or market['contractSize']!=source['fragment']['contract_size']):
        raise ValueError('actual original caller/native market basis differs')
    # Keep credentials strictly in-process by object identity, NEVER serialize,
    # hash, log or claim account truth from them. Same immutable SDK credentials
    # across original source and later read is a continuity fence only.
    auth=origin.get('private_source_auth_objects')
    if type(auth)is not tuple or any(inspect.getattr_static(receiver,key,None)is not value for key,value in auth):
        raise ValueError('original native credential object continuity unavailable')
    order_id=actual['exchange_order_id']
    if type(order_id)is not str or not order_id.isascii()or not order_id.isdecimal()or str(int(order_id))!=order_id or not 0<=int(order_id)<2**63:
        raise ValueError('one actual native UM order ID required; aggregated multi-OID basis unsupported')
    value=dict(kind='original_futures_private_cost_source_binding_v1',scope=dict(source['scope']),
        entry_id=source['entry_id'],symbol=source['symbol'],direction=source['direction'],
        contracts=source['fragment']['contracts'],contract_size=source['fragment']['contract_size'],
        source_original_ref=dict(kind=source['kind'],observation_id=source['observation_id'],sha256=digest(source)),
        finance_original_ref=dict(request_frame_id=source['request_frame_id'],
            actual_params_sha256=source['actual_params_sha256'],commit_observation_sha256=digest(commit),
            generation_id=data['generation_id'],trade_id=data['trade_id']),
        generation_registration=source['generation_registration'],
        original_target=dict(symbol=full,native_symbol=market['id'],order_id=order_id,
            side='SELL'if source['direction']=='LONG'else'BUY'),
        source_native_market=dict(contract_size=market['contractSize'],settle=market['settle']),
        original_commit_return_monotonic_ns=ack['monotonic_after_ns'],
        original_origin_identity_verified=True,account_truth_verified=False,source_authority_verified=False,
        funding_entry_allocation_verified=False,cash_label_qualified=False,serving_authorized=False)
    post,after=group(compiled=compiled);after_cost,after_profiles=functions['cost_group'](compiled=compiled)
    if after!=profiles or any(post[key]is not functions[key]for key in functions):raise ValueError('private source origin roles changed')
    if after_profiles!=cost_profiles or any(after_cost[key]is not cost_functions[key]for key in cost_functions):
        raise ValueError('original fragment source roles changed')
    return OriginalFuturesFacts(canonical(value))


def collect_original_futures_private_cost_read(host,source_observation,commit_observation,*,
        connection,journal_capability,fixture_root,context,deadline,limits=None,funding_window=None):
    from trading.native_training_qualification import _origin
    group,_=_origin(__name__,'_private_cost_group');functions,profiles=group()
    if type(context)is not OperationContext:raise ValueError('actual current receipt operation context required')
    authority=functions['authorize'](host,source_observation=source_observation,commit_observation=commit_observation,
        connection=connection,journal_capability=journal_capability,fixture_root=fixture_root)
    from dataclasses import replace
    from trading.spot_cash_native_collect import FuturesPrivateCostLimits
    if type(deadline)not in(int,float)or not math.isfinite(deadline)or not time.monotonic()<deadline:
        raise TimeoutError('actual private-cost operation deadline expired during source setup')
    limits=FuturesPrivateCostLimits()if limits is None else limits
    if type(limits)is not FuturesPrivateCostLimits:raise ValueError('actual private limits type required')
    limits=replace(limits,deadline_seconds=min(limits.deadline_seconds,deadline-time.monotonic()))
    native=functions['read'](authority,limits=limits,funding_window=funding_window,absolute_deadline_monotonic_ns=int(deadline*1000000000))
    read=functions['inspect_read'](native).to_native();source=read['source_binding']
    if canonical(dict(context.scope))!=canonical(source['scope']):raise ValueError('actual receipt scope differs')
    if source['original_commit_return_monotonic_ns']>read['observed_interval']['monotonic_before_ns']:
        raise ValueError('private read predates original finance COMMIT return')
    facts=dict(kind=_PRIVATE_COST_KIND,schema_version=1,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
        scope=source['scope'],entry_id=source['entry_id'],symbol=source['symbol'],direction=source['direction'],
        source_original_ref=source['source_original_ref'],finance_original_ref=source['finance_original_ref'],
        native_read=read,observed_interval=read['observed_interval'],verification_flags=dict(_FLAGS))
    functions['validate_original_futures_private_cost_read'](facts)
    origin=dict(kind='native_futures_private_cost_origin_v1',authority=authority,read=native)
    functions['_inspect_original_futures_private_cost_origin'](origin,facts)
    post,after=group()
    if profiles!=after or any(post[key]is not functions[key]for key in functions):raise ValueError('actual private cost issuer source changed')
    if len(_OBSERVATIONS)>=2048:raise ValueError('existing original FUTURES registry bounded')
    token=OriginalFuturesObservation(_SEAL);_OBSERVATIONS[token]=(os.getpid(),threading.get_ident(),canonical(facts),origin)
    return token


def _inspect_original_futures_private_cost_origin(origin,facts,*, compiled=None):
    from trading.native_training_qualification import _origin
    group,group_binding=_origin(__name__,'_private_cost_group',compiled=compiled)
    if globals().get('_private_cost_group')is not group:raise ValueError('actual private-cost group head alias differs')
    functions,group_profiles=group(compiled=compiled)
    current_group,_=_origin(__name__,'_private_cost_group',compiled=compiled)
    if current_group is not group or globals().get('_private_cost_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    functions['cap_inspect'](origin['authority'],compiled=compiled)
    read=functions['inspect_read'](origin['read']).to_native()
    if canonical(read)!=canonical(facts['native_read']):raise ValueError('private native read token differs')
    source=read['source_binding']
    keys=('scope','entry_id','symbol','direction','source_original_ref')
    keys+=('entry_original_refs',) if source['kind']==_ENTRY_PRIVATE_SOURCE else ('finance_original_ref',)
    for key in keys:
        if canonical(source[key])!=canonical(facts[key]):raise ValueError('private observation source binding differs')
    functions['validate_original_futures_private_cost_read'](facts)
    current_group,_=_origin(__name__,'_private_cost_group',compiled=compiled)
    if current_group is not group or globals().get('_private_cost_group')is not group or not group_binding.matches(current_group):
        raise ValueError('actual private-cost group head changed')
    return OriginalFuturesFacts(canonical(facts))


def validate_original_futures_private_cost_read(value):
    if type(value)is dict and value.get('schema_version')==2:
        return _validate_original_futures_entry_private_read(value)
    _shape(value,('kind','schema_version','observation_id','invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','source_original_ref','finance_original_ref',
        'native_read','observed_interval','verification_flags'))
    if value['kind']!=_PRIVATE_COST_KIND or type(value['schema_version'])is not int or value['schema_version']!=1:
        raise ValueError('closed original FUTURES private-read kind required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES'or value['scope']['market_type']!='swap'or value['scope']['venue']!='binanceusdm':
        raise ValueError('original Binance UM FUTURES domain required')
    _hex(value['observation_id'],32);_hex(value['context_request_sha256'])
    for key in('entry_id','symbol','invocation_id'):_text(value[key],256)
    if value['direction']not in('LONG','SHORT'):raise ValueError('original futures direction required')
    _shape(value['source_original_ref'],('kind','observation_id','sha256'))
    if value['source_original_ref']['kind']!=_COST_KIND:raise ValueError('original scalar-source reference required')
    _hex(value['source_original_ref']['observation_id'],32);_hex(value['source_original_ref']['sha256'])
    _shape(value['finance_original_ref'],('request_frame_id','actual_params_sha256','commit_observation_sha256','generation_id','trade_id'))
    for key in('request_frame_id','generation_id'):_hex(value['finance_original_ref'][key],32)
    for key in('actual_params_sha256','commit_observation_sha256'):_hex(value['finance_original_ref'][key])
    if type(value['finance_original_ref']['trade_id'])is not int or not 0<value['finance_original_ref']['trade_id']<2**63:
        raise ValueError('actual native trade identity required')
    from trading.spot_cash_native_collect import validate_futures_private_cost_read
    native=validate_futures_private_cost_read(value['native_read'])
    source=native['source_binding']
    for key in('scope','entry_id','symbol','direction','source_original_ref','finance_original_ref'):
        if canonical(value[key])!=canonical(source[key]):raise ValueError('private read source field differs')
    if canonical(value['observed_interval'])!=canonical(native['observed_interval']):raise ValueError('actual read span differs')
    for key in('clock_before','clock_after'):_clock(value['observed_interval'][key])
    if (type(value['observed_interval']['monotonic_before_ns'])is not int
            or type(value['observed_interval']['monotonic_after_ns'])is not int
            or not 0<=value['observed_interval']['monotonic_before_ns']<=value['observed_interval']['monotonic_after_ns']):
        raise ValueError('actual private-read monotonic span required')
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('private data cannot grant authority')
    if len(canonical(value))>2*1024*1024-8192:raise ValueError('private observation exceeds existing receipt allowance')
    return value



_ENTRY_PRIVATE_SOURCE='original_futures_entry_private_source_binding_v1'


def _entry_private_roles_unchanged(group,binding,functions,profiles,*, compiled=None):
    from trading.native_training_qualification import _origin
    current,_=_origin(__name__,'_private_cost_group',compiled=compiled)
    if current is not group or globals().get('_private_cost_group')is not group or not binding.matches(current):
        raise ValueError('actual Entry private group head changed')
    post,after=current(compiled=compiled)
    if after!=profiles or any(post[key]is not functions[key]for key in functions):
        raise ValueError('actual Entry private source roles changed')


def _futures_entry_native_legs(original,latest,*,symbol,side,contracts,ids):
    """Only actual native returned legs, never aggregated journal reconstruction."""
    if type(original)is not dict or type(latest)is not dict:raise ValueError('original native Entry result required')
    if 'entry_fill_legs'in original:
        legs=original['entry_fill_legs']
        if type(legs)is not list or not 1<=len(legs)<=4:raise ValueError('complete native Entry legs unavailable')
    else:
        if 'maker_filled'in original:raise ValueError('aggregate native Entry leg roster missing')
        if ids(original)!=ids(latest):raise ValueError('original Entry order changed on refresh')
        legs=[latest]
    result=[];seen={}
    for leg in legs:
        if type(leg)is not dict:raise ValueError('native Entry leg shape unavailable')
        observed=ids(leg)
        if len(observed)!=1:raise ValueError('one actual Entry order identity per leg required')
        oid=next(iter(observed))
        if (type(oid)is not str or not oid.isascii()or not oid.isdecimal()or str(int(oid))!=oid
                or not 0<=int(oid)<2**63):raise ValueError('native UM Entry order identity required')
        if leg.get('symbol')!=symbol or leg.get('side')!=side.lower():raise ValueError('native Entry leg scope differs')
        amount=leg.get('filled')
        if type(amount)not in(int,float)or not math.isfinite(amount)or amount<0:
            raise ValueError('actual native Entry leg filled contracts unavailable')
        trades=leg.get('trades')
        if trades is not None:
            if type(trades)is not list or len(trades)>1000:raise ValueError('bounded actual Entry trade roster required')
            for trade in trades:
                if type(trade)is not dict or str(trade.get('order'))!=oid:
                    raise ValueError('Entry aggregate contains another order trade')
        item=dict(order_id=oid,contracts=amount)
        if oid in seen:
            if canonical(item)!=canonical(seen[oid]):raise ValueError('conflicting repeated Entry order leg')
            continue
        seen[oid]=item;result.append(item)
    if (not result or sum(item['contracts']for item in result)!=contracts
            or type(contracts)not in(int,float)or not math.isfinite(contracts)or contracts<=0):
        raise ValueError('complete original Entry quantity across native legs unavailable')
    return tuple(result)


def _new_futures_entry_private_origin(host,frame,value,result):
    """Called only at fresh real Entry issuance, before _order drops leg data."""
    from types import MethodType
    callback=value['capture'].callbacks[1]
    # This early check can only DENY optional origin work. It grants nothing;
    # the genuine source/class/context and limits are checked below.
    if type(callback)is not MethodType:return None
    service=callback.__self__;service_data=getattr(service,'__dict__',None)
    if type(service_data)is not dict or service_data.get('_futures_private_cost_limits')is None:return None
    from trading.native_training_qualification import _origin
    group,binding=_origin(__name__,'_private_cost_group')
    if globals().get('_private_cost_group')is not group:raise ValueError('actual Entry group head alias differs')
    functions,profiles=group()
    observer=functions['entry_service_observer'];service_class=observer.__globals__.get('OriginalFuturesCaptureService')
    operation=service_data.get('_operation')
    if (type(service)is not service_class or callback.__func__ is not observer
            or getattr(type(service),'_on_observation',None)is not observer
            or service_data.get('host')is not host or operation is None
            or operation.context is not value['capture'].context or operation.feature_capture is not value['capture']):
        raise ValueError('genuine current private-opted-in FUTURES service required')
    limits=service_data['_futures_private_cost_limits'];validator=functions['entry_limits_validator']
    if type(limits)is not validator.__globals__.get('FuturesPrivateCostLimits')or type(limits).validate is not validator:
        raise ValueError('genuine current service private limits required')
    validator(limits)
    caller=inspect.currentframe().f_back
    try:
        issuer=functions['entry_issuer']
        if (caller.f_code is not issuer.__code__ or caller.f_globals is not issuer.__globals__
                or caller.f_locals.get('host')is not host or caller.f_locals.get('frame')is not frame
                or frame.f_code is not functions['entry_caller'].__code__
                or frame.f_globals is not functions['entry_caller'].__globals__
                or frame.f_locals.get('self')is not host or _active(host,frame)is not value
                or frame.f_locals.get('execute_entry_order')is not functions['entry_executor']
                or caller.f_locals.get('_order')is not functions['entry_order_projection']):
            raise ValueError('original Entry issuer and native caller required')
    finally:del caller
    if (host.simulation is not False or value['capture'].context.scope['mode']!='LIVE'
            or result['entry_verified']is not True or result['margin_from_fill']is not True):
        raise ValueError('genuine filled LIVE Entry result unavailable')
    # The existing source-bound sessions identify the actual owner/finance
    # connection. Their initial owner ACK is not an Entry-fill or Exit-SQL ACK.
    finance_active=functions['finance_state'].__globals__.get('_ACTIVE')
    owner_active=functions['owner_state'].__globals__.get('_ACTIVE')
    if type(finance_active)is not ContextVar or type(owner_active)is not ContextVar:
        raise ValueError('original session heads unavailable')
    fs=functions['finance_state'](finance_active.get());owner_session=owner_active.get()
    own=functions['owner_state'](owner_session)
    if (fs['closed']or own['closed']or fs['overflow']or own['overflow']
            or fs['host']is not host or own['host']is not host
            or fs['connection']is not own['connection']or fs['connection'].in_transaction
            or fs['futures_owner_capability']is not own['capability']
            or fs['receipt_context']is not value['capture'].context
            or finance_active.get()is not operation.finance_session
            or service_data.get('connection')is not fs['connection']
            or service_data.get('journal_capability')is not fs['capability']
            or service_data.get('owner_journal_capability')is not own['capability']):
        raise ValueError('same original idle Entry owner and finance sessions required')
    scope=dict(value['capture'].context.scope);entry=frame.f_locals['entry_id'];full=frame.f_locals['symbol_full']
    base=full.removesuffix('/USDT:USDT');direction=frame.f_locals['direction']
    if canonical(own['native_scope'])!=canonical(dict(scope,entry_id=entry,symbol=base,direction=direction)):
        raise ValueError('actual Entry owner scope differs')
    owners=functions['owner_observations'](owner_session)
    if type(owners)is not tuple or len(owners)!=1:raise ValueError('one actual original Entry owner FirstACK required')
    owner=functions['owner_inspect'](owners[0]).to_native()
    ack=owner['commit_ack_observation']
    if ack['first_ack_verified']is not True:raise ValueError('original owner FirstACK absent')
    if canonical(owner['native_scope'])!=canonical(own['native_scope']):raise ValueError('original owner ACK subject differs')
    registration=functions['journal'](fs['capability'],connection=fs['connection']).to_native()
    stable={key:registration[key]for key in _COST_GEN_KEYS}
    if canonical({key:owner['generation_registration'][key]for key in _COST_GEN_KEYS})!=canonical(stable):
        raise ValueError('Entry owner and finance generation differ')
    receiver,lease,router=functions['collector_receiver'](host.ex)
    _,native_profiles,targets,_,_=functions['collector_bindings'](receiver);native_profiles.update(router)
    from types import MethodType
    cost_functions,cost_profiles=functions['cost_group']()
    state_ctor=cost_functions['state_ctor'];state_class=state_ctor.__globals__.get('TradeState')
    if type(host.state)is not state_class or type(host.state).__init__ is not state_ctor:
        raise ValueError('actual native Entry TradeState source required')
    state_targets={key:cost_functions[key]for key in('state_ctor','native_create','native_fetch')}
    for key,attribute in(('native_create','create_order'),('native_fetch','fetch_order')):
        method=getattr(receiver,attribute,None)
        if type(method)is not MethodType or method.__self__ is not receiver or method.__func__ is not state_targets[key]:
            raise ValueError('actual native Entry create/fetch target required')
    state_profiles={key:cost_profiles[key]for key in state_targets}
    market=inspect.getattr_static(receiver,'markets',None)
    market=market.get(full)if type(market)is dict else None
    if (type(market)is not dict or market.get('symbol')!=full or market.get('base')!=base
            or market.get('linear')is not True or market.get('contract')is not True
            or market.get('settle')!='USDT'or market.get('quote')!='USDT'
            or type(market.get('id'))is not str or not 0<len(market['id'])<=80
            or market.get('contractSize')!=result['contract_size']or result['contract_size']!=1):
        raise ValueError('actual native UM Entry market basis unavailable')
    legs=functions['_futures_entry_native_legs'](frame.f_locals.get('entry_fill_source_order'),
        frame.f_locals.get('order'),symbol=full,side='BUY'if direction=='LONG'else'SELL',
        contracts=result['contracts'],ids=functions['entry_order_ids'])
    auth=tuple((key,inspect.getattr_static(receiver,key,None))for key in('apiKey','secret','password','uid'))
    if any(type(item)not in(str,type(None))for _,item in auth):raise ValueError('native immutable credential objects required')
    functions['_entry_private_roles_unchanged'](group,binding,functions,profiles)
    return dict(kind='native_futures_entry_origin_v1',host=ref(host),state=ref(host.state),public=ref(host.ex),
        receiver=ref(receiver),lease=lease,profiles=native_profiles,targets=targets,auth=auth,
        connection=fs['connection'],capability=fs['capability'],owner_capability=own['capability'],
        registration=stable,owner=owners[0],owner_sha256=digest(owner),legs=legs,
        operation_deadline_ns=int(min(fs['deadline'],own['deadline'])*1000000000),
        market=dict(symbol=full,native_symbol=market['id'],contract_size=market['contractSize'],settle='USDT'),
        entry_issuer_profile=profiles['entry_issuer'],entry_caller_profile=profiles['entry_caller'],
        entry_service_profile=profiles['entry_service_observer'],
        entry_executor_profile=profiles['entry_executor'],entry_order_projection_profile=profiles['entry_order_projection'],
        state_profiles=state_profiles,state_targets=state_targets,entry_token=None,promotion=None,state_observation=None)


def _inspect_futures_entry_private_origin(origin,facts,*, compiled=None):
    from trading.native_training_qualification import _origin
    group,binding=_origin(__name__,'_private_cost_group',compiled=compiled)
    if globals().get('_private_cost_group')is not group:raise ValueError('actual Entry group head alias differs')
    functions,profiles=group(compiled=compiled);validate_original_futures_observation(facts)
    if (type(origin)is not dict or origin.get('kind')!='native_futures_entry_origin_v1'
            or facts['kind']!=_KINDS[2]or digest(facts)!=origin.get('entry_facts_sha256')
            or origin['entry_issuer_profile']!=profiles['entry_issuer']
            or origin['entry_caller_profile']!=profiles['entry_caller']
            or origin['entry_service_profile']!=profiles['entry_service_observer']
            or origin['entry_executor_profile']!=profiles['entry_executor']
            or origin['entry_order_projection_profile']!=profiles['entry_order_projection']):
        raise ValueError('fresh original Entry origin/source profile unavailable')
    host=origin['host']()
    if (host is None or host.state is not origin['state']()or host.ex is not origin['public']()
            or host.BOT_NAME!='FUTURES'or host.simulation is not False
            or facts['scope']['mode']!='LIVE'or facts['scope']['venue']!='binanceusdm'
            or host.state._is_futures is not True or host.state._bot_name!='FUTURES'):
        raise ValueError('original Entry host/state generation changed')
    receiver,lease,router=functions['collector_receiver'](host.ex,compiled=compiled)
    _,native_profiles,targets,_,_=functions['collector_bindings'](receiver,compiled=compiled);native_profiles.update(router)
    if (receiver is not origin['receiver']()or not functions['collector_same_lease'](lease,origin['lease'])
            or native_profiles!=origin['profiles']or len(targets)!=len(origin['targets'])
            or any(a is not b for a,b in zip(targets,origin['targets']))
            or any(inspect.getattr_static(receiver,key,None)is not item for key,item in origin['auth'])):
        raise ValueError('original Entry receiver/source/credential object continuity changed')
    from types import MethodType
    cost_functions,cost_profiles=functions['cost_group'](compiled=compiled)
    for key,native in origin['state_targets'].items():
        if cost_functions[key]is not native or cost_profiles[key]!=origin['state_profiles'][key]:
            raise ValueError('actual native Entry state/create/fetch source changed')
    ctor=cost_functions['state_ctor']
    if type(host.state)is not ctor.__globals__.get('TradeState')or type(host.state).__init__ is not ctor:
        raise ValueError('actual native Entry TradeState target changed')
    for key,attribute in(('native_create','create_order'),('native_fetch','fetch_order')):
        method=getattr(receiver,attribute,None)
        if type(method)is not MethodType or method.__self__ is not receiver or method.__func__ is not origin['state_targets'][key]:
            raise ValueError('actual native Entry SDK create/fetch alias changed')
    markets=inspect.getattr_static(receiver,'markets',None);market=origin['market']
    current=markets.get(market['symbol'])if type(markets)is dict else None
    if (type(current)is not dict or current.get('symbol')!=market['symbol']or current.get('id')!=market['native_symbol']
            or current.get('contractSize')!=market['contract_size']or current.get('settle')!=market['settle']
            or current.get('base')!=facts['symbol'].removesuffix('/USDT:USDT')or current.get('quote')!='USDT'
            or current.get('contract')is not True or current.get('linear')is not True):
        raise ValueError('actual original Entry native market basis changed')
    registration=functions['journal'](origin['capability'],connection=origin['connection']).to_native()
    if canonical({key:registration[key]for key in _COST_GEN_KEYS})!=canonical(origin['registration']):
        raise ValueError('original Entry finance generation changed')
    owner=functions['owner_inspect'](origin['owner']).to_native()
    if (digest(owner)!=origin['owner_sha256']or owner['commit_ack_observation']['first_ack_verified']is not True
            or owner['commit_ack_observation']['monotonic_after_ns']>facts['observed_interval']['monotonic_before_ns']):
        raise ValueError('original Entry owner FirstACK subject/order changed')
    if canonical(owner['native_scope'])!=canonical(dict(facts['scope'],entry_id=facts['entry_id'],
            symbol=facts['symbol'].removesuffix('/USDT:USDT'),direction=facts['direction'])):
        raise ValueError('original Entry/owner native subject differs')
    if (facts['native_result']['entry_verified']is not True or facts['native_result']['margin_from_fill']is not True
            or sum(leg['contracts']for leg in origin['legs'])!=facts['native_result']['contracts']):
        raise ValueError('original filled Entry contracts unavailable')
    functions['_entry_private_roles_unchanged'](group,binding,functions,profiles,compiled=compiled)
    return OriginalFuturesFacts(canonical(facts))


def _bind_futures_entry_private_promotion(entry,promotion,state_observation,host):
    # Only the still-active genuine original promotion issuer can bind once.
    from trading.native_training_qualification import _origin
    group,binding=_origin(__name__,'_private_cost_group')
    if globals().get('_private_cost_group')is not group:raise ValueError('actual Entry group head alias differs')
    functions,profiles=group();frame=inspect.currentframe().f_back
    try:
        fn=functions['promotion_issuer']
        if (frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__
                or frame.f_locals.get('host')is not host or frame.f_locals.get('observation')is not state_observation
                or frame.f_locals.get('promotion')is not promotion or frame.f_locals.get('result')is not True):
            raise ValueError('original Entry promotion issuer frame required')
    finally:del frame
    row=_OBSERVATIONS.get(entry)
    if row is None or len(row)!=4:return  # Legacy 3-tuples remain unknown.
    facts=json.loads(row[2]);origin=row[3]
    functions['_inspect_futures_entry_private_origin'](origin,facts)
    if origin['host']()is not host or origin['promotion']is not None:raise ValueError('original Entry promotion already bound or foreign')
    pf=inspect_original_futures_observation(promotion).to_native()
    state=functions['state_inspect'](state_observation).to_native()
    if (pf['entry_observation_id']!=facts['observation_id']or pf['entry_observation_sha256']!=digest(facts)
            or state['kind']!='original_futures_state_write_observation_v1'or state['state']!='RECORDED'
            or state['stage']!='entry_promotion'or state['call_kwargs'].get('finalize_entry')is not True
            or state['original_caller_verified']is not True or state['result']is not True
            or pf['state_event_ref']['id']!=state['observation_id']or pf['state_event_ref']['sha256']!=digest(state)):
        raise ValueError('actual filled Entry promotion/state FirstACK binding differs')
    origin['promotion']=promotion;origin['state_observation']=state_observation
    origin['promotion_sha256']=digest(pf);origin['state_sha256']=digest(state)
    functions['_entry_private_roles_unchanged'](group,binding,functions,profiles)


def inspect_original_futures_entry_private_source(entry_observation,*,host,connection,journal_capability,leg_index, compiled=None):
    from trading.native_training_qualification import _origin
    group,binding=_origin(__name__,'_private_cost_group',compiled=compiled)
    if globals().get('_private_cost_group')is not group:raise ValueError('actual Entry group head alias differs')
    functions,profiles=group(compiled=compiled)
    if type(entry_observation)is not OriginalFuturesObservation:raise ValueError('genuine Entry observation required')
    row=_OBSERVATIONS.get(entry_observation)
    if row is None or len(row)!=4 or row[:2]!=(os.getpid(),threading.get_ident()):
        raise ValueError('fresh original Entry native origin unavailable')
    entry=json.loads(row[2]);origin=row[3];functions['_inspect_futures_entry_private_origin'](origin,entry,compiled=compiled)
    if (origin['entry_token']()is not entry_observation or origin['host']()is not host
            or origin['connection']is not connection or origin['capability']is not journal_capability
            or origin['promotion']is None or origin['state_observation']is None):
        raise ValueError('same promoted original Entry connection/capability required')
    promotion=inspect_original_futures_observation(origin['promotion']).to_native()
    state=functions['state_inspect'](origin['state_observation']).to_native()
    owner=functions['owner_inspect'](origin['owner']).to_native()
    if digest(promotion)!=origin['promotion_sha256']or digest(state)!=origin['state_sha256']:
        raise ValueError('original Entry promotion source changed')
    if type(leg_index)is not int or not 0<=leg_index<len(origin['legs']):raise ValueError('actual Entry native leg index required')
    refs=dict(entry=dict(kind=entry['kind'],observation_id=entry['observation_id'],sha256=digest(entry)),
        promotion=dict(kind=promotion['kind'],observation_id=promotion['observation_id'],sha256=digest(promotion)),
        state=dict(kind=state['kind'],observation_id=state['observation_id'],sha256=digest(state)),
        owner=dict(kind=owner['kind'],request_frame_id=owner['request_frame_id'],sha256=digest(owner)))
    leg=origin['legs'][leg_index];market=origin['market']
    value=dict(kind=_ENTRY_PRIVATE_SOURCE,scope=dict(entry['scope']),entry_id=entry['entry_id'],
        symbol=entry['symbol'].removesuffix('/USDT:USDT'),direction=entry['direction'],
        contracts=leg['contracts'],contract_size=entry['native_result']['contract_size'],
        source_original_ref=refs['entry'],entry_original_refs=refs,generation_registration=origin['registration'],
        leg_index=leg_index,leg_count=len(origin['legs']),entry_total_contracts=entry['native_result']['contracts'],
        original_target=dict(symbol=entry['symbol'],native_symbol=market['native_symbol'],order_id=leg['order_id'],
            side='BUY'if entry['direction']=='LONG'else'SELL'),
        source_native_market=dict(contract_size=market['contract_size'],settle=market['settle']),
        original_entry_promotion_after_ns=promotion['observed_interval']['monotonic_after_ns'],
        original_operation_deadline_monotonic_ns=origin['operation_deadline_ns'],
        original_origin_identity_verified=True,account_truth_verified=False,source_authority_verified=False,
        funding_entry_allocation_verified=False,cash_label_qualified=False,serving_authorized=False)
    functions['_entry_private_roles_unchanged'](group,binding,functions,profiles,compiled=compiled)
    return OriginalFuturesFacts(canonical(value))


def _entry_private_observation(authority,native,context,functions):
    read=functions['inspect_read'](native).to_native();source=read['source_binding']
    if source['kind']!=_ENTRY_PRIVATE_SOURCE or canonical(source['scope'])!=canonical(dict(context.scope)):
        raise ValueError('actual Entry private receipt scope differs')
    if source['original_entry_promotion_after_ns']>read['observed_interval']['monotonic_before_ns']:
        raise ValueError('Entry private read precedes original promotion')
    facts=dict(kind=_PRIVATE_COST_KIND,schema_version=2,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
        scope=source['scope'],entry_id=source['entry_id'],symbol=source['symbol'],direction=source['direction'],
        source_original_ref=source['source_original_ref'],entry_original_refs=source['entry_original_refs'],
        native_read=read,observed_interval=read['observed_interval'],verification_flags=dict(_FLAGS))
    functions['validate_original_futures_private_cost_read'](facts)
    origin=dict(kind='native_futures_private_cost_origin_v1',authority=authority,read=native)
    functions['_inspect_original_futures_private_cost_origin'](origin,facts)
    if len(_OBSERVATIONS)>=2048:raise ValueError('existing original FUTURES registry bounded')
    token=OriginalFuturesObservation(_SEAL);_OBSERVATIONS[token]=(os.getpid(),threading.get_ident(),canonical(facts),origin)
    return token


def collect_original_futures_entry_private_reads(host,entry_observation,*,connection,journal_capability,
        fixture_root,context,deadline,limits=None):
    """One cumulative original-operation allowance across all actual Entry legs."""
    first=time.monotonic()  # The one cumulative allowance includes all PRE work.
    from dataclasses import replace
    from trading.spot_cash_native_collect import FuturesPrivateCostLimits
    from trading.native_training_qualification import _origin
    group,binding=_origin(__name__,'_private_cost_group')
    if globals().get('_private_cost_group')is not group:raise ValueError('actual Entry group head alias differs')
    functions,profiles=group()
    if type(context)is not OperationContext:raise ValueError('actual Entry receipt operation context required')
    prior=_OBSERVATIONS.get(entry_observation)
    if (type(entry_observation)is not OriginalFuturesObservation or prior is None
            or prior[:2]!=(os.getpid(),threading.get_ident())):raise ValueError('genuine current Entry token required')
    if len(prior)==3:return ()  # Old/missing-leg observations never acquire a new origin.
    limits=FuturesPrivateCostLimits()if limits is None else limits
    if type(limits)is not FuturesPrivateCostLimits:raise ValueError('original Entry limits type required')
    limits.validate()
    if type(deadline)not in(int,float)or not math.isfinite(deadline):raise ValueError('actual original absolute Entry deadline required')
    deadline=min(deadline,first+limits.deadline_seconds);absolute_deadline_ns=int(deadline*1000000000)
    head=functions['inspect_original_futures_entry_private_source'](entry_observation,host=host,
        connection=connection,journal_capability=journal_capability,leg_index=0).to_native()
    # At most four genuine legs. Reserve no new per-leg budget or deadline.
    remaining=dict(max_calls=limits.max_calls,max_trade_pages=limits.max_trade_pages,
        max_rows=limits.max_rows,max_bytes=limits.max_bytes,
        max_weight_admission_units=limits.max_weight_admission_units)
    observations=[]
    for index in range(head['leg_count']):
        if time.monotonic()>=deadline or any(value<=0 for value in remaining.values()):break
        authority=functions['authorize_entry'](host,entry_observation=entry_observation,leg_index=index,
            connection=connection,journal_capability=journal_capability,fixture_root=fixture_root)
        if time.monotonic()>=deadline:break
        bounded=replace(limits,deadline_seconds=deadline-time.monotonic(),**remaining)
        native=functions['read'](authority,limits=bounded,absolute_deadline_monotonic_ns=absolute_deadline_ns)
        read=functions['inspect_read'](native).to_native();resource=read['resources']
        observations.append(functions['_entry_private_observation'](authority,native,context,functions))
        for target,key in(('max_calls','actual_native_sdk_fetch_starts'),('max_rows','projected_rows'),
                ('max_bytes','observed_parsed_response_bytes'),('max_weight_admission_units','conservative_weight_admission_units')):
            remaining[target]-=resource[key]
        remaining['max_trade_pages']-=len(read['trade_pages'])
        if read['state']!='observed':break
    functions['_entry_private_roles_unchanged'](group,binding,functions,profiles)
    return tuple(observations)


def _validate_original_futures_entry_private_read(value):
    _shape(value,('kind','schema_version','observation_id','invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','source_original_ref','entry_original_refs',
        'native_read','observed_interval','verification_flags'))
    if value['kind']!=_PRIVATE_COST_KIND or type(value['schema_version'])is not int or value['schema_version']!=2:
        raise ValueError('closed original Entry private-read variant required')
    _scope(value['scope']);_hex(value['observation_id'],32);_hex(value['context_request_sha256'])
    for key in('entry_id','symbol','invocation_id'):_text(value[key],256)
    if value['direction']not in('LONG','SHORT'):raise ValueError('original Entry direction required')
    from trading.spot_cash_native_collect import validate_futures_private_cost_read
    native=validate_futures_private_cost_read(value['native_read']);source=native['source_binding']
    if source['kind']!=_ENTRY_PRIVATE_SOURCE:raise ValueError('actual Entry source variant required')
    for key in('scope','entry_id','symbol','direction','source_original_ref','entry_original_refs'):
        if canonical(value[key])!=canonical(source[key]):raise ValueError('actual Entry private source field differs')
    if canonical(value['observed_interval'])!=canonical(native['observed_interval']):raise ValueError('actual Entry native read span differs')
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('Entry evidence cannot grant authority')
    _bound(value);return value


_PUBLIC_SOURCE_KIND='original_futures_public_source_observation_v1'


def _inspect_original_futures_public_origin(origin,facts):
    """Same existing opaque observation ledger, not a second authority table."""
    from trading.native_training_qualification import _origin
    issuer,binding=_origin(__name__,'_record_original_futures_public_source')
    if (type(origin) is not dict or set(origin)!={'kind','pid','thread','issuer','issuer_manifest',
            'facts_sha256','points','symbol','scope','helper_sources','functions'}
            or origin['kind']!='original_futures_public_point_origin_v1'
            or (origin['pid'],origin['thread'])!=(os.getpid(),threading.get_ident())
            or origin['issuer'] is not issuer or origin['issuer_manifest']!=binding.sha256
            or origin['facts_sha256']!=digest(facts) or origin['symbol']!=facts['symbol']
            or origin['scope']!=canonical(facts['scope']) or type(origin['points']) is not list
            or len(origin['points'])>2048 or not binding.matches(issuer)):
        raise ValueError('genuine original FUTURES public point origin required')
    if any(type(point) is not tuple or len(point)!=2 or any(_number(value) is None for value in point)
            for point in origin['points']):raise ValueError('actual original OI point identities required')
    if any(canonical(list(point))!=canonical(facts['public_funding']['oi_history']['current_point']) for point in origin['points']):
        raise ValueError('original OI point subject differs from its genuine public observation')
    group,group_binding=_origin('trading.original_futures_public_capture','_source_groups')
    functions,manifests=group()
    if (manifests!=origin['helper_sources'] or set(functions)!=set(origin['functions'])
            or any(functions[key] is not origin['functions'][key] for key in functions)
            or not group_binding.matches(group)):
        raise ValueError('genuine original public source closure required')
    if origin['helper_sources']!=facts['public_funding']['loaded']['helpers']:
        raise ValueError('original public source closure differs')
    return origin


def _record_original_futures_public_source(value,frame):
    """Publish actual public segments before later ordinary candidate rejects."""
    from trading.native_training_qualification import _origin
    issuer,binding=_origin(__name__,'invoke_original_futures_funding')
    caller=inspect.currentframe().f_back
    try:
        if (caller.f_code is not issuer.__code__ or caller.f_globals is not issuer.__globals__
                or caller.f_locals.get('value') is not value or caller.f_locals.get('frame') is not frame
                or caller.f_locals.get('own_primary') is not None or caller.f_locals.get('completed') is not True or not binding.matches(issuer)):
            raise ValueError('actual normal original FUTURES helper completion required')
    finally:del caller
    saved=value.get('public_funding')
    if saved is None or saved['result'] is None or value['funding'] is None:return None
    result=saved['result'];context=value['capture'].context
    if context.generation is not None:raise ValueError('public pre-Entry producer needs genuine unassigned generation')
    facts=dict(schema_version=1,kind=_PUBLIC_SOURCE_KIND,observation_id=uuid4().hex,
        invocation_id=context.invocation_id,entry_invocation_id=value['identity'],context_request_sha256=context.request_sha256,
        scope=dict(context.scope),entry_id=None,symbol=frame.f_locals['symbol_full'],direction=None,
        caller_loaded=dict(module=_ROLE[0],qualname=_ROLE[1],manifest_sha256=value['manifest']),
        observed_interval=value['funding']['observed_interval'],verification_flags=dict(_FLAGS),
        feature_observation_id=None,feature_observation_sha256=None,
        source_schema='original_futures_raw6_sources_v1',public_funding=result,
        dependency_states=dict(score='quality_dependencies_not_closed',
            spread_bps='sim_policy_placeholder' if value['capture'].host.simulation else 'ticker_cache_source_not_closed',
            funding_rate_pct=result['funding']['status'],oi_change_pct='native_ancestry' if result['oi_history']['ancestry_ready'] else 'missing_ancestry',
            change_pct='screener_parent_source_not_closed',btc_change_pct='regime_cache_source_not_closed'))
    source,source_binding=_origin(__name__,'_record_original_futures_public_source')
    points=[]
    if (not result['losses'] and result['open_interest']['market_numeric_accepted']
            and result['open_interest']['native_parser_mapping_observed']):
        for point in saved['current_points']:
            if not any(point is old for old in points):points.append(point)
    origin=dict(kind='original_futures_public_point_origin_v1',pid=os.getpid(),thread=threading.get_ident(),
        issuer=source,issuer_manifest=source_binding.sha256,facts_sha256=digest(facts),points=points,
        symbol=facts['symbol'],scope=canonical(facts['scope']),helper_sources=result['loaded']['helpers'],functions=saved['functions'])
    observation=saved['functions']['runtime._publish'](value,facts,native_origin=origin)
    value['public_source_observation']=observation
    cache=saved['cache']
    if cache is not None:
        # DATA index only. A later use must also possess the original opaque
        # ledger origin and actual point-transition identity. Values cannot join.
        rows=[];seen=set();now=result['oi_history']['policy_timestamp_monotonic']
        for row in saved['point_rows']+cache['points']:
            point=row[0];previous=_OBSERVATIONS.get(row[1])
            if (previous is not None and len(previous)==4 and previous[3].get('kind')=='original_futures_public_point_origin_v1'
                    and any(point is actual for actual in previous[3]['points'])
                    and type(now) in (int,float) and now-point[0]<=28*3600 and id(point) not in seen):
                seen.add(id(point));rows.append(row)
        for point in points:
            if id(point) not in seen:seen.add(id(point));rows.append((point,observation))
        # Leave 64 slots for the existing global ledger's actual other
        # observations. Never hold its entire 2048-slot budget ourselves.
        cache['points']=rows[-1984:]
    return observation


def validate_original_futures_public_source(value):
    common={'schema_version','kind','observation_id','invocation_id','entry_invocation_id',
        'context_request_sha256','scope','entry_id','symbol','direction','caller_loaded',
        'observed_interval','verification_flags','feature_observation_id','feature_observation_sha256',
        'source_schema','public_funding','dependency_states'}
    _shape(value,common)
    if value['kind']!=_PUBLIC_SOURCE_KIND or type(value['schema_version']) is not int or value['schema_version']!=1:
        raise ValueError('original FUTURES public source schema required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES' or value['scope']['market_type']!='swap' or value['direction'] is not None:
        raise ValueError('actual original FUTURES swap scope required')
    for key in ('observation_id','entry_invocation_id'):_hex(value[key],32)
    _hex(value['context_request_sha256'])
    for key in ('invocation_id','symbol'):_text(value[key])
    if any(value[key] is not None for key in ('entry_id','feature_observation_id','feature_observation_sha256')):
        raise ValueError('public producer cannot claim an Entry or Feature generation')
    if value['source_schema']!='original_futures_raw6_sources_v1':raise ValueError('closed FUTURES raw source version required')
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=_ROLE:raise ValueError('original FUTURES caller source required')
    _hex(value['caller_loaded']['manifest_sha256'])
    span=value['observed_interval'];_shape(span,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if any(type(span[key]) is not int or span[key]<0 for key in ('monotonic_before_ns','monotonic_after_ns')) or span['monotonic_before_ns']>span['monotonic_after_ns']:
        raise ValueError('measured ordered public source interval required')
    _clock(span['clock_before']);_clock(span['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('public source cannot grant authority')
    body=value['public_funding']
    fields=('kind','schema_version','funding','open_interest','oi_history','loaded','losses','cost_policy')
    if 'oi_quote_history'in body:fields+=('oi_quote_history',)
    _shape(body,fields)
    if body['kind']!='original_futures_public_funding_source_v1' or type(body['schema_version']) is not int or body['schema_version']!=1:
        raise ValueError('closed public funding source kind required')
    if body['cost_policy']!='current_public_rate_not_paid_funding_v1':raise ValueError('public rate is not paid funding')
    public_fields={'symbol','fundingRate','lastFundingRate','fundingTime','nextFundingTime','nextUpdate',
        'fundingRateInterval','ratePeriod','collectCycle','nextSettleTime','fundingTimestamp','nextFundingTimestamp','interval','timestamp','time','ts','openInterestValue','sumOpenInterestValue',
        'sumOpenInterestUsd','openInterestAmount','openInterest','sumOpenInterest','size','holdVol'}
    containers={'data','openInterestList','list'}
    def public_data(row,depth=0):
        if depth>8:raise ValueError('bounded original public data nesting required')
        if type(row) is list:
            if len(row)>64:raise ValueError('bounded public data row list required')
            for item in row:public_data(item,depth+1)
        elif type(row) is dict:
            if set(row)=={'unavailable'} and row['unavailable']=='unsupported_scalar':return
            if not set(row)<=public_fields|containers:raise ValueError('closed public-only native fields required')
            for key,item in row.items():
                if key in containers:public_data(item,depth+1)
                elif item is not None and type(item) is not bool and not (
                        type(item) in (int,float) and math.isfinite(item) or type(item) is str and len(item)<=256):
                    if item!={'unavailable':'unsupported_scalar'}:raise ValueError('closed bounded native public scalar required')
        else:raise ValueError('closed native public row or container required')
    statuses=('native_consumed','native_quote_value_missing','safe_wrapper_rejected','native_unsupported','source_unavailable')
    for key in ('funding','open_interest'):
        row=body[key];_shape(row,('status','capability','native_parser_mapping_observed','actually_consumed','source','consumer_unit','actual_consumer_scalar','market_numeric_accepted'))
        if row['status'] not in statuses or (row['capability'] is not None and type(row['capability']) is not bool) or any(type(row[name]) is not bool for name in ('native_parser_mapping_observed','actually_consumed')):
            raise ValueError('closed public capability and source state required')
        if (type(row['market_numeric_accepted']) is not bool
                or row['market_numeric_accepted'] and not row['actually_consumed']
                or row['consumer_unit']!=('percentage_points' if key=='funding' else 'millions_USDT')
                or row['actual_consumer_scalar'] is not None and _number(row['actual_consumer_scalar']) is None):
            raise ValueError('actual policy operand and market numeric knownness required')
        if row['actually_consumed']!=(row['status']=='native_consumed') or row['native_parser_mapping_observed']!=(row['source'] is not None):
            raise ValueError('public native source state differs')
        if row['source'] is not None:
            source=row['source'];_shape(source,('raw','path','unified','parser_return_monotonic_ns','native_return_monotonic_ns','fetch_return_monotonic_ns','native_market','catalog_origin_verified'))
            public_data(source['raw']);public_data(source['unified'])
            if source['catalog_origin_verified'] is not False:raise ValueError('market descriptor DATA is not catalog load authority')
            if source['native_market'] is not None:
                _shape(source['native_market'],('id','symbol','type','swap','contract','linear','inverse','quote','settle'))
                for key in ('id','symbol','type','quote','settle'):_text(source['native_market'][key],80,nullable=True)
                if any(source['native_market'][key] is not None and type(source['native_market'][key]) is not bool for key in ('swap','contract','linear','inverse')):
                    raise ValueError('actual primitive native market descriptor required')
            if type(source['raw']) not in (dict,list) or type(source['unified']) is not dict or type(source['path']) is not list or len(source['path'])>8:
                raise ValueError('bounded original native mapping required')
            if any(type(part) not in (str,int) for part in source['path']):raise ValueError('native response object path required')
            for key in ('parser_return_monotonic_ns','native_return_monotonic_ns','fetch_return_monotonic_ns'):
                if type(source[key]) is not int or not span['monotonic_before_ns']<=source[key]<=span['monotonic_after_ns']:
                    raise ValueError('actual native availability within measured helper span required')
            if not source['fetch_return_monotonic_ns']<=source['parser_return_monotonic_ns']<=source['native_return_monotonic_ns']:
                raise ValueError('actual native fetch/parser/return order required')
    history=body['oi_history'];_shape(history,('current_millions_usdt','current_point','policy_timestamp_monotonic',
        'selected_point','selected_age_seconds','baseline_reference','change_pct','reasons','ancestry_ready'))
    for key in ('current_millions_usdt','policy_timestamp_monotonic','selected_age_seconds','change_pct'):
        if history[key] is not None and _number(history[key]) is None:raise ValueError('finite original OI operand required')
    if history['selected_point'] is not None and (type(history['selected_point']) is not list or len(history['selected_point'])!=2 or any(_number(item) is None for item in history['selected_point'])):
        raise ValueError('actual selected OI point required')
    if history['current_point'] is not None and (type(history['current_point']) is not list or len(history['current_point'])!=2 or any(_number(item) is None for item in history['current_point'])):
        raise ValueError('actual newly stored OI point required')
    if history['current_point'] is not None:
        if (canonical(history['current_point'])!=canonical([history['policy_timestamp_monotonic'],history['current_millions_usdt']])
                or history['current_millions_usdt']<=0):raise ValueError('actual positive original quote point required')
    reference=history['baseline_reference']
    if reference is not None:
        _shape(reference,('observation_id','observation_sha256','history_point'))
        _hex(reference['observation_id'],32);_hex(reference['observation_sha256'])
        if canonical(reference['history_point'])!=canonical(history['selected_point']):raise ValueError('actual baseline source subject differs')
    if type(history['ancestry_ready']) is not bool or history['ancestry_ready']!=(not history['reasons']):
        raise ValueError('OI ancestry readiness must preserve all missing reasons')
    allowed_reasons={'oi_source_point_budget','oi_source_transition_unavailable','oi_source_final_generation_unavailable',
        'oi_native_unsupported','oi_explicit_quote_value_missing','oi_current_source_unavailable',
        'oi_original_positive_quote_policy_unready','oi_baseline_absent','oi_baseline_source_unknown',
        'oi_baseline_scope_unknown','oi_baseline_scope_mismatch','oi_baseline_outside_original_age_policy',
        'oi_change_not_numeric','native_public_raw_budget','native_public_document_budget',
        'native_public_observer_unavailable','native_public_profiler_cleanup_unavailable',
        'native_public_profiler_owner_changed','native_public_source_post_unavailable',
        'native_public_source_projection_unavailable','native_public_cleanup_unavailable','original_policy_call_target_changed'}
    if 'oi_quote_history'in body:
        from trading.native_training_qualification import _origin
        validator,binding=_origin('trading.oi_history_policy','validate_binance_oi_history_source')
        native_history=validator(body['oi_quote_history'],symbol=value['symbol'],span=span)
        if not binding.matches(validator):raise ValueError('original native UTC history validator changed')
        if(any(history[key]is not None for key in('current_point','policy_timestamp_monotonic',
                'selected_point','selected_age_seconds','baseline_reference'))
                or history['reasons']!=['oi_native_UTC_history_cohort']or history['ancestry_ready']is not False):
            raise ValueError('native UTC history cannot mint a local-cache point or earlier ACK')
        selected=native_history['selection']
        expected_change=None if selected is None else selected['change_pct']
        expected_current=None if selected is None else selected['current_millions']
        if canonical(history['change_pct'])!=canonical(expected_change)or canonical(history['current_millions_usdt'])!=canonical(expected_current):
            raise ValueError('actual native UTC selection and consumer operands differ')
        allowed_reasons.add('oi_native_UTC_history_cohort')
    for reasons in (history['reasons'],body['losses']):
        if type(reasons) is not list or reasons!=sorted(set(reasons)) or not set(reasons)<=allowed_reasons or len(reasons)>32 or any(type(reason) is not str or len(reason)>80 for reason in reasons):
            raise ValueError('bounded closed public source reasons required')
    _shape(body['loaded'],('helpers','sdk','safe_helpers','receiver','existing_native_route_closure_sha256'))
    _hex(body['loaded']['receiver']);_hex(body['loaded']['existing_native_route_closure_sha256'])
    for group in ('helpers','sdk','safe_helpers'):
        if type(body['loaded'][group]) is not dict or len(body['loaded'][group])>128:raise ValueError('bounded public source manifest roster required')
        for name,manifest in body['loaded'][group].items():_text(name);_hex(manifest)
    _shape(value['dependency_states'],FEATURE_ORDER)
    for state in value['dependency_states'].values():_text(state,80)
    if len(canonical(value))>256*1024:raise ValueError('public source observation byte bound')
    return value


_PUBLIC_LINK_KIND='original_futures_public_source_link_observation_v1'


def _inspect_original_futures_public_link_origin(origin,facts):
    from trading.native_training_qualification import _origin
    issuer,binding=_origin(__name__,'_link_original_futures_public_source')
    if (type(origin) is not dict or set(origin)!={'kind','pid','thread','issuer','issuer_manifest',
            'facts_sha256','producer_token','feature_token','functions','helper_sources'}
            or origin['kind']!='original_futures_public_link_origin_v1'
            or (origin['pid'],origin['thread'])!=(os.getpid(),threading.get_ident())
            or origin['issuer'] is not issuer or origin['issuer_manifest']!=binding.sha256
            or origin['facts_sha256']!=digest(facts) or not binding.matches(issuer)):
        raise ValueError('actual original FUTURES feature/source link required')
    group,group_binding=_origin('trading.original_futures_public_capture','_source_groups')
    functions,manifests=group()
    if (manifests!=origin['helper_sources'] or set(functions)!=set(origin['functions'])
            or any(functions[key] is not origin['functions'][key] for key in functions)
            or not group_binding.matches(group)):
        raise ValueError('actual source link producer closure required')
    inspect_=functions['runtime.inspect_original_futures_observation']
    producer=inspect_(origin['producer_token']).to_native()
    feature=inspect_(origin['feature_token']).to_native()
    if producer['kind']!=_PUBLIC_SOURCE_KIND or feature['kind']!=_KINDS[0]:
        raise ValueError('one genuine public producer and original feature required')
    for body,key in ((producer,'public_source'),(feature,'feature')):
        if (facts[key+'_observation_id']!=body['observation_id'] or facts[key+'_observation_sha256']!=digest(body)
                or facts['entry_invocation_id']!=body['entry_invocation_id'] or facts['symbol']!=body['symbol']
                or canonical(facts['scope'])!=canonical(body['scope'])):
            raise ValueError('exact original source/consumer subject required')
    if (facts['entry_id']!=feature['entry_id'] or facts['direction']!=feature['direction']
            or feature['funding_producer'] is None
            or canonical(producer['observed_interval'])!=canonical(feature['funding_producer']['observed_interval'])
            or manifests!=producer['public_funding']['loaded']['helpers']):
        raise ValueError('actual original helper consumption join required')
    return origin


def _link_original_futures_public_source(value,frame,feature):
    from trading.native_training_qualification import _origin
    issuer,binding=_origin(__name__,'finish_original_futures_features')
    caller=inspect.currentframe().f_back
    try:
        if (caller.f_code is not issuer.__code__ or caller.f_globals is not issuer.__globals__
                or caller.f_locals.get('value') is not value or caller.f_locals.get('frame') is not frame
                or caller.f_locals.get('token') is not feature or not binding.matches(issuer)):
            raise ValueError('actual original FUTURES feature completion required')
    finally:del caller
    producer=value.get('public_source_observation');saved=value.get('public_funding')
    if producer is None or saved is None:return None
    functions=saved['functions'];inspect_=functions['runtime.inspect_original_futures_observation']
    f=inspect_(feature).to_native();p=inspect_(producer).to_native()
    facts=functions['runtime._base'](value,frame,_PUBLIC_LINK_KIND,functions['runtime._interval'](time.monotonic_ns(),functions['runtime._sample']()))
    facts.update(source_schema='original_futures_raw6_source_link_v1',
        feature_observation_id=f['observation_id'],feature_observation_sha256=digest(f),
        public_source_observation_id=p['observation_id'],public_source_observation_sha256=digest(p))
    source,source_binding=_origin(__name__,'_link_original_futures_public_source')
    origin=dict(kind='original_futures_public_link_origin_v1',pid=os.getpid(),thread=threading.get_ident(),
        issuer=source,issuer_manifest=source_binding.sha256,facts_sha256=digest(facts),
        producer_token=producer,feature_token=feature,functions=functions,helper_sources=p['public_funding']['loaded']['helpers'])
    return functions['runtime._publish'](value,facts,native_origin=origin)


def validate_original_futures_public_source_link(value):
    common={'schema_version','kind','observation_id','invocation_id','entry_invocation_id',
        'context_request_sha256','scope','entry_id','symbol','direction','caller_loaded',
        'observed_interval','verification_flags','source_schema','feature_observation_id',
        'feature_observation_sha256','public_source_observation_id','public_source_observation_sha256'}
    _shape(value,common)
    if value['kind']!=_PUBLIC_LINK_KIND or type(value['schema_version']) is not int or value['schema_version']!=1:
        raise ValueError('closed FUTURES source/consumer link version required')
    if value['source_schema']!='original_futures_raw6_source_link_v1':raise ValueError('closed source link schema required')
    _scope(value['scope'])
    if value['scope']['bot']!='FUTURES' or value['scope']['market_type']!='swap' or value['direction'] not in ('LONG','SHORT'):
        raise ValueError('actual original FUTURES consumer scope required')
    for key in ('entry_id','symbol','invocation_id'):_text(value[key])
    for key in ('observation_id','entry_invocation_id','feature_observation_id','public_source_observation_id'):_hex(value[key],32)
    for key in ('context_request_sha256','feature_observation_sha256','public_source_observation_sha256'):_hex(value[key])
    _shape(value['caller_loaded'],('module','qualname','manifest_sha256'))
    if (value['caller_loaded']['module'],value['caller_loaded']['qualname'])!=_ROLE:raise ValueError('original consumer caller required')
    _hex(value['caller_loaded']['manifest_sha256'])
    span=value['observed_interval'];_shape(span,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if (any(type(span[key]) is not int or span[key]<0 for key in ('monotonic_before_ns','monotonic_after_ns'))
            or span['monotonic_before_ns']>span['monotonic_after_ns']):raise ValueError('measured source link interval required')
    _clock(span['clock_before']);_clock(span['clock_after'])
    if canonical(value['verification_flags'])!=canonical(_FLAGS):raise ValueError('source link cannot grant authority')
    return value


# These market producers use the existing opaque FUTURES ledger. There is no
# second weak registry, independent writer, or generic public ACK grant.

def _begin_original_futures_market_scope(root):
    from trading.native_training_qualification import _origin
    issuer,binding=_origin('trading.original_futures_market_capture','_ScanScope.__enter__')
    frame=inspect.currentframe().f_back
    if(frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
            or frame.f_locals.get('root')is not root or root.get('active')is not True
            or(root.get('pid'),root.get('thread'))!=(os.getpid(),threading.get_ident())
            or not binding.matches(issuer)or len(_OBSERVATIONS)>=2048):
        raise ValueError('original bounded FUTURES market scope issuer required')
    token=OriginalFuturesObservation(_SEAL)
    _OBSERVATIONS[token]=(os.getpid(),threading.get_ident(),canonical(dict(
        kind='original_futures_market_scope_internal_v1',scan_id=root['scan_id'],scope=root['scope'])),root)
    return token


def _phase_native_targets(phase, carrier):
    if type(carrier) is not dict:
        raise ValueError('closed native phase carrier required')
    if phase == 'regime':
        values=carrier.get('calls')
        if type(values) is not list or len(values)!=2:
            raise ValueError('original regime native pair required')
        return tuple(values)
    if carrier.get('kind')=='original_futures_indicators_v1':
        return (carrier.get('native'),)
    return (carrier,)


def _retain_original_futures_market_observation(root,facts,pairs=(),carrier=None):
    from trading.native_training_qualification import _origin
    compiled={}
    issuer,binding=_origin('trading.original_futures_market_capture','_emit_market_node',compiled=compiled)
    validator,vbinding=_origin('trading.original_futures_market_capture','validate_original_futures_market_source',compiled=compiled)
    frame=inspect.currentframe().f_back;token=root['scope_token_ref']();scope=_OBSERVATIONS.get(token)
    if(frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
            or frame.f_locals.get('root')is not root or scope is None or len(scope)!=4 or scope[3]is not root
            or scope[:2]!=(os.getpid(),threading.get_ident())or root.get('active')is not True
            or facts['scan_id']!=root['scan_id']or facts['scope']!=root['scope']
            or not binding.matches(issuer)or len(_OBSERVATIONS)>=2048):
        raise ValueError('actual original FUTURES market node issuer required')
    validator(facts)
    if not vbinding.matches(validator):raise ValueError('original FUTURES market validator changed')
    phase_pairs=()
    if pairs:
        canonical_fn,canonical_binding=_origin('trading.original_persistence_receipts','canonical',compiled=compiled)
        digest_fn,digest_binding=_origin('trading.original_persistence_receipts','digest',compiled=compiled)
        if (canonical is not canonical_fn or digest is not digest_fn or not canonical_binding.matches(canonical_fn)
                or not digest_binding.matches(digest_fn)):
            raise ValueError('original native phase digest dispatch changed')
        if type(pairs)is not tuple or not 1<=len(pairs)<=2 or carrier is None:
            raise ValueError('bounded genuine market phase pairs required')
        parent=frame.f_back
        role='record_original_futures_regime' if facts['phase']=='regime' else '_emit_native_node'
        parent_fn,parent_binding=_origin('trading.original_futures_market_capture',role,compiled=compiled)
        if (parent is None or parent.f_code is not parent_fn.__code__ or parent.f_globals is not parent_fn.__globals__
                or not parent_binding.matches(parent_fn)):
            raise ValueError('actual native phase emitter required')
        payload=facts['payload']
        if facts['phase']=='regime':
            if frame.f_locals.get('payload') is not carrier:
                raise ValueError('actual regime phase carrier required')
        elif (parent.f_locals.get('facts') is not carrier or
                (payload.get('native') is not None and canonical(payload['native'])!=canonical(carrier)) or
                (payload.get('native') is None and payload.get('fragments',{}).get('full_sha256')!=digest(carrier))):
            raise ValueError('actual native phase carrier or fragment digest required')
        target_fn,target_binding=_origin(__name__,'_phase_native_targets',compiled=compiled)
        if target_fn is not _phase_native_targets:raise ValueError('native target selector alias changed')
        targets=target_fn(facts['phase'],carrier)
        if not target_binding.matches(target_fn) or len(targets)!=len(pairs):raise ValueError('native phase pair coverage differs')
        inspector,ibinding=_origin('trading.original_futures_phase_snapshot','inspect_pair',compiled=compiled)
        for pair,target in zip(pairs,targets):inspector(pair,target)
        if not ibinding.matches(inspector):raise ValueError('native phase pair inspector changed')
        phase_pairs=(tuple(pairs),canonical(carrier))
        retained_bytes=0
        for item in tuple(_OBSERVATIONS.values()):
            if len(item)==4 and type(item[3])is dict and item[3].get('kind')=='original_futures_market_origin_v1':
                prior=item[3].get('phase_pairs')
                if prior:
                    if type(prior)is not tuple or len(prior)!=2 or type(prior[1])is not bytes:
                        raise ValueError('bounded phase carrier registry required')
                    retained_bytes+=len(prior[1])
        if retained_bytes+len(phase_pairs[1])>32*1024*1024:
            raise ValueError('bounded original phase carrier retention')
        if (canonical is not canonical_fn or digest is not digest_fn or not canonical_binding.matches(canonical_fn)
                or not digest_binding.matches(digest_fn)):
            raise ValueError('original native phase digest dispatch changed')
    elif carrier is not None:
        raise ValueError('native carrier needs genuine phase pair')
    observation=OriginalFuturesObservation(_SEAL)
    origin=dict(kind='original_futures_market_origin_v1',scope_token=token,
        observation_sha256=digest(facts),issuer_sha256=binding.sha256,validator_sha256=vbinding.sha256,phase_pairs=phase_pairs)
    _OBSERVATIONS[observation]=(os.getpid(),threading.get_ident(),canonical(facts),origin)
    return observation


def _inspect_original_futures_market_origin(origin,facts):
    from trading.native_training_qualification import _origin
    if(type(origin)is not dict or set(origin) not in ({'kind','scope_token','observation_sha256','issuer_sha256','validator_sha256'}, {'kind','scope_token','observation_sha256','issuer_sha256','validator_sha256','phase_pairs'})
            or origin['kind']!='original_futures_market_origin_v1'or digest(facts)!=origin['observation_sha256']):
        raise ValueError('genuine original FUTURES market opaque origin required')
    scope=_OBSERVATIONS.get(origin['scope_token'])
    if scope is None or len(scope)!=4 or scope[:2]!=(os.getpid(),threading.get_ident()):
        raise ValueError('own retained original market scope issuer required')
    root=scope[3];service=root['service_ref']();host=root['host_ref']()
    if service is None or host is None or service.host is not host:
        raise ValueError('live original market service/host retention required')
    service._host()
    if facts['scope']!=root['scope']or facts['scan_id']!=root['scan_id']:
        raise ValueError('original market scope/scan subject differs')
    compiled={}
    for name,key in(('_emit_market_node','issuer_sha256'),('validate_original_futures_market_source','validator_sha256')):
        function,binding=_origin('trading.original_futures_market_capture',name,compiled=compiled)
        if binding.sha256!=origin[key]:raise ValueError('original market issuer source changed')
        if name=='validate_original_futures_market_source':function(facts)
    if origin.get('phase_pairs'):
        canonical_fn,canonical_binding=_origin('trading.original_persistence_receipts','canonical',compiled=compiled)
        digest_fn,digest_binding=_origin('trading.original_persistence_receipts','digest',compiled=compiled)
        if (canonical is not canonical_fn or digest is not digest_fn or not canonical_binding.matches(canonical_fn)
                or not digest_binding.matches(digest_fn)):
            raise ValueError('original retained phase digest dispatch changed')
        pairs,raw=origin['phase_pairs'];carrier=json.loads(raw);payload=facts['payload']
        if facts['phase']=='regime':
            if canonical(payload)!=raw:raise ValueError('retained regime carrier differs')
        elif (payload.get('native') is not None and canonical(payload['native'])!=raw
                or payload.get('native') is None and payload.get('fragments',{}).get('full_sha256')!=digest(carrier)):
            raise ValueError('retained native carrier differs')
        target_fn,target_binding=_origin(__name__,'_phase_native_targets',compiled=compiled)
        if target_fn is not _phase_native_targets:raise ValueError('native target selector alias changed')
        targets=target_fn(facts['phase'],carrier)
        if not target_binding.matches(target_fn) or len(pairs)!=len(targets):raise ValueError('retained phase pair coverage changed')
        inspector,ibinding=_origin('trading.original_futures_phase_snapshot','inspect_pair',compiled=compiled)
        for pair,target in zip(pairs,targets):inspector(pair,target)
        if (not ibinding.matches(inspector) or canonical is not canonical_fn or digest is not digest_fn
                or not canonical_binding.matches(canonical_fn) or not digest_binding.matches(digest_fn)):
            raise ValueError('retained phase inspector or digest dispatch changed')
    # This proves the actual opaque issuer/immutable observation, not that
    # arbitrary market fields are current/usable. The selected-DAG reader
    # checks all detailed source profiles together in one fresh PRE/POST map.
    return True


def inspect_original_futures_market_source_phases(observation,native_facts):
    inspect_original_futures_observation(observation)
    row=_OBSERVATIONS.get(observation)
    if row is None or len(row)!=4:raise ValueError('genuine original market observation required')
    facts=json.loads(row[2]);origin=row[3]
    if facts.get('kind')!='original_futures_market_source_observation_v1' or not origin.get('phase_pairs'):
        raise ValueError('genuine retained native source phase pair required')
    from trading.native_training_qualification import _origin
    target_fn,target_binding=_origin(__name__,'_phase_native_targets')
    if target_fn is not _phase_native_targets:raise ValueError('native target selector alias changed')
    pairs,raw=origin['phase_pairs'];targets=target_fn(facts['phase'],json.loads(raw))
    matches=[pair for pair,target in zip(pairs,targets) if canonical(target)==canonical(native_facts)]
    if not target_binding.matches(target_fn) or len(matches)!=1:raise ValueError('exact allowed native phase payload required')
    inspector,binding=_origin('trading.original_futures_phase_snapshot','inspect_pair')
    result=inspector(matches[0],native_facts)
    if not binding.matches(inspector):raise ValueError('native phase inspection source changed')
    return OriginalFuturesFacts(canonical(result))


def _retain_original_futures_catalog_bootstrap(owner,markets,facts):
    from trading.native_training_qualification import _origin
    compiled={};issuer,binding=_origin('trading.original_futures_market_capture','_CatalogScope.__exit__',compiled=compiled)
    snapshot,snapshot_binding=_origin('trading.original_futures_market_capture','_catalog_snapshot',compiled=compiled)
    frame=inspect.currentframe().f_back;manager=frame.f_locals.get('self')
    if(frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
            or manager is None or manager.owner is not owner or manager.trace.result is not markets
            or manager.trace.facts is not facts or owner['active']is not True
            or(owner['pid'],owner['thread'])!=(os.getpid(),threading.get_ident())
            or owner['exchange'].markets is not markets or facts['reason_codes']
            or facts['method']!='load_markets'or not binding.matches(issuer)or len(_OBSERVATIONS)>=2048):
        raise ValueError('actual original cold native market producer required')
    phase_inspector,phase_binding=_origin('trading.original_futures_phase_snapshot','inspect_pair',compiled=compiled)
    phase_inspector(manager.trace.phase_pair,facts)
    if not phase_binding.matches(phase_inspector):raise ValueError('original catalog phase source changed')
    token=OriginalFuturesObservation(_SEAL)
    origin=dict(kind='original_futures_catalog_bootstrap_internal_v1',host_ref=owner['host_ref'],
        receiver=owner['exchange'],markets=markets,snapshot=snapshot(markets),facts=facts,phase_pair=manager.trace.phase_pair,
        issuer_sha256=binding.sha256,snapshot_sha256=snapshot_binding.sha256)
    _OBSERVATIONS[token]=(os.getpid(),threading.get_ident(),canonical(dict(
        kind='original_futures_catalog_bootstrap_internal_v1',facts_sha256=digest(facts),
        snapshot_sha256=digest(origin['snapshot']))),origin)
    if not snapshot_binding.matches(snapshot):raise ValueError('original cold market snapshot helper changed')
    return token


def _inspect_original_futures_catalog_bootstrap(token,host,exchange):
    from trading.native_training_qualification import _origin
    from bot_utils.thread_exchange import ThreadLocalExchange
    row=_OBSERVATIONS.get(token)
    if(type(token)is not OriginalFuturesObservation or row is None or len(row)!=4
            or row[0]!=os.getpid()or row[3].get('kind')!='original_futures_catalog_bootstrap_internal_v1'):
        raise ValueError('actual retained cold catalogue source required')
    origin=row[3];base=vars(exchange).get('_base')if type(exchange)is ThreadLocalExchange else exchange
    if 'phase_pair' in origin:
        phase_inspector,phase_binding=_origin('trading.original_futures_phase_snapshot','inspect_pair')
        phase_inspector(origin['phase_pair'],origin['facts'])
        if not phase_binding.matches(phase_inspector):raise ValueError('original catalog phase source changed')
    saved=json.loads(row[2])
    if saved['facts_sha256']!=digest(origin['facts'])or saved['snapshot_sha256']!=digest(origin['snapshot']):
        raise ValueError('opaque cold catalogue source DATA changed')
    if(origin['host_ref']()is not host or origin['receiver']is not base
            or getattr(host,'_original_futures_market_bootstrap',None)is not token):
        raise ValueError('same original host/catalogue/native base required')
    compiled={}
    for name,key in(('_CatalogScope.__exit__','issuer_sha256'),('_catalog_snapshot','snapshot_sha256')):
        _,binding=_origin('trading.original_futures_market_capture',name,compiled=compiled)
        if binding.sha256!=origin[key]:raise ValueError('cold catalogue producer source changed')
    return origin


def _retain_original_futures_catalog_clones(token,owner):
    from trading.native_training_qualification import _origin
    issuer,binding=_origin('trading.original_futures_market_capture','finish_original_futures_startup_market')
    frame=inspect.currentframe().f_back;row=_OBSERVATIONS.get(token)
    if(frame.f_code is not issuer.__code__ or frame.f_globals is not issuer.__globals__
            or frame.f_locals.get('owner')is not owner or row is None or len(row)!=4
            or row[:2]!=(os.getpid(),threading.get_ident())or owner['bootstrap']is not token
            or row[3]['host_ref']()is not owner['host_ref']()or not binding.matches(issuer)
            or owner['losses']or owner['local_losses']or len(owner['clone_uses'])>64):
        raise ValueError('actual bounded original startup clone issuer required')
    # DATA references remain in the already sealed catalogue row. They cannot
    # be imported as a new capture or a caller-supplied catalogue observation.
    row[3]['startup_clones']=tuple(dict(item)for item in owner['clone_uses'])
    return row[3]


def validate_original_futures_market_source(facts):
    from trading.native_training_qualification import _origin
    function,binding=_origin('trading.original_futures_market_capture','validate_original_futures_market_source')
    result=function(facts)
    if not binding.matches(function):raise ValueError('fresh original FUTURES market validator required')
    return result


_ADMIN_ACTIVE = threading.local()
_ADMIN_PENDING = WeakKeyDictionary()


class _FuturesAdminTicket:
    __slots__ = ('finish', 'binding', '__weakref__')

    def __new__(cls, seal, finish, binding):
        if seal is not _SEAL:
            raise TypeError('original FUTURES admin issuer required')
        value = object.__new__(cls)
        value.finish = finish
        value.binding = binding
        return value


def _admin_flags():
    return dict(source_authority_verified=False, account_truth_verified=False,
        paid_fee_knownness_verified=False, cash_label_qualified=False,
        serving_authorized=False, fill_verified=False, quantity_verified=False,
        funding_knownness_verified=False, training_qualified=False)


def _admin_group():
    from trading.native_training_qualification import _origin
    matcher, _matcher_binding = _origin('trading.loaded_code_identity', 'FrozenFunction.matches')
    matcher_code = matcher.__code__; matcher_globals = matcher.__globals__
    matcher_class = matcher_globals.get('FrozenFunction')
    matcher_module = sys.modules.get('trading.loaded_code_identity')
    matcher_defaults = matcher.__defaults__; matcher_kwdefaults = matcher.__kwdefaults__
    if (matcher_module is None or vars(matcher_module) is not matcher_globals
            or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
            or matcher_defaults is not None or matcher_kwdefaults is not None or matcher.__closure__ is not None):
        raise ValueError('original admin matcher source/metadata required')
    def checked_match(binding, target):
        if (sys.modules.get('trading.loaded_code_identity') is not matcher_module
                or vars(matcher_module) is not matcher_globals or matcher_globals.get('FrozenFunction') is not matcher_class
                or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                or matcher.__globals__ is not matcher_globals or matcher.__defaults__ is not matcher_defaults
                or matcher.__kwdefaults__ is not matcher_kwdefaults or matcher.__closure__ is not None
                or type(binding) is not matcher_class):
            raise ValueError('held original admin matcher changed before invocation')
        return matcher(binding, target)
    specs = {
        'entry': ('core.futures_bot_scan', 'FuturesScanMixin._try_open_trade'),
        'leaf': ('trading.original_close_capture', 'invoke_native_close_leaf'),
        'leverage': ('config.exchange_config', 'try_set_leverage'),
        'must': ('config.exchange_config', 'must_set_leverage'),
        'margin': ('config.exchange_config', 'safe_set_margin_mode'),
        'budget': ('bot_utils.api_budget', 'try_consume_api_call'),
        'throttle': ('config.exchange_config', '_throttle_admin'),
        'admin_endpoint': ('config.exchange_config', '_admin_budget_endpoint'),
        'admin_pause': ('config.exchange_config', '_admin_pause'),
        'admin_throttle_wait': ('config.exchange_config', '_throttle_admin_bounded'),
        'admin_reservation': ('config.exchange_config', '_reserve_admin_call'),
        'budget_policy': ('bot_utils.api_budget', '_durable_endpoint_policy'),
        'claim': ('core.database', 'claim_symbol_for_entry'),
        'service': ('core.original_futures_capture_service', 'OriginalFuturesCaptureService._on_observation'),
        'factory': ('core.original_futures_capture_service', 'OriginalFuturesCaptureService._runtime_capture'),
        'enable': ('core.original_futures_capture_service', 'OriginalFuturesCaptureService.enable_entry_admin_capture'),
        'feature_owner': ('core.original_futures_capture_service', 'OriginalFuturesCaptureService._on_feature'),
        'finance_state': ('trading.native_finance_capture', '_state'),
        'owner_state': ('trading.native_owner_write_capture', '_state'),
        'owner_observations': ('trading.native_owner_write_capture', 'native_owner_write_observations'),
        'owner_inspect': ('trading.native_owner_write_journal', 'inspect_native_owner_write_observation'),
        'journal': ('trading.native_finance_journal', 'inspect_native_finance_journal'),
        'receiver': ('trading.original_futures_public_capture', '_source_receiver'),
        'router': ('trading.spot_cash_native_collect', '_receiver'),
        'same_lease': ('trading.spot_cash_native_collect', '_same_lease'),
        'transport': ('trading.spot_cash_native_collect', '_futures_private_bindings'),
        'canonical': ('trading.original_persistence_receipts', 'canonical'),
        'digest': ('trading.original_persistence_receipts', 'digest'),
        'matches': ('trading.loaded_code_identity', 'FrozenFunction.matches'),
        'ticket': (__name__, '_FuturesAdminTicket.__new__'),
        'invoke': (__name__, 'OriginalFuturesRuntimeCapture.invoke_entry'),
        'capture_matches': (__name__, 'OriginalFuturesRuntimeCapture._matches'),
    }
    for name in ('_admin_flags', '_admin_group', '_admin_frames', '_admin_request',
            '_admin_owner', '_admin_receiver', '_admin_implicit', '_admin_post', '_admin_inspect',
            'begin_original_futures_entry_admin_call', 'finish_original_futures_entry_admin_call',
            'validate_original_futures_entry_admin', 'inspect_original_futures_entry_admin_owner',
            'inspect_original_futures_observation', '_publish', '_base', '_sample', '_interval'):
        specs[name] = (__name__, name)
    functions = {}; bindings = {'_match': checked_match}; profiles = {}; compiled = {}
    for key, role in specs.items():
        function, binding = _origin(*role, compiled=compiled)
        if role[0] == __name__ and '.' not in role[1] and globals().get(role[1]) is not function:
            raise ValueError('original FUTURES admin helper alias changed')
        if key in ('canonical', 'digest') and globals().get(key) is not function:
            raise ValueError('original FUTURES admin codec alias changed')
        functions[key] = function; bindings[key] = binding; profiles[key] = binding.sha256
    if functions['budget'].__globals__.get('_durable_endpoint_policy') is not functions['budget_policy']:
        raise ValueError('actual original admin SQL policy alias changed')
    return functions, bindings, profiles


def _admin_frames(value, leaf, helper, role, functions):
    """The complete direct chain, not an ancestor search or an asserted caller."""
    capture = value['capture']
    expected = functions['leaf']
    if (leaf.f_code is not expected.__code__ or leaf.f_globals is not expected.__globals__
            or leaf.f_back is not helper or leaf.f_locals.get('role') != role
            or leaf.f_locals.get('session') is not None):
        raise ValueError('actual original admin leaf frame required')
    key = 'leverage' if role == 'exchange.set_leverage' else 'margin'
    expected = functions[key]
    if helper.f_code is not expected.__code__ or helper.f_globals is not expected.__globals__:
        raise ValueError('actual original admin helper frame required')
    parent = helper.f_back
    if key == 'leverage':
        expected = functions['must']
        if parent.f_code is not expected.__code__ or parent.f_globals is not expected.__globals__:
            raise ValueError('direct original must-set caller required')
        entry = parent.f_back
    else:
        entry = parent
    expected = functions['entry']; wrapper = entry.f_back
    if (entry.f_code is not expected.__code__ or entry.f_globals is not expected.__globals__
            or entry.f_locals.get('self') is not capture.host or value['function'] is not expected
            or wrapper.f_code is not functions['invoke'].__code__
            or wrapper.f_globals is not functions['invoke'].__globals__
            or wrapper.f_locals.get('self') is not capture
            or wrapper.f_locals.get('invocation') is not value
            or _CURRENT.get() is not value or vars(_ADMIN_ACTIVE).get('capture') is not capture):
        raise ValueError('direct original FUTURES invocation required')
    local = entry.f_locals
    entry_id = local.get('entry_id'); full = local.get('symbol_full'); base = local.get('sym')
    direction = local.get('direction'); cid = local.get('_cid')
    if (type(entry_id) is not str or not 0 < len(entry_id) <= 64
            or type(base) is not str or not 0 < len(base) <= 40 or '/' in base
            or type(full) is not str or full != base + '/USDT:USDT'
            or type(direction) is not str or direction not in ('LONG', 'SHORT')
            or type(cid) is not str or not 0 < len(cid) <= 128
            or capture.context.generation not in (None, entry_id)
            or entry_id not in value['features'] or entry_id not in value['decisions']
            or local.get('entry_claim_attempted') is not True
            or local.get('must_set_leverage') is not functions['must']
            or local.get('safe_set_margin_mode') is not functions['margin']
            or local.get('claim_symbol_for_entry') is not functions['claim']
            or helper.f_globals.get('invoke_native_close_leaf') is not functions['leaf']
            or helper.f_globals.get('try_consume_api_call') is not functions['budget']
            or helper.f_globals.get('_throttle_admin') is not functions['throttle']
            or helper.f_globals.get('ApiCallReservation') is not functions['budget'].__globals__.get('ApiCallReservation')
            or (key == 'leverage' and parent.f_globals.get('try_set_leverage') is not functions['leverage'])):
        raise ValueError('current original Entry operands and helper aliases required')
    for alias, name in (('_admin_budget_endpoint','admin_endpoint'),
            ('_admin_pause','admin_pause'), ('_throttle_admin_bounded','admin_throttle_wait'),
            ('_reserve_admin_call','admin_reservation')):
        if helper.f_globals.get(alias) is not functions[name]:
            raise ValueError('actual original admin wait/budget helper alias changed')
    if functions['budget'].__globals__.get('_durable_endpoint_policy') is not functions['budget_policy']:
        raise ValueError('actual original admin SQL policy alias changed')
    for frame in (helper, parent) if key == 'leverage' else (helper,):
        if frame.f_locals.get('shutdown_event') is not vars(capture.host).get('_shutdown_event'):
            raise ValueError('actual original admin shutdown event differs')
    for frame in (helper, parent) if key == 'leverage' else (helper,):
        if frame.f_locals.get('ex') is not capture.exchange or frame.f_locals.get('symbol') != full:
            raise ValueError('actual original helper exchange/symbol differs')
    if key == 'leverage':
        for name in ('leverage', 'direction', 'margin_mode'):
            operand = local.get(name); forwarded = parent.f_locals.get(name)
            if type(operand) not in (int, float, str) or type(forwarded) is not type(operand) or forwarded != operand:
                raise ValueError('actual original must-set input operand differs')
    return entry


def _admin_request(entry, helper, role, args, kwargs):
    """Project original normalized operands; no bool/foreign comparison coercion."""
    if (type(args) is not tuple or type(kwargs) is not dict or len(kwargs) > 1
            or any(type(key) is not str for key in kwargs)):
        raise ValueError('exact original admin operands required')
    local = entry.f_locals; actual = helper.f_locals
    source = local.get('leverage'); mode = local.get('margin_mode'); direction = local['direction']
    if type(source) not in (int, float, str) or (type(source) is str and len(source) > 64):
        raise ValueError('bounded original leverage operand required')
    number = float(source.strip() if type(source) is str else source)
    if not math.isfinite(number) or number <= 0 or type(mode) is not str:
        raise ValueError('finite original admin operand required')
    normalized_mode = mode.strip().lower()
    if (normalized_mode not in ('isolated', 'cross') or type(actual.get('direction')) is not str
            or actual['direction'] != direction):
        raise ValueError('original admin mode/side differs')
    params = actual.get('params')
    if type(params) is not dict or len(params) > 2 or any(type(k) is not str for k in params):
        raise ValueError('closed original admin params required')
    if any(type(v) not in (int, float, str) for v in params.values()):
        raise ValueError('exact original scalar admin params required')
    if role == 'exchange.set_leverage':
        effective = int(number) if number.is_integer() else number
        allowed = ({'openType': 2 if normalized_mode == 'cross' else 1,
                    'positionType': 2 if direction == 'SHORT' else 1},
                   {'mgnMode': normalized_mode}, {'marginCoin': 'USDT'}, {})
        if (actual.get('margin_mode') != normalized_mode or type(actual.get('leverage')) is not type(effective)
                or actual['leverage'] != effective or len(args) != 2
                or type(args[0]) is not type(effective) or args[0] != effective
                or canonical(params) not in tuple(canonical(item) for item in allowed)
                or type(actual.get('_retry')) is not int or not 0 <= actual['_retry'] < 4):
            raise ValueError('original normalized leverage attempt differs')
        if params:
            if set(kwargs) != {'params'} or kwargs['params'] is not params:
                raise ValueError('actual leverage params object required')
        elif kwargs:
            raise ValueError('original empty leverage dispatch required')
        retry = actual['_retry']; reservation = actual.get('leverage_reservation')
    elif role == 'exchange.set_margin_mode':
        # Preserve the original helper's distinct int(source) normalization.
        source_for_int = source.strip() if type(source) is str else source
        try: effective = int(source_for_int)
        except (TypeError, ValueError): effective = source_for_int
        expected = dict(leverage=effective, direction=direction.lower())
        if (actual.get('mode') != normalized_mode or len(args) != 2 or type(args[0]) is not str or args[0] != normalized_mode
                or canonical(params) != canonical(expected) or set(kwargs) != {'params'}
                or kwargs['params'] is not params or actual.get('native_request') is not None):
            raise ValueError('original normalized margin attempt differs')
        retry = 0; reservation = actual.get('margin_reservation')
    else:
        raise ValueError('generated/unsupported native setter has no admin source qualification')
    reservation_type = helper.f_globals.get('ApiCallReservation')
    if (type(reservation_type) is not type or type(reservation) is not reservation_type
            or actual.get('request_issued') is not True or type(args[1]) is not str
            or args[1] != local['symbol_full']):
        raise ValueError('actual budget reservation and issued admin request required')
    return dict(symbol=args[1], direction=direction, margin_mode=normalized_mode,
        leverage_source=dict(type=type(source).__name__, value=source), effective_leverage=effective,
        params=dict(params), retry=retry)


def _admin_owner(value, entry, functions):
    from types import MethodType, ModuleType
    capture = value['capture']; host = capture.host; callback = capture.callbacks[1]
    observer = functions['service']; service_class = observer.__globals__.get('OriginalFuturesCaptureService')
    if type(callback) is not MethodType or callback.__func__ is not observer or type(callback.__self__) is not service_class:
        raise ValueError('actual opted-in FUTURES service required')
    cross = sys.modules.get('trading.original_cross_runtime_capture')
    if cross is not None:
        if type(cross) is not ModuleType or type(vars(cross).get('_CURRENT')) is not ContextVar:
            raise ValueError('ambiguous existing runtime capture context')
        if vars(cross)['_CURRENT'].get() is not None:
            raise ValueError('simultaneous CROSS owner cannot qualify FUTURES admin evidence')
    service = callback.__self__; operation = service._operation
    if (vars(service).get('_entry_admin_capture_enabled') is not True
            or type(service)._runtime_capture is not functions['factory']
            or type(service)._on_feature is not functions['feature_owner']
            or type(service).enable_entry_admin_capture is not functions['enable']
            or service.host is not host or operation is None
            or operation.feature_capture is not capture or operation.context is not capture.context
            or capture.entry_admin_enabled is not True or type(capture) is not OriginalFuturesRuntimeCapture
            or not functions['capture_matches'](capture) or host.simulation is not False
            or capture.context.scope['mode'] != 'LIVE' or capture.context.scope['venue'] != 'binanceusdm'):
        raise ValueError('actual current LIVE FUTURES service operation required')
    finance_active = functions['finance_state'].__globals__.get('_ACTIVE')
    owner_active = functions['owner_state'].__globals__.get('_ACTIVE')
    if type(finance_active) is not ContextVar or type(owner_active) is not ContextVar:
        raise ValueError('actual owner/finance contexts required')
    owner_session = owner_active.get(); finance_session = finance_active.get()
    fs = functions['finance_state'](finance_session); own = functions['owner_state'](owner_session)
    if (fs['closed'] or own['closed'] or fs['overflow'] or own['overflow']
            or fs['host'] is not host or own['host'] is not host
            or fs['connection'] is not own['connection'] or fs['connection'].in_transaction
            or fs['futures_owner_capability'] is not own['capability']
            or fs['receipt_context'] is not capture.context or finance_session is not operation.finance_session
            or service.connection is not fs['connection'] or service.journal_capability is not fs['capability']
            or service.owner_journal_capability is not own['capability']):
        raise ValueError('current original idle owner/finance sessions required')
    expected = dict(capture.context.scope, entry_id=entry.f_locals['entry_id'],
        symbol=entry.f_locals['sym'], direction=entry.f_locals['direction'])
    if canonical(own['native_scope']) != canonical(expected):
        raise ValueError('actual owner generation differs from admin Entry')
    observations = functions['owner_observations'](owner_session)
    if type(observations) is not tuple or len(observations) != 1:
        raise ValueError('one genuine owner COMMIT observation required before admin call')
    facts = functions['owner_inspect'](observations[0]).to_native()
    registration = functions['journal'](fs['capability'], connection=fs['connection']).to_native()
    keys = ('generation_id', 'registration_ref', 'registry_namespace_sha256', 'database_identity', 'registry_identity')
    stable = {key: registration[key] for key in keys}
    if (facts['commit_ack_observation']['first_ack_verified'] is not True
            or canonical(facts['native_scope']) != canonical(expected)
            or canonical({key: facts['generation_registration'][key] for key in keys}) != canonical(stable)):
        raise ValueError('genuine owner FirstACK and finance generation required')
    return dict(service=service, operation=operation, owner_session=owner_session,
        finance_session=finance_session, owner=observations[0], owner_sha256=digest(facts),
        connection=fs['connection'], capability=fs['capability'], owner_capability=own['capability'],
        registration=stable)


def _admin_implicit(receiver, role, match):
    """Bind the two existing linear POST descriptors, without invoking a route."""
    import ast
    from hashlib import sha256
    from pathlib import Path
    from types import FunctionType, MethodType
    from trading.native_training_qualification import _origin
    name, path = {'exchange.set_leverage': ('fapiPrivatePostLeverage', 'leverage'),
        'exchange.set_margin_mode': ('fapiPrivatePostMarginType', 'marginType')}[role]
    ctor, ctor_binding = _origin('ccxt.base.types', 'Entry.__init__')
    getter, getter_binding = _origin('ccxt.base.types', 'Entry.__get__')
    klass = ctor.__globals__.get('Entry')
    if type(klass) is not type or vars(klass).get('__init__') is not ctor or vars(klass).get('__get__') is not getter:
        raise ValueError('original implicit Entry class/source required')
    entry = inspect.getattr_static(receiver, name, None)
    owners = [owner for owner in type(receiver).__mro__ if vars(owner).get(name) is entry]
    if type(entry) is not klass or not owners:
        raise ValueError('actual original setter Entry descriptor required')
    owner = owners[0]; module_name = owner.__module__
    if module_name not in ('ccxt.abstract.binance', 'ccxt.abstract.binanceusdm') or owner.__name__ != 'ImplicitAPI':
        raise ValueError('supported original setter Entry namespace required')
    module = sys.modules.get(module_name)
    if module is None or vars(module).get('ImplicitAPI') is not owner or vars(module).get('Entry') is not klass:
        raise ValueError('actual implicit Entry namespace alias differs')
    with Path(module.__file__).resolve(strict=True).open('rb') as stream:
        raw = stream.read(2 * 1024 * 1024 + 1)
    if len(raw) > 2 * 1024 * 1024:
        raise ValueError('bounded original setter Entry source required')
    classes = [node for node in ast.parse(raw).body if type(node) is ast.ClassDef and node.name == 'ImplicitAPI']
    if len(classes) != 1:
        raise ValueError('unique original setter Entry source class required')
    calls = [node.value for node in classes[0].body if type(node) is ast.Assign
        and any(type(target) is ast.Name and target.id == name for target in node.targets)]
    metadata = [path, 'fapiPrivate', 'POST', {'cost': 1}]
    if (len(calls) != 1 or type(calls[0]) is not ast.Call or type(calls[0].func) is not ast.Name
            or calls[0].func.id != 'Entry' or calls[0].keywords or len(calls[0].args) != 4
            or canonical([ast.literal_eval(arg) for arg in calls[0].args]) != canonical(metadata)):
        raise ValueError('original setter Entry route/weight literal differs')
    function = entry.unbound_method
    if (canonical([entry.path, entry.api, entry.method, entry.config]) != canonical(metadata)
            or type(function) is not FunctionType or function.__globals__ is not ctor.__globals__
            or function.__qualname__ != 'Entry.__init__.<locals>.unbound_method'
            or not any(code is function.__code__ for code in ctor.__code__.co_consts)
            or function.__code__.co_freevars != ('self',) or function.__closure__ is None
            or len(function.__closure__) != 1 or function.__closure__[0].cell_contents is not entry
            or not match(ctor_binding, ctor) or not match(getter_binding, getter)):
        raise ValueError('original setter Entry closure/source differs')
    bound = getattr(receiver, name)
    if type(bound) is not MethodType or bound.__self__ is not receiver or bound.__func__ is not function:
        raise ValueError('original setter Entry receiver differs')
    return dict(source=sha256(raw).hexdigest(), ctor=ctor_binding.sha256,
        getter=getter_binding.sha256, route=digest(metadata)), (entry, function, ctor, getter)


def _admin_receiver(exchange, native, role, symbol, functions, match):
    from types import FunctionType, MethodType
    from trading.native_training_qualification import _origin
    if type(native) is not MethodType or role not in ('exchange.set_leverage', 'exchange.set_margin_mode'):
        raise ValueError('source-supported bound setter required')
    receiver, _, _, receiver_function, receiver_sha = functions['receiver'](exchange)
    if inspect.getattr_static(receiver, 'id', None) != 'binanceusdm' or native.__self__ is not receiver:
        raise ValueError('existing supported native admin receiver required')
    current, lease, router_profiles = functions['router'](exchange)
    if current is not receiver:
        raise ValueError('actual admin TLS receiver differs')
    name = role.split('.', 1)[1]; function = native.__func__
    module = function.__module__; qualname = function.__qualname__
    if (type(module) is not str or module not in ('ccxt.binance', 'ccxt.binanceusdm')
            or type(qualname) is not str or qualname != module.rsplit('.', 1)[1] + '.' + name
            or inspect.getattr_static(receiver, name, None) is not function):
        raise ValueError('original supported setter method source required')
    actual, binding = _origin(module, qualname)
    if actual is not function or not match(binding, function):
        raise ValueError('original SDK setter source changed')
    auth = tuple((key, inspect.getattr_static(receiver, key, None)) for key in ('apiKey', 'secret', 'password', 'uid'))
    if any(type(item) not in (str, type(None)) for _, item in auth):
        raise ValueError('immutable native authentication object identities required')
    _, transport_profiles, transport_targets, _, _ = functions['transport'](receiver)
    # The supported setters choose these linear routes from actual market and
    # option DATA. A portfolio-margin route remains explicitly unsupported.
    markets = inspect.getattr_static(receiver, 'markets', None)
    market = markets.get(symbol) if type(markets) is dict else None
    if (type(market) is not dict or market.get('symbol') != symbol
            or market.get('base') != symbol.removesuffix('/USDT:USDT')
            or market.get('quote') != 'USDT' or market.get('settle') != 'USDT'
            or market.get('linear') is not True or market.get('contract') is not True
            or type(market.get('id')) is not str or not 0 < len(market['id']) <= 80):
        raise ValueError('actual original linear USDT setter market required')
    options = inspect.getattr_static(receiver, 'options', None)
    if type(options) is not dict:
        raise ValueError('actual original setter options required')
    method_options = options.get('setLeverage', {})
    if type(method_options) is not dict:
        raise ValueError('supported original setter option shape required')
    for data in (options, method_options):
        for key in ('papi', 'portfolioMargin'):
            if data.get(key) is not None and data[key] is not False:
                raise ValueError('portfolio-margin setter route is unsupported')
    routing = canonical(dict(symbol=symbol, native_symbol=market['id'], base=market['base'],
        quote=market['quote'], settle=market['settle'], linear=market['linear'], contract=market['contract'],
        options={key: options.get(key) for key in ('papi', 'portfolioMargin')},
        method_options={key: method_options.get(key) for key in ('papi', 'portfolioMargin')}))
    setter_profiles = {}; setter_targets = []
    for name in ('load_markets', 'market', 'handle_option_and_params_2', 'extend', 'safe_bool'):
        method = getattr(receiver, name, None)
        if name == 'extend':
            descriptor = inspect.getattr_static(receiver, name, None)
            if type(method) is not FunctionType or type(descriptor) is not staticmethod or descriptor.__func__ is not method:
                raise ValueError('original static setter dependency required')
            target = method
        else:
            if type(method) is not MethodType or method.__self__ is not receiver:
                raise ValueError('unsupported wrapped setter dependency')
            target = method.__func__
        if target.__module__ not in ('ccxt.base.exchange', 'ccxt.binance'):
            raise ValueError('original setter dependency module required')
        current, frozen = _origin(target.__module__, target.__qualname__)
        if current is not target or not match(frozen, target):
            raise ValueError('original setter dependency changed')
        setter_profiles[name] = frozen.sha256; setter_targets.append(target)
    implicit_profiles, implicit_targets = functions['_admin_implicit'](receiver, role, match)
    return dict(receiver=receiver, lease=lease, router_profiles=router_profiles, auth=auth,
        transport_profiles=transport_profiles, transport_targets=transport_targets,
        implicit_profiles=implicit_profiles, implicit_targets=implicit_targets,
        routing=routing, setter_profiles=setter_profiles, setter_targets=tuple(setter_targets),
        function=function, binding=binding, receiver_function=receiver_function, receiver_sha=receiver_sha,
        profile=dict(module=module, qualname=qualname, manifest_sha256=binding.sha256))


def _admin_post(row):
    # Check held mutable function objects BEFORE consuming any held checker.
    functions = row['functions']; bindings = row['bindings']
    # Historical 45-key records remain DATA; only the current closed runtime
    # group can qualify an opaque observation through PRE/POST/inspection.
    if (len(row['profiles']) != 50 or set(row['profiles']) != set(functions)
            or any(name not in functions for name in ('admin_endpoint', 'admin_pause',
                'admin_throttle_wait', 'admin_reservation', 'budget_policy'))):
        raise ValueError('current original admin runtime profile required')
    if functions['budget'].__globals__.get('_durable_endpoint_policy') is not functions['budget_policy']:
        raise ValueError('actual original admin SQL policy alias changed')
    for key, function in functions.items():
        if not bindings['_match'](bindings[key], function):
            raise ValueError('held admin checker changed before POST call')
    after, after_bindings, profiles = functions['_admin_group']()
    if profiles != row['profiles'] or any(after[key] is not function for key, function in functions.items()):
        raise ValueError('admin source/alias/default POST differs')
    return after, after_bindings, profiles


def begin_original_futures_entry_admin_call(role, native_function, args, kwargs, actual_leaf_caller_frame):
    value = _CURRENT.get()
    if (type(value) is not dict or vars(_ADMIN_ACTIVE).get('capture') is not value.get('capture')
            or type(value.get('capture')) is not OriginalFuturesRuntimeCapture
            or value['capture'].entry_admin_enabled is not True):
        return None
    if type(role) is not str or role not in ('exchange.set_leverage', 'exchange.set_margin_mode'):
        return None  # No generated MEXC method or unsupported SDK authority.
    if len(_ADMIN_PENDING) >= 64 or value['capture'].counts.get('admin_attempts', 0) >= 64:
        raise ValueError('bounded original admin invocation registry full')
    functions, bindings, profiles = _admin_group()
    leaf = inspect.currentframe().f_back
    try:
        entry = functions['_admin_frames'](value, leaf, actual_leaf_caller_frame, role, functions)
        request = functions['_admin_request'](entry, actual_leaf_caller_frame, role, args, kwargs)
        owner = functions['_admin_owner'](value, entry, functions)
        receiver = functions['_admin_receiver'](value['capture'].exchange, native_function, role, entry.f_locals['symbol_full'], functions, bindings['_match'])
        row = dict(functions=functions, bindings=bindings, profiles=profiles, value=value,
            context=value['capture'].context, entry_invocation_id=value['identity'],
            role=role, native=native_function, args=args, kwargs=kwargs, request=canonical(request),
            owner=owner, receiver=receiver, pid=os.getpid(), thread=threading.get_ident(),
            entry_frame_id=id(entry), helper_frame_id=id(actual_leaf_caller_frame), leaf_frame_id=id(leaf),
            subject=(entry.f_locals['entry_id'], entry.f_locals['symbol_full'], entry.f_locals['direction'], entry.f_locals['_cid']))
        if not bindings['_match'](bindings['_admin_post'], functions['_admin_post']):
            raise ValueError('held admin PRE checker changed before call')
        functions['_admin_post'](row)
        row['before'] = functions['_sample'](); row['start'] = time.monotonic_ns()
        if functions['owner_inspect'](owner['owner']).to_native()['commit_ack_observation']['monotonic_after_ns'] > row['start']:
            raise ValueError('owner FirstACK must precede actual admin call')
        value['capture'].counts['admin_attempts'] = value['capture'].counts.get('admin_attempts', 0) + 1
        row['ordinal'] = value['capture'].counts['admin_attempts']
        ticket = _FuturesAdminTicket(_SEAL, functions['finish_original_futures_entry_admin_call'], bindings['finish_original_futures_entry_admin_call'])
        _ADMIN_PENDING[ticket] = row
        return ticket
    finally:
        del leaf


def finish_original_futures_entry_admin_call(ticket, *, result=None, error=None):
    # No SDK response projection: a returned setter is NOT an account ACK/fill.
    if type(ticket) is not _FuturesAdminTicket:
        return None
    row = _ADMIN_PENDING.pop(ticket, None)
    if row is None:
        raise ValueError('fresh one-shot original admin ticket required')
    leaf = inspect.currentframe().f_back
    try:
        functions = row['functions']; value = row['value']
        if (row['pid'], row['thread']) != (os.getpid(), threading.get_ident()) or _CURRENT.get() is not value:
            raise ValueError('same original admin actor required')
        if value['capture'].context is not row['context'] or value['identity'] != row['entry_invocation_id']:
            raise ValueError('same original admin operation/invocation generation required')
        if not row['bindings']['_match'](row['bindings']['_admin_post'], functions['_admin_post']):
            raise ValueError('held admin POST checker changed')
        functions['_admin_post'](row)
        helper = leaf.f_back
        entry = functions['_admin_frames'](value, leaf, helper, row['role'], functions)
        if ((id(entry), id(helper), id(leaf)) != (row['entry_frame_id'], row['helper_frame_id'], row['leaf_frame_id'])
                or leaf.f_locals.get('native_function') is not row['native']
                or leaf.f_locals.get('args') is not row['args'] or leaf.f_locals.get('options') is not row['kwargs']
                or (entry.f_locals['entry_id'], entry.f_locals['symbol_full'], entry.f_locals['direction'], entry.f_locals['_cid']) != row['subject']
                or canonical(functions['_admin_request'](entry, helper, row['role'], row['args'], row['kwargs'])) != row['request']):
            raise ValueError('original admin invocation/operands changed during call')
        owner = functions['_admin_owner'](value, entry, functions)
        for key in ('service', 'operation', 'owner_session', 'finance_session', 'owner', 'connection', 'capability', 'owner_capability'):
            if owner[key] is not row['owner'][key]:
                raise ValueError('original admin owner/session changed during call')
        if canonical(owner['registration']) != canonical(row['owner']['registration']) or owner['owner_sha256'] != row['owner']['owner_sha256']:
            raise ValueError('original admin owner generation changed')
        receiver = functions['_admin_receiver'](value['capture'].exchange, row['native'], row['role'], row['subject'][1], functions, row['bindings']['_match'])
        before = row['receiver']
        if (receiver['receiver'] is not before['receiver'] or receiver['function'] is not before['function']
                or receiver['profile'] != before['profile'] or receiver['router_profiles'] != before['router_profiles']
                or receiver['receiver_function'] is not before['receiver_function'] or receiver['receiver_sha'] != before['receiver_sha']
                or receiver['transport_profiles'] != before['transport_profiles']
                or len(receiver['transport_targets']) != len(before['transport_targets'])
                or any(a is not b for a, b in zip(receiver['transport_targets'], before['transport_targets']))
                or receiver['implicit_profiles'] != before['implicit_profiles']
                or any(a is not b for a, b in zip(receiver['implicit_targets'], before['implicit_targets'], strict=True))
                or receiver['routing'] != before['routing'] or receiver['setter_profiles'] != before['setter_profiles']
                or any(a is not b for a, b in zip(receiver['setter_targets'], before['setter_targets'], strict=True))
                or not functions['same_lease'](receiver['lease'], before['lease'])
                or any(left[1] is not right[1] for left, right in zip(receiver['auth'], before['auth']))):
            raise ValueError('original admin receiver/auth/TLS continuity changed')
        if error is not None and not isinstance(error, BaseException):
            raise ValueError('original native exception object required')
        facts = functions['_base'](value, entry, 'original_futures_entry_admin_observation_v1', functions['_interval'](row['start'], row['before']))
        helper_name = 'leverage' if row['role'] == 'exchange.set_leverage' else 'margin'
        helper_fn = functions[helper_name]
        facts.update(client_id_sha256=digest(row['subject'][3]), ordinal=row['ordinal'], role=row['role'],
            request=json.loads(row['request']), request_sha256=digest(json.loads(row['request'])),
            outcome='returned' if error is None else 'raised',
            error_kind=None if error is None else ('ordinary_exception' if isinstance(error, Exception) else 'control_exception'),
            helper_loaded=dict(module=helper_fn.__module__, qualname=helper_fn.__qualname__, manifest_sha256=row['profiles'][helper_name]),
            callee_loaded=receiver['profile'], source_profiles=row['profiles'],
            owner_observation_sha256=owner['owner_sha256'], verification_flags=functions['_admin_flags']())
        origin = dict(kind='original_futures_entry_admin_origin_v1', functions=functions, bindings=row['bindings'],
            profiles=row['profiles'], host=ref(value['capture'].host), state=ref(value['capture'].state),
            public=ref(value['capture'].exchange), receiver=receiver, owner=owner['owner'],
            connection=owner['connection'], capability=owner['capability'], owner_capability=owner['owner_capability'],
            registration=owner['registration'], facts_sha256=digest(facts), token=None)
        if not row['bindings']['_match'](row['bindings']['_admin_post'], functions['_admin_post']):
            raise ValueError('held admin POST checker changed before publication')
        functions['_admin_post'](row)
        if not row['bindings']['_match'](row['bindings']['_publish'], functions['_publish']):
            raise ValueError('held original admin publisher changed before call')
        return functions['_publish'](value, facts, native_origin=origin)
    finally:
        row.clear()
        del leaf


def _admin_inspect(origin, facts):
    if type(origin) is not dict or origin.get('kind') != 'original_futures_entry_admin_origin_v1':
        raise ValueError('genuine original admin origin required')
    functions = origin['functions']; bindings = origin['bindings']
    if functions['budget'].__globals__.get('_durable_endpoint_policy') is not functions['budget_policy']:
        raise ValueError('actual original admin SQL policy alias changed')
    for key, function in functions.items():
        if not bindings['_match'](bindings[key], function):
            raise ValueError('held admin inspection checker changed')
    functions['_admin_post'](origin)
    if not bindings['_match'](bindings['validate_original_futures_entry_admin'], functions['validate_original_futures_entry_admin']):
        raise ValueError('held original admin validator changed before call')
    functions['validate_original_futures_entry_admin'](facts)
    if digest(facts) != origin['facts_sha256'] or facts['source_profiles'] != origin['profiles']:
        raise ValueError('original admin fact/source binding differs')
    host = origin['host']()
    if (host is None or host.ex is not origin['public']() or host.state is not origin['state']()
            or host.BOT_NAME != 'FUTURES' or host.simulation is not False
            or host.state._is_futures is not True or host.state._bot_name != 'FUTURES'):
        raise ValueError('actual admin host generation changed')
    from types import MethodType
    before = origin['receiver']
    actual = functions['_admin_receiver'](host.ex, MethodType(before['function'], before['receiver']), facts['role'], facts['symbol'], functions, bindings['_match'])
    if (actual['receiver'] is not before['receiver'] or actual['function'] is not before['function']
            or actual['profile'] != before['profile'] or actual['router_profiles'] != before['router_profiles']
            or actual['receiver_function'] is not before['receiver_function'] or actual['receiver_sha'] != before['receiver_sha']
            or actual['transport_profiles'] != before['transport_profiles']
            or len(actual['transport_targets']) != len(before['transport_targets'])
            or any(a is not b for a, b in zip(actual['transport_targets'], before['transport_targets']))
            or actual['implicit_profiles'] != before['implicit_profiles']
            or any(a is not b for a, b in zip(actual['implicit_targets'], before['implicit_targets'], strict=True))
            or actual['routing'] != before['routing'] or actual['setter_profiles'] != before['setter_profiles']
            or any(a is not b for a, b in zip(actual['setter_targets'], before['setter_targets'], strict=True))
            or not functions['same_lease'](actual['lease'], before['lease'])
            or any(left[1] is not right[1] for left, right in zip(actual['auth'], before['auth']))):
        raise ValueError('original admin receiver/auth continuity changed')
    owner = functions['owner_inspect'](origin['owner']).to_native()
    if (digest(owner) != facts['owner_observation_sha256']
            or owner['commit_ack_observation']['first_ack_verified'] is not True
            or owner['commit_ack_observation']['monotonic_after_ns'] > facts['observed_interval']['monotonic_before_ns']
            or canonical(owner['native_scope']) != canonical(dict(facts['scope'], entry_id=facts['entry_id'],
                symbol=facts['symbol'].removesuffix('/USDT:USDT'), direction=facts['direction']))):
        raise ValueError('genuine admin owner FirstACK/generation differs')
    registration = functions['journal'](origin['capability'], connection=origin['connection']).to_native()
    if any(canonical(registration[key]) != canonical(value) for key, value in origin['registration'].items()):
        raise ValueError('original admin finance registration changed')
    if not bindings['_match'](bindings['_admin_post'], functions['_admin_post']):
        raise ValueError('held admin inspection POST checker changed before call')
    functions['_admin_post'](origin)
    return OriginalFuturesFacts(canonical(facts))


def inspect_original_futures_entry_admin_owner(observation, owner_observation):
    """Join held opaque objects, never a serialized owner digest alone."""
    from trading.native_training_qualification import _origin
    inspector, binding = _origin(__name__, 'inspect_original_futures_observation')
    matcher, _matcher_binding = _origin('trading.loaded_code_identity', 'FrozenFunction.matches')
    matcher_code = matcher.__code__; matcher_globals = matcher.__globals__
    matcher_class = matcher_globals.get('FrozenFunction')
    matcher_module = sys.modules.get('trading.loaded_code_identity')
    matcher_defaults = matcher.__defaults__; matcher_kwdefaults = matcher.__kwdefaults__
    if (matcher_module is None or vars(matcher_module) is not matcher_globals
            or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
            or matcher_defaults is not None or matcher_kwdefaults is not None or matcher.__closure__ is not None):
        raise ValueError('original admin matcher source/metadata required')
    def checked_match(binding, target):
        if (sys.modules.get('trading.loaded_code_identity') is not matcher_module
                or vars(matcher_module) is not matcher_globals or matcher_globals.get('FrozenFunction') is not matcher_class
                or vars(matcher_class).get('matches') is not matcher or matcher.__code__ is not matcher_code
                or matcher.__globals__ is not matcher_globals or matcher.__defaults__ is not matcher_defaults
                or matcher.__kwdefaults__ is not matcher_kwdefaults or matcher.__closure__ is not None
                or type(binding) is not matcher_class):
            raise ValueError('held original admin matcher changed before invocation')
        return matcher(binding, target)
    if not checked_match(binding, inspector):
        raise ValueError('current original admin inspector required')
    facts = inspector(observation).to_native()
    if not checked_match(binding, inspector) or facts['kind'] != 'original_futures_entry_admin_observation_v1':
        raise ValueError('original admin observation required')
    row = _OBSERVATIONS.get(observation)
    if row is None or len(row) != 4 or row[3]['owner'] is not owner_observation:
        raise ValueError('same genuinely retained original owner observation required')
    return OriginalFuturesFacts(canonical(facts))


def validate_original_futures_entry_admin(value):
    _shape(value, ('schema_version', 'kind', 'observation_id', 'invocation_id', 'entry_invocation_id',
        'context_request_sha256', 'scope', 'entry_id', 'symbol', 'direction', 'client_id_sha256',
        'ordinal', 'role', 'request', 'request_sha256', 'outcome', 'error_kind', 'caller_loaded',
        'helper_loaded', 'callee_loaded', 'source_profiles', 'owner_observation_sha256',
        'observed_interval', 'verification_flags'))
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != 'original_futures_entry_admin_observation_v1':
        raise ValueError('closed original FUTURES admin schema required')
    for key in ('observation_id', 'entry_invocation_id'): _hex(value[key], 32)
    for key in ('context_request_sha256', 'client_id_sha256', 'request_sha256', 'owner_observation_sha256'): _hex(value[key])
    _text(value['invocation_id'], 256); _text(value['entry_id'], 64); _text(value['symbol'], 64)
    _scope(value['scope'])
    if (value['scope']['bot'] != 'FUTURES' or value['scope']['mode'] != 'LIVE'
            or value['scope']['market_type'] != 'swap' or value['scope']['venue'] != 'binanceusdm'
            or not value['symbol'].endswith('/USDT:USDT') or value['direction'] not in ('LONG', 'SHORT')
            or type(value['ordinal']) is not int or not 1 <= value['ordinal'] <= 64
            or value['role'] not in ('exchange.set_leverage', 'exchange.set_margin_mode')):
        raise ValueError('closed supported original admin subject required')
    if ((value['outcome'], value['error_kind']) not in (('returned', None), ('raised', 'ordinary_exception'), ('raised', 'control_exception'))):
        raise ValueError('closed native-call outcome required; no account ACK assertion')
    request = value['request']
    _shape(request, ('symbol', 'direction', 'margin_mode', 'leverage_source', 'effective_leverage', 'params', 'retry'))
    _shape(request['leverage_source'], ('type', 'value'))
    source = request['leverage_source']; effective = request['effective_leverage']
    if (type(source['value']) not in (int, float, str) or source['type'] != type(source['value']).__name__
            or type(effective) not in (int, float, str) or type(request['params']) is not dict
            or len(request['params']) > 2 or any(type(k) is not str or type(v) not in (int, float, str) for k, v in request['params'].items())
            or request['symbol'] != value['symbol'] or request['direction'] != value['direction']
            or request['margin_mode'] not in ('isolated', 'cross')
            or type(request['retry']) is not int or not 0 <= request['retry'] < 4
            or digest(request) != value['request_sha256']):
        raise ValueError('closed original admin request projection required')
    if (type(source['value']) is str and len(source['value']) > 64) or (type(effective) is str and len(effective) > 64):
        raise ValueError('bounded original leverage text required')
    number = float(source['value'].strip() if type(source['value']) is str else source['value'])
    if not math.isfinite(number) or number <= 0:
        raise ValueError('finite positive original leverage required')
    if value['role'] == 'exchange.set_leverage':
        expected = int(number) if number.is_integer() else number
        allowed = ({'openType': 2 if request['margin_mode'] == 'cross' else 1,
                    'positionType': 2 if value['direction'] == 'SHORT' else 1},
                   {'mgnMode': request['margin_mode']}, {'marginCoin': 'USDT'}, {})
        helper_qualname = 'try_set_leverage'
        if canonical(request['params']) not in tuple(canonical(item) for item in allowed):
            raise ValueError('closed original leverage params required')
    else:
        original = source['value'].strip() if type(source['value']) is str else source['value']
        try: expected = int(original)
        except (TypeError, ValueError): expected = original
        helper_qualname = 'safe_set_margin_mode'
        if (request['retry'] != 0 or canonical(request['params']) != canonical(dict(leverage=expected, direction=value['direction'].lower()))):
            raise ValueError('closed original margin params required')
    if type(effective) is not type(expected) or effective != expected:
        raise ValueError('original helper normalization differs')
    for key in ('caller_loaded', 'helper_loaded', 'callee_loaded'):
        item = value[key]; _shape(item, ('module', 'qualname', 'manifest_sha256'))
        _text(item['module'], 128); _text(item['qualname'], 128); _hex(item['manifest_sha256'])
    if (value['caller_loaded']['module'], value['caller_loaded']['qualname']) != ('core.futures_bot_scan', 'FuturesScanMixin._try_open_trade'):
        raise ValueError('exact original admin Entry source role required')
    if (value['helper_loaded']['module'], value['helper_loaded']['qualname']) != ('config.exchange_config', helper_qualname):
        raise ValueError('exact original admin helper source role required')
    callee = value['callee_loaded']
    if (callee['module'] not in ('ccxt.binance', 'ccxt.binanceusdm')
            or callee['qualname'] != callee['module'].rsplit('.', 1)[1] + '.' + value['role'].split('.', 1)[1]):
        raise ValueError('closed original SDK setter source role required')
    profiles = value['source_profiles']
    historical_profiles = ('entry', 'leaf', 'leverage', 'must', 'margin', 'budget', 'throttle',
        'claim', 'service', 'factory', 'enable',
        'feature_owner', 'finance_state', 'owner_state', 'owner_observations', 'owner_inspect',
        'journal', 'receiver', 'router', 'same_lease', 'transport', 'canonical', 'digest', 'matches', 'ticket',
        'invoke', 'capture_matches', '_admin_flags', '_admin_group', '_admin_frames', '_admin_request',
        '_admin_owner', '_admin_receiver', '_admin_implicit', '_admin_post', '_admin_inspect',
        'begin_original_futures_entry_admin_call', 'finish_original_futures_entry_admin_call',
        'validate_original_futures_entry_admin', 'inspect_original_futures_entry_admin_owner',
        'inspect_original_futures_observation', '_publish', '_base', '_sample', '_interval')
    # Same v1 DATA contract, two explicit closed source rosters. This does not
    # restore an opaque invocation, owner link, delivery or FirstACK.
    if type(profiles) is dict and len(profiles) == len(historical_profiles):
        _shape(profiles, historical_profiles)
    else:
        _shape(profiles, (*historical_profiles, 'admin_endpoint', 'admin_pause',
            'admin_throttle_wait', 'admin_reservation', 'budget_policy'))
    for key, sha in profiles.items(): _text(key, 128); _hex(sha)
    if (value['caller_loaded']['manifest_sha256'] != profiles['entry']
            or value['helper_loaded']['manifest_sha256'] != profiles['leverage' if helper_qualname == 'try_set_leverage' else 'margin']):
        raise ValueError('original admin loaded profiles differ')
    interval = value['observed_interval']
    _shape(interval, ('monotonic_before_ns', 'monotonic_after_ns', 'clock_before', 'clock_after'))
    if (any(type(interval[k]) is not int for k in ('monotonic_before_ns', 'monotonic_after_ns'))
            or not 0 <= interval['monotonic_before_ns'] <= interval['monotonic_after_ns']):
        raise ValueError('ordered original admin interval required')
    _clock(interval['clock_before']); _clock(interval['clock_after'])
    flags = value['verification_flags']
    _shape(flags, ('source_authority_verified', 'account_truth_verified', 'paid_fee_knownness_verified',
        'cash_label_qualified', 'serving_authorized', 'fill_verified', 'quantity_verified',
        'funding_knownness_verified', 'training_qualified'))
    if any(flag is not False for flag in flags.values()):
        raise ValueError('admin observations cannot grant financial or account authority')
    if len(canonical(value)) > 32768:
        raise ValueError('bounded original admin fact bytes required')
    return value
