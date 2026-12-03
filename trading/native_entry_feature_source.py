"""Read already committed original entry facts; routes are never evidence.

Namespace admission and snapshot ownership belong to the caller. This module
does not flush capture, open a database, query a venue or grant model serving.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import json
import math
import os
import threading
from weakref import WeakKeyDictionary, ref

from trading.original_persistence_receipts import canonical, digest, _RUNTIME

_ROUTES = WeakKeyDictionary()
_LOCK = threading.RLock()
_MAX_ROUTES = 256
_READY = OrderedDict()
_MAX_READY = 1024
_ORDER = ('score', 'spread_bps', 'funding_rate_pct', 'trend_votes', 'realized_vol')


@dataclass(frozen=True, slots=True, weakref_slot=True)
class NativeEntryFeatureSourceResult:
    state: str
    reason: str
    _data_bytes: bytes | None = None

    @property
    def data(self):
        return None if self._data_bytes is None else json.loads(self._data_bytes)

    def to_native(self):
        return dict(state=self.state, reason=self.reason, data=self.data)


def inspect_native_entry_feature_source(result):
    """Only inspect an original read result in its still-current entry context.

    Dataclass equality, JSON, copying and pickle are never provenance. Registry
    lookup is by object identity, with weak references to prevent ID reuse.
    """
    if type(result) is not NativeEntryFeatureSourceResult:
        return None
    invocation = _RUNTIME.get()
    with _LOCK:
        origin = _READY.get(id(result))
        if origin is not None and origin.get('domain')=='spot':
            try:
                from trading.native_training_qualification import _origin,_resolve
                roles=(('trading.native_entry_feature_source','_current_spot_entry_request'),
                                ('trading.native_entry_feature_source','_read_spot_feature_source'),
                                ('trading.native_entry_feature_source','_inspect_spot_feature_source'))
                compiled={}
                heads={role:_origin(*role,compiled=compiled)for role in roles}
                value=heads[('trading.native_entry_feature_source','_inspect_spot_feature_source')][0](result,origin)
                post={}
                for role,(function,binding)in heads.items():
                    current,current_binding=_origin(*role,compiled=post)
                    module,alias=_resolve(*role)
                    if(current is not function or alias is not function or function.__globals__ is not vars(module)
                            or not binding.matches(current)or current_binding.sha256!=binding.sha256):
                        raise ValueError('original spot feature helper group changed')
                return value
            except Exception:return None
        if (origin is None or origin['result']() is not result
                or origin['pid'] != os.getpid() or origin['thread'] != threading.get_ident()
                or origin['invocation']() is not invocation or invocation is None
                or origin['recorder']() is not invocation.recorder
                or result.state != 'ready' or result.reason != ''
                or result._data_bytes != origin['bytes']):
            return None
        route = _ROUTES.get(invocation.recorder, {}).get(origin['entry_id'])
        if route is None or canonical(route) != origin['route_bytes']:
            return None
    if not invocation.current():
        return None
    return json.loads(origin['bytes'])


def _actual_request(port):
    from trading.original_runtime_capture import _Invocation
    from trading.original_service_port_capture import _PortActivation
    if type(port) is not _PortActivation:
        return None
    invocation = _RUNTIME.get()
    # _begin publishes before installing _PORT; its freshly constructed native
    # activation is bound by invocation, original target and thread instead.
    if (type(invocation) is not _Invocation or invocation is not port.invocation
            or not invocation.current() or port.thread_id != threading.get_ident()
            or not port.target.matches(port.target.function)):
        return None
    request = port.request_event()
    if request.get('schema_version') != 7 or request.get('kind') != 'original_entry_feature_port_event_v1':
        return None
    return request


def _remember_native_feature_record(port, raw_record_id):
    """Called only after successful publication; retain routing IDs, no payload."""
    request = _actual_request(port)
    if request is None or type(raw_record_id) is not str or len(raw_record_id) != 32:
        return
    entry_id = request['request']['state_generation']
    route = dict(raw_record_id=raw_record_id, request_event_id=request['record_id'],
        request_sha256=request['request']['sha256'], request_record_sha256=digest(request),
        invocation_id=request['invocation_id'], invocation_sha256=request['invocation_sha256'],
        completion_event_id=None, thread_id=threading.get_ident(), ambiguous=False)
    with _LOCK:
        routes = _ROUTES.setdefault(port.invocation.recorder, OrderedDict())
        previous = routes.get(entry_id)
        if previous is not None:
            # Two different native publications are not resolved by last-wins.
            previous['ambiguous'] = True
            return
        routes[entry_id] = route
        while len(routes) > _MAX_ROUTES:
            routes.popitem(last=False)


def _remember_native_feature_completion(port, completion_event_id):
    request = _actual_request(port)
    if request is None:
        return
    with _LOCK:
        route = _ROUTES.get(port.invocation.recorder, {}).get(request['request']['state_generation'])
        if (route is not None and route['request_event_id'] == request['record_id']
                and route['thread_id'] == threading.get_ident()):
            if route['completion_event_id'] is not None:
                route['ambiguous'] = True
            else:
                route['completion_event_id'] = completion_event_id


def read_native_entry_feature_source(host, *, entry_id, symbol, direction,
        execution_mode, connections, expected_scope, cutoff_ms):
    """Read exact current-entry IDs from caller-admitted, already pinned stores.

    Missing commits/clocks are unavailable. Invalid retained links are refused;
    no record dictionary or route flag is an authority or financial ACK.
    """
    from trading.original_runtime_capture import _Invocation
    if getattr(host,'BOT_NAME',None)in('SPOT','TREND'):
        try:
            from trading.native_training_qualification import _origin,_resolve
            roles=(('trading.native_entry_feature_source','_current_spot_entry_request'),
                            ('trading.native_entry_feature_source','_read_spot_feature_source'),
                            ('trading.native_entry_feature_source','_inspect_spot_feature_source'))
            compiled={}
            heads={role:_origin(*role,compiled=compiled)for role in roles}
            value=heads[('trading.native_entry_feature_source','_read_spot_feature_source')][0](host,entry_id=entry_id,symbol=symbol,direction=direction,
                execution_mode=execution_mode,connections=connections,expected_scope=expected_scope,cutoff_ms=cutoff_ms)
            post={}
            for role,(function,binding)in heads.items():
                current,current_binding=_origin(*role,compiled=post)
                module,alias=_resolve(*role)
                if(current is not function or alias is not function or function.__globals__ is not vars(module)
                        or not binding.matches(current)or current_binding.sha256!=binding.sha256):
                    raise ValueError('original spot feature helper group changed')
            return value
        except Exception:return NativeEntryFeatureSourceResult('unavailable','native_spot_helper_group_refused')
    invocation = _RUNTIME.get()
    if (type(invocation) is not _Invocation or invocation.recorder.owner is not host
            or not invocation.current()):
        return NativeEntryFeatureSourceResult('unavailable', 'no_current_original_invocation')
    with _LOCK:
        route = _ROUTES.get(invocation.recorder, {}).get(entry_id)
        route = None if route is None else dict(route)
    if (route is None or route['ambiguous'] or route['invocation_id'] != invocation.identity
            or route['invocation_sha256'] != invocation.fingerprint
            or route['thread_id'] != threading.get_ident()):
        return NativeEntryFeatureSourceResult('unavailable', 'no_unique_current_entry_route')
    if route['completion_event_id'] is None:
        return NativeEntryFeatureSourceResult('unavailable', 'schema7_completion_not_published')
    if type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63:
        return NativeEntryFeatureSourceResult('unavailable', 'decision_clock_unavailable')
    try:
        if (type(expected_scope) is not dict
                or canonical(expected_scope) != canonical(dict(invocation.recorder.scope))):
            return NativeEntryFeatureSourceResult('unavailable', 'capture_scope_mismatch')
        from core.original_feature_observation_reader import read_original_feature_observation
        result = read_original_feature_observation(connections, route['raw_record_id'],
            expected_scope=expected_scope, expected_invocation_id=route['invocation_id'],
            schema7_completion_event_id=route['completion_event_id'], cutoff_ms=cutoff_ms)
        if result is None:
            return NativeEntryFeatureSourceResult('unavailable', 'raw_record_not_committed')
        if (result['state'] != 'RECORDED' or not result['available_at_cutoff']
                or result['qualified_raw_features'] != _ORDER or result['witness'] is None):
            return NativeEntryFeatureSourceResult('unavailable', 'native_raw5_or_availability_unavailable')
        record, feature = result['record'], result['schema7']
        observation = result['parsed_observation'].to_native()
        caller = observation['caller_scope']
        if (observation['entry_id'] != entry_id or caller['symbol'] != symbol
                or caller['direction'] != direction or caller['execution_mode'] != execution_mode
                or feature['request_event_id'] != route['request_event_id']
                or feature['request_sha256'] != route['request_sha256']
                or feature['record_sha256'] != route['request_record_sha256']
                or feature['completion']['record_id'] != route['completion_event_id']):
            raise ValueError('current entry differs from original retained feature links')
        vector = {item['name']: item['derived_scalar'] for item in observation['features']}
        if (tuple(vector) != _ORDER or any(type(value) not in (int, float) or not math.isfinite(value)
                for value in vector.values())
                or canonical(vector) != canonical(feature['request']['request']['kwargs']['features'])):
            raise ValueError('native raw vector differs from original schema7 scalars')
        from trading.original_raw_training import _policy
        policy = _policy(record, observation)
        fingerprint = hashlib.sha256(canonical(policy)).hexdigest()
        data = dict(entry_id=entry_id, symbol=symbol, direction=direction, execution_mode=execution_mode,
            scope=dict(expected_scope), invocation_id=route['invocation_id'],
            invocation_sha256=route['invocation_sha256'], raw_record_id=result['record_id'],
            raw_record_sha256=result['record_sha256'], raw_record=record, raw_witness=result['witness'],
            schema7_request_event_id=route['request_event_id'], schema7_request_sha256=route['request_sha256'],
            schema7_record_sha256=route['request_record_sha256'], schema7_completion_event_id=route['completion_event_id'],
            schema7_completion_sha256=digest(feature['completion']), schema7_witness=feature['witness'],
            vector=vector, available_by_ms=result['available_by_ms'], cutoff_ms=cutoff_ms,
            raw_policy_sha256=fingerprint, producer_policy_id='futrend_raw_'+fingerprint,
            producer_policy=policy, source_authority_verified=False, account_truth_verified=False,
            original_first_ack_verified=False, promotion_eligible=False)
        result = NativeEntryFeatureSourceResult('ready', '', canonical(data))
        identity = id(result)
        def forget(reference):
            with _LOCK:
                previous = _READY.get(identity)
                if previous is not None and previous['result'] is reference:
                    _READY.pop(identity, None)
        with _LOCK:
            _READY[identity] = dict(result=ref(result,forget),invocation=ref(invocation),
                recorder=ref(invocation.recorder),pid=os.getpid(),thread=threading.get_ident(),
                entry_id=entry_id,route_bytes=canonical(route),bytes=result._data_bytes)
            while len(_READY)>_MAX_READY:
                _READY.popitem(last=False)
        return result
    except Exception:
        # A source observer can refuse qualification without replacing the
        # original financial operation, raising a trading veto or leaking SQL.
        return NativeEntryFeatureSourceResult('unavailable', 'native_feature_read_refused')



def _current_spot_entry_request(host,entry_id):
    """Exact existing service/context/selected refs; no route grants authority."""
    from trading.original_spot_runtime_capture import _CURRENT,OriginalSpotRuntimeCapture,OriginalSpotObservation
    from trading.native_training_qualification import _origin
    invocation=_CURRENT.get()
    if(type(invocation)is not dict or type(invocation.get('capture'))is not OriginalSpotRuntimeCapture
            or invocation['capture'].host is not host):return None
    capture=invocation['capture']
    matches,match_binding=_origin('trading.original_spot_runtime_capture','OriginalSpotRuntimeCapture._matches')
    bound_match=getattr(capture,'_matches',None)
    if(getattr(bound_match,'__func__',None)is not matches or getattr(bound_match,'__self__',None)is not capture
            or not matches(capture)or not match_binding.matches(matches)):return None
    getter,binding=_origin('trading.spot_upstream_capture','_current_service')
    service=getter(host)
    if service is None or not binding.matches(getter):return None
    for name in('_actor','_host'):
        function,frozen=_origin('core.original_spot_capture_service','OriginalSpotCaptureService.'+name)
        bound=getattr(service,name,None)
        if(getattr(bound,'__func__',None)is not function or getattr(bound,'__self__',None)is not service
                or not frozen.matches(function)):return None
    writer_health,writer_binding=_origin('core.original_receipt_store','ReceiptWriter.health')
    bound_writer=getattr(service.writer,'health',None)
    if(getattr(bound_writer,'__func__',None)is not writer_health or getattr(bound_writer,'__self__',None)is not service.writer
            or not writer_binding.matches(writer_health)):return None
    operation=service._operation
    if operation is None or operation.feature_capture is not capture:return None
    health_fn,health_binding=_origin('core.original_spot_capture_service','OriginalSpotCaptureService.health')
    bound_health=getattr(service,'health',None)
    if getattr(bound_health,'__func__',None)is not health_fn or getattr(bound_health,'__self__',None)is not service:return None
    health=health_fn(service)
    if not health_binding.matches(health_fn):return None
    if(health['capture_failures']!=0 or health['writer']['failures']!=0 or health['writer']['dropped']!=0
            or capture.counts.get('failures',0)!=0 or capture.counts.get('upstream_failures',0)!=0):return None
    from trading.original_trend_worker_capture import _WORKER
    worker=_WORKER.get()
    if worker is not None and(worker.get('service')is not service or worker.get('failure_count',0)!=0):return None
    def original_method(name,*args):
        fn,frozen=_origin('core.original_spot_capture_service','OriginalSpotCaptureService.'+name)
        bound=getattr(service,name)
        if getattr(bound,'__self__',None)is not service or getattr(bound,'__func__',None)is not fn:
            raise ValueError('original spot receipt accessor alias changed')
        result=fn(service,*args)
        current,_=_origin('core.original_spot_capture_service','OriginalSpotCaptureService.'+name)
        if current is not fn or not frozen.matches(current):raise ValueError('original spot receipt accessor changed')
        return result
    refs=original_method('receipt_references',operation)['observations']
    inspect,frozen=_origin('trading.original_spot_runtime_capture','inspect_original_spot_observation')
    features=[];upstreams=[]
    for reference in refs:
        if type(reference.observation)is not OriginalSpotObservation:continue
        facts=inspect(reference.observation).to_native()
        if facts.get('entry_id')!=entry_id or facts.get('invocation_id')!=invocation['identity']:continue
        if facts['kind']=='original_spot_feature_observation_v1':features.append((reference,facts))
        elif facts['kind']=='original_spot_upstream_observation_v1':upstreams.append((reference,facts))
    if len(features)!=1 or len(upstreams)!=1 or not frozen.matches(inspect):return None
    feature,feature_facts=features[0];upstream,upstream_facts=upstreams[0]
    graph=upstream_facts['upstream']
    if upstream_facts['feature_observation_id']!=feature_facts['observation_id']or upstream_facts['feature_observation_sha256']!=digest(feature_facts):
        raise ValueError('original spot current feature/supplement link differs')
    public={reference.record_id:reference for reference in original_method('public_producer_references')}
    selected=tuple(public[item['record_id']]for item in graph['producer_refs']if item['record_id']in public)
    if len(selected)!=len(graph['producer_refs']):return None
    route=dict(entry_id=entry_id,invocation_id=invocation['identity'],feature_record_id=feature.record_id,
        feature_observation_sha256=digest(feature_facts),upstream_record_id=upstream.record_id,
        graph_sha256=graph['graph_sha256'],producer_record_ids=[item.record_id for item in selected],
        scope=dict(service.scope),thread_id=threading.get_ident(),ambiguous=False)
    with _LOCK:
        routes=_ROUTES.setdefault(capture,OrderedDict());previous=routes.get(entry_id)
        if previous is not None and canonical(previous)!=canonical(route):
            previous['ambiguous']=True;return None
        routes[entry_id]=route
        while len(routes)>_MAX_ROUTES:routes.popitem(last=False)
    return dict(invocation=invocation,capture=capture,service=service,operation=operation,route=route,
        feature_reference=feature,upstream_reference=upstream,producer_references=selected)


def _read_spot_feature_source(host,*,entry_id,symbol,direction,execution_mode,connections,expected_scope,cutoff_ms):
    try:
        from trading.native_training_qualification import _origin
        request_fn,request_binding=_origin('trading.native_entry_feature_source','_current_spot_entry_request')
        request=request_fn(host,entry_id)
        current_request,_=_origin('trading.native_entry_feature_source','_current_spot_entry_request')
        if current_request is not request_fn or not request_binding.matches(current_request):
            raise ValueError('original spot current-request source changed')
        if request is None:return NativeEntryFeatureSourceResult('unavailable','no_current_original_spot_route')
        route=request['route']
        if(canonical(expected_scope)!=canonical(route['scope'])or direction!='LONG'
                or execution_mode!=route['scope']['mode']):raise ValueError('original spot current scope differs')
        if type(cutoff_ms)is not int or not 0<cutoff_ms<2**63:
            return NativeEntryFeatureSourceResult('unavailable','decision_clock_unavailable')
        from core.original_feature_observation_reader import read_original_spot_preentry_features
        import time
        deadline=min(getattr(connection,'deadline',time.monotonic()+5.)for connection in connections)
        from trading.native_training_qualification import _origin
        reader,reader_binding=_origin('core.original_feature_observation_reader','read_original_spot_preentry_features')
        if read_original_spot_preentry_features is not reader:raise ValueError('original spot shared reader alias changed')
        result=reader(connections,
            feature_reference=request['feature_reference'],upstream_reference=request['upstream_reference'],
            producer_references=request['producer_references'],expected_scope=expected_scope,
            expected_invocation_id=route['invocation_id'],entry_id=entry_id,cutoff_ms=cutoff_ms,deadline=deadline)
        current_reader,_=_origin('core.original_feature_observation_reader','read_original_spot_preentry_features')
        if current_reader is not reader or not reader_binding.matches(current_reader):raise ValueError('original spot shared reader changed')
        order=result['feature_domain']['feature_order']
        if(result['state']!='RECORDED'or not result['available_at_cutoff']
                or tuple(result['qualified_raw_features'])!=order):
            return NativeEntryFeatureSourceResult('unavailable','native_spot_raw_or_availability_unavailable')
        observation=result['parsed_observation'].to_native()
        if observation['caller_scope']['symbol']!=symbol:raise ValueError('original spot symbol differs')
        policy=result['raw_policy'];fingerprint=hashlib.sha256(canonical(policy)).hexdigest()
        projection=dict(kind='original_spot_native_feature_projection_v1',observation=observation,
            original_receipt_ref=dict(record_id=result['record_id'],sha256=result['record_sha256']),
            upstream_graph_sha256=result['upstream_graph']['graph_sha256'])
        data=dict(entry_id=entry_id,symbol=symbol,direction=direction,execution_mode=execution_mode,
            scope=dict(expected_scope),invocation_id=route['invocation_id'],invocation_sha256=route['graph_sha256'],
            raw_record_id=result['record_id'],raw_record_sha256=digest(projection),raw_record=projection,
            raw_witness=result['witness'],vector=result['vector'],available_by_ms=result['available_by_ms'],
            cutoff_ms=cutoff_ms,raw_policy_sha256=fingerprint,
            producer_policy_id=expected_scope['bot'].lower()+'_raw_'+fingerprint,producer_policy=policy,
            source_authority_verified=False,account_truth_verified=False,original_first_ack_verified=False,
            promotion_eligible=False,cash_label_qualified=False,offline_worker_health_qualified=False)
        result=NativeEntryFeatureSourceResult('ready','',canonical(data));identity=id(result)
        def forget(reference):
            with _LOCK:
                current=_READY.get(identity)
                if current is not None and current['result']is reference:_READY.pop(identity,None)
        with _LOCK:
            _READY[identity]=dict(domain='spot',result=ref(result,forget),recorder=ref(request['capture']),
                pid=os.getpid(),thread=threading.get_ident(),entry_id=entry_id,
                invocation_id=route['invocation_id'],invocation_object_id=id(request['invocation']),
                route_bytes=canonical(route),bytes=result._data_bytes)
            while len(_READY)>_MAX_READY:_READY.popitem(last=False)
        return result
    except Exception:return NativeEntryFeatureSourceResult('unavailable','native_spot_feature_read_refused')


def _inspect_spot_feature_source(result,origin):
    capture=origin['recorder']()
    if(capture is None or origin['result']()is not result or origin['pid']!=os.getpid()
            or origin['thread']!=threading.get_ident()or result.state!='ready'or result.reason!=''
            or origin['bytes']!=result._data_bytes):return None
    from trading.native_training_qualification import _origin
    request_fn,request_binding=_origin('trading.native_entry_feature_source','_current_spot_entry_request')
    request=request_fn(capture.host,origin['entry_id'])
    current_request,_=_origin('trading.native_entry_feature_source','_current_spot_entry_request')
    if current_request is not request_fn or not request_binding.matches(current_request):return None
    if(request is None or request['capture']is not capture
            or id(request['invocation'])!=origin['invocation_object_id']
            or request['route']['invocation_id']!=origin['invocation_id']
            or canonical(request['route'])!=origin['route_bytes']):return None
    return json.loads(origin['bytes'])
