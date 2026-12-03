"""Observe explicit native ports, without replacing their targets or results.

Events use a native invocation ordering domain. They are not replay requests,
storage acknowledgements, or a complete private exchange tape. No runtime
object, callback, exception message or secret is generically serialized.
"""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass, field
import json
import threading
import time
from types import MethodType
from uuid import uuid4

from trading.original_persistence_receipts import (
    CLOCK_KIND, ClockSample, ReceiptQueue, _PROCESS_ID, _RUNTIME, canonical, digest,
)

_PORT = ContextVar('original_private_service_port', default=None)
_ERRORS = {RuntimeError: 'RuntimeError', ValueError: 'ValueError',
           OSError: 'TransportError', KeyboardInterrupt: 'KeyboardInterrupt',
           SystemExit: 'SystemExit'}
_MAX_CALLS = 5000


def _count(recorder, name):
    from trading.original_runtime_capture import _note
    _note(recorder, name)


def _failure(recorder):
    invocation = _RUNTIME.get()
    if (invocation is not None and invocation.recorder is recorder
            and hasattr(invocation, 'monitor_caller_frame')):
        invocation.monitor_losses = min(128, getattr(invocation, 'monitor_losses', 0) + 1)
    _count(recorder, 'capture_failures')
    _count(recorder, 'port_capture_failures')
    _fetch_observer('_capture_failed', recorder)


def _fetch_observer(name, *args):
    # Do not import or execute a new module while publishing another observer.
    import sys
    from types import ModuleType
    for module_name in ('trading.original_fetch_capture', 'trading.original_close_capture'):
        try:
            module = sys.modules.get(module_name)
            if type(module) is ModuleType:
                function = module.__dict__.get(name)
                if function is not None:
                    function(*args)
        except Exception:
            # Diagnostic callbacks cannot replace the original operation.
            _count(args[0], 'capture_failures')
            _count(args[0], 'port_capture_failures')
            if name != '_capture_failed':
                try:
                    function = module.__dict__.get('_capture_failed')
                    if function is not None:
                        function(args[0])
                except Exception:
                    pass


def _observation(recorder):
    try:
        sample = recorder.clock()
    except Exception:
        sample = None
    valid = type(sample) is ClockSample
    upper = sample.upper_ms if valid else None
    return {'monotonic_ns': sample.monotonic_ns if valid else None,
            'upper_ms': upper, 'clock_bound_kind': CLOCK_KIND if upper is not None else None}


def _submit(recorder, event):
    invocation = _RUNTIME.get()
    monitor = event.get('kind') == 'original_futrend_monitor_port_event_v1'
    if monitor:
        size = len(canonical(event))
        charged = getattr(invocation, 'monitor_port_bytes', 0)
        if size > 256 * 1024 or charged + size > 2 * 1024 * 1024:
            accepted = False
        else:
            invocation.monitor_port_bytes = charged + size
            accepted = ReceiptQueue.submit(recorder.queue, event)
        if not accepted:
            invocation.monitor_losses = min(128, getattr(invocation, 'monitor_losses', 0) + 1)
    else:
        accepted = ReceiptQueue.submit(recorder.queue, event)
    _count(recorder, 'port_enqueued' if accepted else 'port_delivery_failures')
    if not accepted:
        _count(recorder, 'delivery_failures')
    _fetch_observer('_published', recorder, event, accepted)
    return accepted


@dataclass
class _PortActivation:
    invocation: object
    target: object
    request_bytes: bytes
    thread_id: int
    leaves: list = field(default_factory=list)
    leaf_capture_failures: int = 0
    retry_attempt_records: list = field(default_factory=list)
    retry_attempt_count: int = 0
    fetch_records: list = field(default_factory=list)

    def current(self):
        return (_PORT.get() is self and self.invocation.current()
                and threading.get_ident() == self.thread_id
                and self.target.matches(self.target.function))

    def request_event(self):
        return json.loads(self.request_bytes)

    def delivered(self, record_id, record_sha256, accepted):
        if not self.current():
            raise ValueError('native port leaf left its original context')
        if len(self.leaves) >= _MAX_CALLS:
            raise ValueError('native port leaf budget exceeded')
        self.leaves.append({'record_id': record_id, 'record_sha256': record_sha256,
                            'queued': accepted})


def current_port(invocation):
    port = _PORT.get()
    return (port if type(port) is _PortActivation and port.invocation is invocation
            and port.current() else None)


def leaf_capture_failed(invocation):
    port = current_port(invocation)
    if port is not None:
        port.leaf_capture_failures = min(_MAX_CALLS, port.leaf_capture_failures + 1)


def _native_entry_feature_target(function):
    import sys
    from types import FunctionType, ModuleType
    module = sys.modules.get('trading.expectancy_telemetry')
    if (type(module) is not ModuleType or type(function) is not FunctionType
            or module.__dict__.get('emit_expectancy_candidate') is not function
            or function.__globals__ is not module.__dict__
            or function.__module__ != 'trading.expectancy_telemetry'
            or function.__qualname__ != 'emit_expectancy_candidate'):
        raise ValueError('entry features require the already loaded native emitter')


def _entry_predecision():
    """Sample real clock authority before the native feature-emitter call."""
    from trading.loaded_code_identity import freeze_function
    from types import FunctionType, ModuleType
    import sys
    value = dict(schema_version=1, kind='native_entry_feature_predecision_v1', state='unknown',
        decision_lower_ms=None, decision_upper_ms=None, monotonic_before_ns=None,
        monotonic_after_ns=None, clock_bound_kind=None, clock_loaded=None, clock_loaded_sha256=None)
    try:
        from core import clock
        function = clock.availability_time_interval_ms
        if (type(clock) is not ModuleType or type(function) is not FunctionType
                or sys.modules.get('core.clock') is not clock or function.__globals__ is not clock.__dict__
                or function.__module__ != 'core.clock' or function.__qualname__ != 'availability_time_interval_ms'):
            return value
        binding = freeze_function(function)
        before = time.monotonic_ns()
        interval = function()
        after = time.monotonic_ns()
        if not binding.matches(function) or clock.__dict__.get('availability_time_interval_ms') is not function:
            return value
        if type(before) is not int or type(after) is not int or not 0 <= before <= after:
            return value
        value.update(monotonic_before_ns=before, monotonic_after_ns=after,
                     clock_loaded=binding.manifest, clock_loaded_sha256=binding.sha256)
        if (type(interval) is tuple and len(interval) == 2
                and type(interval[0]) is int and type(interval[1]) is int
                and 0 < interval[0] <= interval[1] < 2**63):
            value.update(state='known', decision_lower_ms=interval[0], decision_upper_ms=interval[1],
                         clock_bound_kind='exchange_rtt_interval_v1')
    except Exception:
        pass
    return value


def _begin(invocation, host, service, function, args, kwargs):
    from trading.futrend_io_contract import build_request
    from trading.loaded_code_identity import freeze_function
    from trading.original_service_port_contract import (STATE_PORTS, encode_port_operands, validate_port_event,
        ENTRY_FEATURE_SERVICE, ENTRY_FEATURE_KIND, validate_entry_feature_operands, _freeze)
    recorder = invocation.recorder
    from trading.original_service_port_contract import MONITOR_SERVICES, MONITOR_KIND
    monitor = service in MONITOR_SERVICES
    if monitor:
        _native_monitor_target(invocation, host, service, function)
    feature = service == ENTRY_FEATURE_SERVICE
    from trading.original_partial_effect_contract import PARTIAL_EFFECT_PORTS
    partial = service in PARTIAL_EFFECT_PORTS
    if feature and not recorder.entry_ports:
        return None
    if service not in STATE_PORTS and not recorder.entry_ports:
        from trading.original_entry_port_contract import ENTRY_PORTS
        if service in ENTRY_PORTS:
            return None
    if service == 'state.add' and (type(function) is not MethodType or function.__self__ is not host.state):
        raise ValueError('native state-add target does not belong to its original owner')
    target = freeze_function(function)
    if partial:
        from trading.original_partial_effect_contract import (encode_partial_effect_operands,
            validate_partial_effect_target, validate_partial_effect_function)
        partial_invocation = json.loads(invocation.payload)
        if partial_invocation['caller_kind'] != 'private_partial_tp':
            return None
        validate_partial_effect_function(service, function)
        encoded_args, encoded_kwargs, generation = encode_partial_effect_operands(host, service, args, kwargs)
        validate_partial_effect_target(service, target.manifest)
    elif feature:
        _native_entry_feature_target(function)
        frozen = _freeze({'args': list(args), 'kwargs': kwargs})
        encoded_args, encoded_kwargs = frozen['args'], frozen['kwargs']
        generation = validate_entry_feature_operands(encoded_args, encoded_kwargs, recorder.scope)
        predecision = _entry_predecision()
        if not target.matches(function):
            raise ValueError('native feature emitter changed during clock measurement')
    else:
        encoded_args, encoded_kwargs, generation = encode_port_operands(host, service, args, kwargs)
    parent = current_port(invocation)
    parent_sha = parent.request_event()['request']['sha256'] if parent is not None else None
    invocation.port_ordinal += 1
    if invocation.port_ordinal > (128 if monitor else _MAX_CALLS):
        raise ValueError('native invocation port budget exceeded')
    context_sha = digest({'invocation_sha256': invocation.fingerprint,
                          'parent_request_sha256': parent_sha,
                          'target_loaded_sha256': target.sha256,
                          **({'predecision_sha256': digest(predecision)} if feature else {})})
    request = build_request(service=service, args=encoded_args, kwargs=encoded_kwargs,
        decision_event_id=invocation.identity, ordinal=invocation.port_ordinal,
        decision_sha256=invocation.fingerprint, context_sha256=context_sha,
        continuation_sha256=invocation.fingerprint, process_id=_PROCESS_ID,
        state_generation=generation)
    identity = uuid4().hex
    event = {'schema_version': 1, 'kind': 'original_private_port_event_v1',
        'phase': 'request', 'record_id': identity, 'request_event_id': identity,
        'producer_id': recorder.producer_id, 'process_id': _PROCESS_ID,
        'scope': dict(recorder.scope), 'invocation_id': invocation.identity,
        'invocation_sha256': invocation.fingerprint, 'parent_request_sha256': parent_sha,
        'order_domain': 'per_native_invocation_port_ordinal_v1', 'request': request,
        'target_loaded': target.manifest, 'target_loaded_sha256': target.sha256,
        'observation': _observation(recorder), 'outcome': None, 'leaf_records': [],
        'leaf_capture_failures': 0,
        'full_private_io_coverage_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False, 'original_first_ack_verified': False}
    if monitor:
        event.update(schema_version=9, kind=MONITOR_KIND, monitor_invocation=json.loads(invocation.payload))
    elif partial:
        event.update(schema_version=8, kind='original_partial_effect_port_event_v1', partial_invocation=partial_invocation)
    elif feature:
        event.update(schema_version=7, kind=ENTRY_FEATURE_KIND, predecision=predecision)
    elif service not in STATE_PORTS:
        event.update(schema_version=2, kind='original_service_port_event_v2')
    raw = canonical(validate_port_event(event))
    if not _submit(recorder, event):
        return None
    _count(recorder, 'port_started')
    port = _PortActivation(invocation, target, raw, threading.get_ident())
    if feature:
        try:
            from trading.original_feature_observation import finalize_native_feature_record
            observation = finalize_native_feature_record(port)
            if observation is not None:
                if _submit(recorder, observation):
                    from trading.native_entry_feature_source import _remember_native_feature_record
                    _remember_native_feature_record(port, observation['record_id'])
        except Exception:
            _failure(recorder)
    return port


def _finish(port, result, error):
    from trading.original_service_port_contract import encode_port_response, validate_port_event
    recorder = port.invocation.recorder
    if not port.current():
        raise ValueError('native target or port context changed before completion')
    event = port.request_event()
    if error is not None:
        if event['kind'] in {'original_retry_port_event_v1', 'original_fetch_port_event_v1'}:
            from trading.original_retry_port_contract import encode_retry_error
            tag = encode_retry_error(error)
        else:
            tag = _ERRORS.get(type(error))
        outcome = ({'status': 'raised', 'response': {'type': 'error', 'error': tag}}
                   if tag is not None else {'status': 'unsupported_error', 'response': None})
    else:
        try:
            if event['kind'] == 'original_fetch_port_event_v1':
                from trading.original_fetch_port_contract import encode_fetch_response
                packet = encode_fetch_response(event['request']['service'], result)
            elif event['kind'] == 'original_partial_effect_port_event_v1':
                if result is not None and type(result) is not bool:
                    raise ValueError('native partial effect returned another type')
                packet = {'type': 'value', 'value': result}
            elif event['kind'] == 'original_entry_feature_port_event_v1':
                if type(result) is not bool:
                    raise ValueError('native feature emitter returned another type')
                packet = {'type': 'value', 'value': result}
            else:
                packet = encode_port_response(event['request']['service'], result, kwargs=event['request']['kwargs'])
            outcome = {'status': 'returned', 'response': packet}
        except Exception:
            outcome = {'status': 'unsupported_return', 'response': None}
    if outcome['status'].startswith('unsupported_'):
        _failure(recorder)
    if event.get('kind') == 'original_futrend_monitor_port_event_v1':
        port.leaf_capture_failures = max(port.leaf_capture_failures, getattr(port.invocation, 'monitor_losses', 0))
    event.update(phase='completion', record_id=uuid4().hex,
                 observation=_observation(recorder), outcome=outcome,
                 leaf_records=list(port.leaves), leaf_capture_failures=port.leaf_capture_failures)
    if event['kind'] == 'original_retry_port_event_v1':
        event['retry_attempt_records'] = list(port.retry_attempt_records)
        event['retry_attempt_count'] = port.retry_attempt_count
    if event['kind'] == 'original_fetch_port_event_v1':
        event['fetch_records'] = list(port.fetch_records)
    validate_port_event(event)
    accepted = _submit(recorder, event)
    if accepted and event['kind'] == 'original_entry_feature_port_event_v1':
        from trading.native_entry_feature_source import _remember_native_feature_completion
        _remember_native_feature_completion(port, event['record_id'])
    _count(recorder, 'port_finished')
    return event, accepted


def invoke_original_port(host, service, function, args, kwargs=None):
    """Call the original target once, preserving return and exception identity.

    Only an explicitly enabled, current invocation of this exact owner may
    record. A failed/unconfigured child is masked so it cannot borrow a parent
    request. Observability failures do not veto or retry the native operation.
    """
    from trading.original_runtime_capture import _Invocation
    options = {} if kwargs is None else kwargs
    invocation = _RUNTIME.get()
    recorder = invocation.recorder if type(invocation) is _Invocation else None
    valid_owner = enabled = False
    try:
        valid_owner = (recorder is not None and recorder.owner is host and invocation.current())
        enabled = valid_owner and recorder.private_ports and recorder.roster_mode == 'actual_operands'
    except Exception:
        if recorder is not None:
            _failure(recorder)
    port = None
    if enabled:
        try:
            port = _begin(invocation, host, service, function, args, options)
        except Exception:
            _failure(recorder)
    owner_recorder = vars(recorder).get('_entry_owner_recorder') if enabled else None
    if owner_recorder is not None and service == 'service.claim_symbol_for_entry':
        import inspect,sys
        frame = inspect.currentframe().f_back
        try:
            try:
                bridge,bridge_code,bridge_globals=vars(owner_recorder)['_entry_owner_bridge']
                if (bridge.__code__ is not bridge_code or bridge.__globals__ is not bridge_globals
                        or sys.modules.get('trading.original_futrend_owner_capture') is None
                        or vars(sys.modules['trading.original_futrend_owner_capture']) is not bridge_globals
                        or bridge_globals.get('_bridge_call') is not bridge
                        or bridge_globals.get('FutrendOwnerRecorder') is not type(owner_recorder)
                        or bridge.__defaults__ is not None or bridge.__kwdefaults__ is not None
                        or bridge.__closure__ is not None):raise ValueError('held owner bridge changed')
                bridge(owner_recorder,'begin',invocation,host,function,args,options,frame)
            except Exception: _failure(recorder)
        finally: del frame
    runtime_token = _RUNTIME.set(None) if invocation is not None and not valid_owner else None
    token = _PORT.set(port)
    try:
        try:
            result = function(*args, **options)
        except BaseException as error:
            if port is not None:
                _count(recorder, 'port_native_errors')
                try:
                    _finish(port, None, error)
                except Exception:
                    _failure(recorder)
            raise
        else:
            if owner_recorder is not None and service == 'service.claim_symbol_for_entry':
                try:
                    bridge,bridge_code,bridge_globals=vars(owner_recorder)['_entry_owner_bridge']
                    if (bridge.__code__ is not bridge_code or bridge.__globals__ is not bridge_globals
                            or sys.modules.get('trading.original_futrend_owner_capture') is None
                        or vars(sys.modules['trading.original_futrend_owner_capture']) is not bridge_globals
                        or bridge_globals.get('_bridge_call') is not bridge
                            or bridge_globals.get('FutrendOwnerRecorder') is not type(owner_recorder)
                            or bridge.__defaults__ is not None or bridge.__kwdefaults__ is not None
                            or bridge.__closure__ is not None):raise ValueError('held owner bridge changed')
                    bridge(owner_recorder,'observe_claim_return',invocation,result)
                except Exception: _failure(recorder)
            if port is not None:
                try:
                    _finish(port, result, None)
                except Exception:
                    _failure(recorder)
            return result
    finally:
        _PORT.reset(token)
        if runtime_token is not None:
            _RUNTIME.reset(runtime_token)



def _native_monitor_target(invocation, host, service, function):
    from trading.original_runtime_capture import _MONITOR_KINDS
    if (json.loads(invocation.payload)['caller_kind'] not in _MONITOR_KINDS
            or not invocation.current() or invocation.recorder.owner is not host):
        raise ValueError('actual monitor port invocation required')
    roles = invocation.monitor_caller_frame.roles
    role = {'host.monitor_killswitch':'killswitch','host.monitor_funding':'funding'}.get(service,service)
    held = roles[role]
    if type(function) is MethodType:
        expected_owner = (host.safe_mode if service.startswith('safe_mode.')
            else host.state if service == 'state.monitor_get_all' else host)
        if function.__self__ is not expected_owner or function.__func__ is not held.function:
            raise ValueError('monitor method leaves its actual owner')
    elif function is not held.function:
        raise ValueError('monitor function differs from source-born target')
    if not held.matches(held.function):
        raise ValueError('loaded original monitor role changed')
