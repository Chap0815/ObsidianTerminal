"""Observe the existing retry and its actual unchanged operation() calls.

No callback replacement, retry decision, source/account approval or new worker
is introduced. Unsupported observation is isolated from native execution.
"""
from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass
import sys
import threading
from types import ModuleType
from uuid import uuid4

from trading.original_persistence_receipts import _PROCESS_ID, _RUNTIME, canonical, digest
from trading.original_service_port_capture import (
    _PORT, _PortActivation, _count, _failure, _finish, _observation, _submit,
    current_port, leaf_capture_failed,
)

_RETRY = ContextVar('original_native_retry_boundary', default=None)


@dataclass
class _RetryActivation:
    port: object
    callback: object
    max_attempts: int
    attempts: int = 0

    def current(self, operation):
        return (_RETRY.get() is self and _PORT.get() is self.port
                and self.port.current() and operation is self.callback.function
                and self.callback.matches(operation))


def _event(invocation, target, service, args, kwargs, retry, parent):
    from trading.futrend_io_contract import build_request
    from trading.original_retry_port_contract import retry_context
    from trading.original_service_port_contract import validate_port_event
    recorder = invocation.recorder
    invocation.port_ordinal += 1
    if invocation.port_ordinal > 5000:
        raise ValueError('native invocation port budget exceeded')
    context = retry_context(invocation.fingerprint, parent, target.sha256, retry)
    request = build_request(service=service, args=args, kwargs=kwargs,
        decision_event_id=invocation.identity, ordinal=invocation.port_ordinal,
        decision_sha256=invocation.fingerprint, context_sha256=context,
        continuation_sha256=invocation.fingerprint, process_id=_PROCESS_ID,
        state_generation=None)
    identity = uuid4().hex
    event = {'schema_version': 3, 'kind': 'original_retry_port_event_v1',
        'phase': 'request', 'record_id': identity, 'request_event_id': identity,
        'producer_id': recorder.producer_id, 'process_id': _PROCESS_ID,
        'scope': dict(recorder.scope), 'invocation_id': invocation.identity,
        'invocation_sha256': invocation.fingerprint, 'parent_request_sha256': parent,
        'order_domain': 'per_native_invocation_port_ordinal_v1', 'request': request,
        'target_loaded': target.manifest, 'target_loaded_sha256': target.sha256,
        'retry': retry, 'retry_attempt_records': [], 'retry_attempt_count': 0,
        'observation': _observation(recorder), 'outcome': None, 'leaf_records': [],
        'leaf_capture_failures': 0, 'full_private_io_coverage_verified': False,
        'source_authority_verified': False, 'account_truth_verified': False,
        'original_first_ack_verified': False}
    raw = canonical(validate_port_event(event))
    if not _submit(recorder, event):
        return None
    _count(recorder, 'port_started')
    return _PortActivation(invocation, target, raw, threading.get_ident())


def _begin_retry(invocation, host, function, args, kwargs, bindings):
    from inspect import getattr_static
    from trading.loaded_code_identity import freeze_function
    from trading.original_retry_callback_identity import freeze_known_callback
    from trading.original_retry_port_contract import RETRY_SERVICE
    module = sys.modules.get('bot_utils.network_retry')
    if (type(module) is not ModuleType or function is not module.__dict__.get('with_network_retry')
            or type(args) not in (tuple, list) or args or type(kwargs) is not dict
            or set(kwargs) != {'operation', 'action_label', 'max_attempts', 'base_delay', 'shutdown_event'}
            or kwargs['shutdown_event'] is not getattr_static(host, '_shutdown_event')):
        raise ValueError('unsupported original retry call')
    callback = freeze_known_callback(host, kwargs['operation'], bindings)
    frozen = {**kwargs, 'operation': {'callback': 'operation', 'binding': callback.manifest,
                                    'binding_sha256': callback.sha256},
              'shutdown_event': {'reference': 'shutdown'}}
    parent = current_port(invocation)
    parent_sha = parent.request_event()['request']['sha256'] if parent is not None else None
    port = _event(invocation, freeze_function(function), RETRY_SERVICE, [], frozen,
                  {'role': 'boundary', 'attempt': None, 'max_attempts': 2}, parent_sha)
    return None if port is None else _RetryActivation(port, callback, 2)


def _begin_operation(activation, operation, attempt):
    from trading.original_retry_port_contract import OPERATION_SERVICE
    if (not activation.current(operation) or type(attempt) is not int
            or attempt != activation.attempts + 1 or attempt > activation.max_attempts):
        raise ValueError('native callback left its exact retry boundary')
    activation.attempts = attempt
    outer = activation.port
    port = _event(outer.invocation, activation.callback, OPERATION_SERVICE, [], {},
        {'role': 'operation', 'attempt': attempt, 'max_attempts': activation.max_attempts},
        outer.request_event()['request']['sha256'])
    if port is None:
        raise ValueError('native callback request was not queued')
    declaration = {'attempt': attempt, 'request_event_id': port.request_event()['record_id'],
        'request_sha256': digest(port.request_event()), 'completion_event_id': None,
        'completion_sha256': None, 'queued': False}
    outer.retry_attempt_records.append(declaration)
    return port, declaration


def _lost(port):
    _failure(port.invocation.recorder)
    port.leaf_capture_failures = min(5000, port.leaf_capture_failures + 1)


def _lost_parent(invocation):
    try:
        leaf_capture_failed(invocation)
    except Exception:
        # Owner qualification can itself be the failing observation. Do not
        # repeat an unsafe owner/descriptor read outside the protected path.
        pass


def _complete(port, result, error, declaration=None):
    try:
        event, queued = _finish(port, result, error)
        if declaration is not None:
            declaration.update(completion_event_id=event['record_id'],
                               completion_sha256=digest(event), queued=queued)
    except Exception:
        _lost(port)


def _check_callback(activation):
    try:
        unchanged = activation.callback.matches(activation.callback.function)
    except Exception:
        unchanged = False
    if not unchanged:
        _lost(activation.port)


def invoke_original_retry(host, function, args, kwargs, bindings):
    """Keep the original callable, operation object and keyword evaluation order."""
    from trading.original_runtime_capture import _Invocation
    invocation = _RUNTIME.get()
    recorder = invocation.recorder if type(invocation) is _Invocation else None
    valid = False
    activation = None
    try:
        valid = recorder is not None and recorder.owner is host and invocation.current()
        if valid and recorder.retry_ports:
            activation = _begin_retry(invocation, host, function, args, kwargs, bindings)
    except Exception:
        if recorder is not None:
            _failure(recorder)
        _lost_parent(invocation)
    # A disabled or unqualified nested call cannot borrow a parent's boundary.
    runtime_token = _RUNTIME.set(None) if invocation is not None and not valid else None
    retry_token = _RETRY.set(activation)
    port_token = _PORT.set(activation.port if activation is not None else None)
    try:
        try:
            result = function(*args, **kwargs)
        except BaseException as error:
            if activation is not None:
                _count(recorder, 'port_native_errors')
                _check_callback(activation)
                _complete(activation.port, None, error)
            raise
        else:
            if activation is not None:
                _check_callback(activation)
                _complete(activation.port, result, None)
            return result
    finally:
        _PORT.reset(port_token)
        _RETRY.reset(retry_token)
        if runtime_token is not None:
            _RUNTIME.reset(runtime_token)


def invoke_original_retry_operation(operation, attempt):
    """Exactly one original operation() call, at the native retry call site."""
    activation = _RETRY.get()
    port = declaration = None
    runtime_token = None
    if type(activation) is _RetryActivation:
        invocation = activation.port.invocation
        local_context = (_RUNTIME.get() is invocation
                         and threading.get_ident() == invocation.thread_id)
        local_boundary = (local_context and _PORT.get() is activation.port
                          and operation is activation.callback.function)
        if local_boundary and type(attempt) is int and 1 <= attempt <= activation.max_attempts:
            activation.port.retry_attempt_count = attempt
        try:
            port, declaration = _begin_operation(activation, operation, attempt)
        except Exception:
            if local_context:
                _lost(activation.port)
            else:
                _failure(invocation.recorder)
            _lost_parent(invocation)
            runtime_token = _RUNTIME.set(None)
    # Even a nested retry with the same operation must not borrow the currently
    # active operation's parent. Mask it until the exact native call returns.
    token = _PORT.set(port)
    retry_token = _RETRY.set(activation if port is not None else None)
    try:
        try:
            result = operation()
        except BaseException as error:
            if port is not None:
                _count(port.invocation.recorder, 'port_native_errors')
                _complete(port, None, error, declaration)
            raise
        else:
            if port is not None:
                _complete(port, result, None, declaration)
            return result
    finally:
        _RETRY.reset(retry_token)
        _PORT.reset(token)
        if runtime_token is not None:
            _RUNTIME.reset(runtime_token)
