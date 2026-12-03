"""Observe the actual fetch helper and its leaves; never substitute its I/O.

Only this invocation's explicitly published events enter its bounded ledger.
Missing observations stay local data loss, without vetoing the native call.
"""
from __future__ import annotations

from contextvars import ContextVar
import json
import threading
from uuid import uuid4

from trading.original_persistence_receipts import _PROCESS_ID, _RUNTIME, canonical, digest
from trading.original_service_port_capture import (
    _PORT, _MAX_CALLS, _PortActivation, _count, _failure, _finish, _observation, _submit,
    current_port,
)

_FETCH = ContextVar('original_fetch_capture', default=None)


def _capture_failed(recorder):
    port = _FETCH.get()
    if (type(port) is _PortActivation and port.invocation.recorder is recorder
            and port.invocation is _RUNTIME.get() and threading.get_ident() == port.thread_id):
        port.leaf_capture_failures = min(_MAX_CALLS, port.leaf_capture_failures + 1)


def _published(recorder, event, accepted):
    port = _FETCH.get()
    if (type(port) is not _PortActivation or port.invocation.recorder is not recorder
            or port.invocation is not _RUNTIME.get() or threading.get_ident() != port.thread_id):
        return
    try:
        from trading.original_fetch_port_contract import FETCH_KIND, MAX_FETCH_RECORDS
        if (not port.invocation.current() or not port.target.matches(port.target.function)
                or event['invocation_id'] != port.invocation.identity
                or event['kind'] not in {FETCH_KIND, 'original_retry_port_event_v1'}
                or len(port.fetch_records) >= MAX_FETCH_RECORDS):
            raise ValueError('fetch event publication escaped its native scope')
        port.fetch_records.append({'record_id': event['record_id'],
                                   'record_sha256': digest(event), 'queued': accepted})
    except Exception:
        _failure(recorder)


def _begin(invocation, host, service, function, args, kwargs):
    from trading.futrend_io_contract import build_request
    from trading.loaded_code_identity import freeze_function
    from trading.original_fetch_port_contract import (
        FETCH_KIND, FETCH_SERVICE, encode_fetch_operands, validate_fetch_target,
    )
    from trading.original_service_port_contract import validate_port_event
    validate_fetch_target(host, service, function)
    encoded_args, encoded_kwargs, generation = encode_fetch_operands(host, service, args, kwargs)
    target = freeze_function(function)
    parent = current_port(invocation)
    if service == FETCH_SERVICE:
        if invocation.port_ordinal != 0 or parent is not None or _FETCH.get() is not None:
            raise ValueError('native fetch boundary must start its own invocation')
    else:
        fetch = _FETCH.get()
        if (type(fetch) is not _PortActivation or fetch.invocation is not invocation
                or parent is None or threading.get_ident() != fetch.thread_id):
            raise ValueError('native fetch leaf needs its active original helper')
    parent_sha = parent.request_event()['request']['sha256'] if parent is not None else None
    invocation.port_ordinal += 1
    if invocation.port_ordinal > _MAX_CALLS:
        raise ValueError('native fetch port budget exceeded')
    context = digest({'invocation_sha256': invocation.fingerprint,
                      'parent_request_sha256': parent_sha, 'target_loaded_sha256': target.sha256})
    request = build_request(service=service, args=encoded_args, kwargs=encoded_kwargs,
        decision_event_id=invocation.identity, ordinal=invocation.port_ordinal,
        decision_sha256=invocation.fingerprint, context_sha256=context,
        continuation_sha256=invocation.fingerprint, process_id=_PROCESS_ID,
        state_generation=generation)
    identity = uuid4().hex
    event = {'schema_version': 4, 'kind': FETCH_KIND,
        'phase': 'request', 'record_id': identity, 'request_event_id': identity,
        'producer_id': invocation.recorder.producer_id, 'process_id': _PROCESS_ID,
        'scope': dict(invocation.recorder.scope), 'invocation_id': invocation.identity,
        'invocation_sha256': invocation.fingerprint, 'parent_request_sha256': parent_sha,
        'order_domain': 'per_native_invocation_port_ordinal_v1', 'request': request,
        'target_loaded': target.manifest, 'target_loaded_sha256': target.sha256,
        'observation': _observation(invocation.recorder), 'outcome': None,
        'leaf_records': [], 'leaf_capture_failures': 0,
        'fetch_invocation': json.loads(invocation.payload), 'fetch_records': [],
        'full_private_io_coverage_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False, 'original_first_ack_verified': False}
    raw = canonical(validate_port_event(event))
    if not _submit(invocation.recorder, event):
        _capture_failed(invocation.recorder)
        return None
    _count(invocation.recorder, 'port_started')
    return _PortActivation(invocation, target, raw, threading.get_ident())


def invoke_original_fetch(host, service, function, args, kwargs=None):
    """Call the exact supplied target once, retaining object/error identity."""
    from trading.original_runtime_capture import _Invocation
    options = {} if kwargs is None else kwargs
    invocation = _RUNTIME.get()
    recorder = invocation.recorder if type(invocation) is _Invocation else None
    port = None
    valid_owner = enabled = False
    try:
        valid_owner = (recorder is not None and recorder.owner is host and invocation.current())
        enabled = (valid_owner and recorder.fetch_ports
                   and invocation.caller is not None
                   and json.loads(invocation.payload)['caller_kind'] == 'private_fetch_closes')
    except Exception:
        if recorder is not None:
            _failure(recorder)
    if enabled:
        try:
            port = _begin(invocation, host, service, function, args, options)
        except Exception:
            _failure(recorder)
    runtime_token = _RUNTIME.set(None) if invocation is not None and not valid_owner else None
    token = _PORT.set(port)
    root = service == 'host.fetch_closes'
    fetch_token = _FETCH.set(port) if root else None
    try:
        try:
            result = function(*args, **options)
        except BaseException as error:
            if port is not None:
                _count(recorder, 'port_native_errors')
                if root:
                    _FETCH.reset(fetch_token)
                    fetch_token = None
                try:
                    _finish(port, None, error)
                except Exception:
                    _failure(recorder)
            raise
        else:
            if port is not None:
                if root:
                    _FETCH.reset(fetch_token)
                    fetch_token = None
                try:
                    _finish(port, result, None)
                except Exception:
                    _failure(recorder)
            return result
    finally:
        if fetch_token is not None:
            _FETCH.reset(fetch_token)
        _PORT.reset(token)
        if runtime_token is not None:
            _RUNTIME.reset(runtime_token)
