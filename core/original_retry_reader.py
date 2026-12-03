"""Read one declared native retry graph without execution or authority grants."""
from __future__ import annotations

from core.original_service_port_reader import _Budget, read_private_port_pair
from trading.original_persistence_receipts import canonical, digest

_KIND = 'original_retry_port_event_v1'
_CONTROL = frozenset(('KeyboardInterrupt', 'SystemExit'))
_FALSE = ('original_first_ack_verified', 'full_private_io_coverage_verified',
          'source_authority_verified', 'account_truth_verified', 'promotion_eligible')


def _same(left, right):
    return canonical(left) == canonical(right)


def _check_flags(pair):
    if any(pair.get(name) is not False for name in _FALSE):
        raise ValueError('native retry observations cannot grant authority')


def _raised_control(event):
    outcome = event['outcome']
    return (outcome['status'] == 'raised' and outcome['response']['error'] in _CONTROL)


def _within(outer_start, outer_end, child_start, child_end, previous_end):
    for earlier, later in ((outer_start, child_start), (child_start, child_end),
                           (child_end, outer_end), (previous_end, child_start)):
        if earlier is not None and later is not None and earlier > later:
            raise ValueError('native retry attempt is outside its original execution order')


def read_original_retry(connection, request_event_id, completion_event_id=None, *,
                        expected_scope, expected_invocation_id, cutoff_ms=None, _budget=None):
    """Join exactly the declared attempts using one cumulative read budget.

    Each supplied segment is independently pinned by the caller. RECORDED
    describes retained observations; point-in-time availability is separate.
    Missing declared children are loss, never permission to search for another
    attempt. This does not reproduce native exception classification or delays.
    """
    budget = _Budget() if _budget is None else _budget
    boundary = read_private_port_pair(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if boundary is None:
        budget.check()
        return None
    _check_flags(boundary)
    request, completion = boundary['request'], boundary['completion']
    if (request['kind'] != _KIND or request['schema_version'] != 3
            or request['request']['service'] != 'service.with_network_retry'
            or request['retry'] != {'role': 'boundary', 'attempt': None, 'max_attempts': 2}
            or request['scope']['bot'] != 'FUTREND' or request['scope']['market_type'] != 'swap'):
        raise ValueError('native retry reader needs its original FUTREND retry boundary')
    operation = request['request']['kwargs']['operation']
    if (type(operation) is not dict or set(operation) != {'callback', 'binding', 'binding_sha256'}
            or operation['callback'] != 'operation'
            or request['request']['kwargs']['max_attempts'] != 2):
        raise ValueError('invalid original native retry callback binding')
    loss = boundary['state'] == 'DATA_LOSS'
    pending = boundary['state'] == 'PENDING'
    attempts = []
    bounds = [boundary['linked_evidence_available_by_ms']]
    if completion is not None:
        declarations = completion['retry_attempt_records']
        attempt_count = completion['retry_attempt_count']
        if (type(declarations) is not list or len(declarations) > 2
                or type(attempt_count) is not int or not 0 <= attempt_count <= 2):
            raise ValueError('native retry attempt ledger exceeds its original limit')
        loss = loss or completion['leaf_capture_failures'] > 0
        if attempt_count != len(declarations):
            loss = True
        previous_ordinal = request['request']['ordinal']
        outer_start = request['observation']['monotonic_ns']
        outer_end = completion['observation']['monotonic_ns']
        previous_end = outer_start
        last_completion = None
        last_attempt = 0
        for index, declared in enumerate(declarations, 1):
            attempt = declared['attempt']
            if (type(attempt) is not int or not last_attempt < attempt <= 2
                    or (not loss and attempt != index)):
                raise ValueError('native retry attempts must be contiguous and ordered')
            last_attempt = attempt
            if attempt > attempt_count:
                loss = True
            child = read_private_port_pair(connection, declared['request_event_id'],
                declared['completion_event_id'], expected_scope=expected_scope,
                expected_invocation_id=expected_invocation_id, cutoff_ms=cutoff_ms, _budget=budget)
            if child is None:
                loss = True
                attempts.append({'attempt': attempt, 'state': 'MISSING', 'request': None, 'completion': None})
                bounds.append(None)
                continue
            _check_flags(child)
            start, end = child['request'], child['completion']
            if (digest(start) != declared['request_sha256'] or start['kind'] != _KIND
                    or start['schema_version'] != 3
                    or start['retry'] != {'role': 'operation', 'attempt': attempt, 'max_attempts': 2}
                    or start['request']['service'] != 'service.with_network_retry.operation'
                    or start['parent_request_sha256'] != request['request']['sha256']
                    or start['request']['args'] != [] or start['request']['kwargs'] != {}
                    or not _same(start['target_loaded'], operation['binding'])
                    or start['target_loaded_sha256'] != operation['binding_sha256']
                    or any(not _same(start[name], request[name]) for name in (
                        'scope', 'producer_id', 'process_id', 'invocation_id', 'invocation_sha256'))):
                raise ValueError('native retry child differs from its exact original boundary')
            ordinal = start['request']['ordinal']
            if type(ordinal) is not int or not previous_ordinal < ordinal <= 5000:
                raise ValueError('native retry child ordinals must increase after the boundary')
            previous_ordinal = ordinal
            if end is None:
                loss = True
            else:
                if digest(end) != declared['completion_sha256']:
                    raise ValueError('native retry completion differs from its declared hash')
                _within(outer_start, outer_end, start['observation']['monotonic_ns'],
                        end['observation']['monotonic_ns'], previous_end)
                previous_end = end['observation']['monotonic_ns']
                outcome = end['outcome']
                if index < len(declarations) and (outcome['status'] == 'returned' or _raised_control(end)):
                    raise ValueError('native retry cannot repeat a completed successful or interrupted callback')
                loss = loss or outcome['status'].startswith('unsupported_')
                last_completion = end if index == len(declarations) and attempt == attempt_count else None
            loss = loss or declared['queued'] is not True or child['state'] in ('DATA_LOSS', 'UNFINISHED')
            pending = pending or child['state'] == 'PENDING'
            attempts.append({**child, 'attempt': attempt})
            bounds.append(child['linked_evidence_available_by_ms'])
        if attempt_count == 0 and not declarations:
            loss = loss or not _raised_control(completion)
        elif last_completion is not None:
            last_outcome, outer_outcome = last_completion['outcome'], completion['outcome']
            interrupted_after_failure = (last_outcome['status'] == 'raised'
                                         and not _raised_control(last_completion)
                                         and _raised_control(completion))
            if (not last_outcome['status'].startswith('unsupported_')
                    and not outer_outcome['status'].startswith('unsupported_')
                    and not interrupted_after_failure
                    and not _same(last_outcome, outer_outcome)):
                raise ValueError('native retry boundary does not preserve its last callback outcome')
    recorded = completion is not None and not loss and not pending
    available = max(bounds) if recorded and all(value is not None for value in bounds) else None
    budget.check()
    return {'boundary': boundary, 'attempts': attempts,
        'state': 'DATA_LOSS' if loss else 'UNFINISHED' if completion is None else
                 'PENDING' if pending else 'RECORDED',
        'linked_evidence_available_by_ms': available,
        'linked_evidence_available_at_cutoff': (available is not None
                                              and (cutoff_ms is None or available <= cutoff_ms)),
        'read_scope': 'caller_supplied_pinned_segments',
        'retained_namespace_completeness_verified': False,
        'original_first_ack_verified': False, 'full_private_io_coverage_verified': False,
        'source_authority_verified': False, 'account_truth_verified': False,
        'promotion_eligible': False}
