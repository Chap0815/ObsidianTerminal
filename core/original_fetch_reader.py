"""Read one declared original fetch graph, without account or source grants."""
from __future__ import annotations

from core.original_service_port_reader import _Budget, _read, read_private_port_pair
from core.original_retry_reader import read_original_retry
from trading.original_persistence_receipts import canonical, digest

_KIND = 'original_fetch_port_event_v1'
_RETRY = 'original_retry_port_event_v1'
_FALSE = ('original_first_ack_verified', 'full_private_io_coverage_verified',
          'source_authority_verified', 'account_truth_verified', 'promotion_eligible')


def _same(a, b):
    return canonical(a) == canonical(b)


def _flags(value, *, event=False):
    fields = _FALSE[:-1] if event else _FALSE
    if any(value.get(name) is not False for name in fields):
        raise ValueError('original fetch observations cannot confer authority')


def read_original_fetch(connection, request_event_id, completion_event_id=None, *,
                        expected_scope, expected_invocation_id, cutoff_ms=None):
    """Join this graph only; incomplete graphs do not invalidate other captures.

    The caller pins the supplied segment snapshots. The ledger is an observed
    roster, not an inventory of a whole database, account, session or day.
    Retention and point-in-time availability are reported independently.
    """
    budget = _Budget()
    boundary = read_private_port_pair(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, _budget=budget)
    if boundary is None:
        return None
    _flags(boundary)
    root, final = boundary['request'], boundary['completion']
    if (root['kind'] != _KIND or root['schema_version'] != 4
            or root['request']['service'] != 'host.fetch_closes'
            or root['request']['ordinal'] != 1 or root['parent_request_sha256'] is not None
            or root['scope']['bot'] != 'FUTREND' or root['scope']['market_type'] != 'swap'):
        raise ValueError('original fetch needs its own original FUTREND root')
    binding = root['fetch_invocation']
    if (binding['caller_kind'] != 'private_fetch_closes'
            or binding['caller_loaded_sha256'] != root['target_loaded_sha256']
            or binding['invocation_id'] != root['invocation_id']
            or digest(binding) != root['invocation_sha256']):
        raise ValueError('original fetch differs from its exact invocation binding')
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    loss = boundary['state'] == 'DATA_LOSS'
    pending = boundary['state'] == 'PENDING'
    records, pairs, retries = [], [], []
    bounds = [boundary['linked_evidence_available_by_ms']]
    if final is not None:
        declarations = final['fetch_records']
        if type(declarations) is not list or len(declarations) > 10000:
            raise ValueError('original fetch event ledger exceeds its limit')
        seen = {root['record_id'], final['record_id']}
        for declaration in declarations:
            identity = declaration['record_id']
            if identity in seen:
                raise ValueError('original fetch event identity repeats')
            seen.add(identity)
            row = _read(connections, identity, budget)
            loss = loss or declaration['queued'] is not True
            if row is None:
                loss = True
                records.append({**declaration, 'event': None})
                continue
            event = row['record']
            if (digest(event) != declaration['record_sha256']
                    or event['kind'] not in (_KIND, _RETRY)
                    or any(not _same(event[name], root[name]) for name in (
                        'scope', 'producer_id', 'process_id', 'invocation_id', 'invocation_sha256'))):
                raise ValueError('original fetch declared event differs from its binding')
            _flags(event, event=True)
            if event['kind'] == _KIND and (event['request']['service'] == 'host.fetch_closes'
                    or not _same(event['fetch_invocation'], binding)):
                raise ValueError('original fetch contains a foreign fetch invocation')
            pending = pending or row['witness'] is None
            records.append({**declaration, 'event': event})
        starts = {row['event']['record_id']: row['event'] for row in records
                  if row['event'] is not None and row['event']['phase'] == 'request'}
        ends = {}
        for row in records:
            event = row['event']
            if event is not None and event['phase'] == 'completion':
                identity = event['request_event_id']
                if identity in ends:
                    raise ValueError('original fetch request has multiple completions')
                ends[identity] = event
                if identity not in starts:
                    loss = True
        if not starts:
            loss = True
        stack, ordinal = [root], 1
        previous_time = root['observation']['monotonic_ns']
        for row in records:
            event = row['event']
            if event is None:
                continue
            now = event['observation']['monotonic_ns']
            if previous_time is not None and now is not None and now < previous_time:
                raise ValueError('original fetch event time order moved backwards')
            if now is not None:
                previous_time = now
            if event['phase'] == 'request':
                current = event['request']['ordinal']
                if current <= ordinal or (not loss and current != ordinal + 1):
                    raise ValueError('original fetch request ordinals are not contiguous')
                ordinal = current
                if not loss and event['parent_request_sha256'] != stack[-1]['request']['sha256']:
                    raise ValueError('original fetch request left its original parent stack')
                stack.append(event)
                end = ends.get(event['record_id'])
                pair = read_private_port_pair(connection, event['record_id'],
                    None if end is None else end['record_id'], expected_scope=expected_scope,
                    expected_invocation_id=expected_invocation_id, cutoff_ms=cutoff_ms, _budget=budget)
                _flags(pair)
                pairs.append(pair)
                loss = loss or pair['state'] in ('DATA_LOSS', 'UNFINISHED')
                pending = pending or pair['state'] == 'PENDING'
                bounds.append(pair['linked_evidence_available_by_ms'])
            elif not loss:
                if len(stack) == 1 or event['request_event_id'] != stack[-1]['record_id']:
                    raise ValueError('original fetch completion left its original parent stack')
                stack.pop()
        if not loss and len(stack) != 1:
            loss = True
        stop = final['observation']['monotonic_ns']
        if previous_time is not None and stop is not None and stop < previous_time:
            raise ValueError('original fetch completion precedes its children')
        by_id = {pair['request']['record_id']: pair for pair in pairs}
        retry_operations = set()
        facts = binding['caller_facts']
        timeframes = [pair for pair in pairs if pair['request']['request']['service'] == 'host._timeframe']
        if len(timeframes) > 1:
            raise ValueError('original fetch repeats its native timeframe read')
        if not timeframes:
            loss = True
        timeframe = None
        if timeframes and timeframes[0]['completion'] is not None:
            result = timeframes[0]['completion']['outcome']
            if result['status'] == 'returned':
                timeframe = result['response']['value']
        for pair in pairs:
            event = pair['request']
            if event['kind'] == _RETRY and event['retry']['role'] == 'boundary':
                if event['parent_request_sha256'] != root['request']['sha256']:
                    raise ValueError('original fetch retry is outside its root')
                operands = event['request']['kwargs']['operation']['binding']['operands']
                if operands['full_symbol'] != facts['symbol'] or operands['need'] != facts['need']:
                    raise ValueError('original fetch callback operands differ from its root')
                if timeframe is not None and operands['tf'] != timeframe:
                    raise ValueError('original fetch callback differs from its native timeframe')
                graph = read_original_retry(connection, event['record_id'],
                    None if pair['completion'] is None else pair['completion']['record_id'],
                    expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
                    cutoff_ms=cutoff_ms, _budget=budget)
                retries.append(graph)
                if len(retries) > 1:
                    raise ValueError('original fetch repeats its native retry boundary')
                loss = loss or graph['state'] in ('DATA_LOSS', 'UNFINISHED')
                pending = pending or graph['state'] == 'PENDING'
                bounds.append(graph['linked_evidence_available_by_ms'])
                for attempt in graph['attempts']:
                    if attempt.get('request') is None:
                        loss = True
                        continue
                    child = attempt['request']
                    retry_operations.add(child['record_id'])
                    if child['record_id'] not in by_id:
                        loss = True
                    for part in ('request', 'completion'):
                        if attempt.get(part) is not None and attempt[part]['record_id'] not in seen:
                            loss = True
        for pair in pairs:
            event = pair['request']
            if (event['kind'] == _RETRY and event['retry']['role'] == 'operation'
                    and event['record_id'] not in retry_operations):
                if not loss:
                    raise ValueError('original fetch has an undeclared retry operation')
    recorded = final is not None and not loss and not pending
    available = max(bounds) if recorded and all(value is not None for value in bounds) else None
    budget.check()
    return {'boundary': boundary, 'records': records, 'pairs': pairs, 'retries': retries,
        'state': 'DATA_LOSS' if loss else 'UNFINISHED' if final is None else
                 'PENDING' if pending else 'RECORDED',
        'linked_evidence_available_by_ms': available,
        'linked_evidence_available_at_cutoff': available is not None and
            (cutoff_ms is None or available <= cutoff_ms),
        'cutoff_ms': cutoff_ms,
        'read_scope': 'caller_supplied_pinned_segments',
        'retained_namespace_completeness_verified': False,
        **{name: False for name in _FALSE}}
