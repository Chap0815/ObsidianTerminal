"""Execute the actual fetch helper over the existing bounded replay I/O engine.

Native records keep their original identities. Replay request identities belong
to an explicitly derived domain; no OriginalTrace or durable ACK is invented.
"""
from __future__ import annotations

from copy import deepcopy
from queue import Empty
import threading
import time
import math

from trading.original_persistence_receipts import canonical, digest

_FALSE = ('original_first_ack_verified', 'full_private_io_coverage_verified',
          'source_authority_verified', 'account_truth_verified', 'promotion_eligible')


def _decode_fetch_response(packet):
    """Extend only this decoder; SDK classes load only for their error tags."""
    if (type(packet) is dict and set(packet) == {'type', 'error'}
            and type(packet['type']) is str and packet['type'] == 'error'
            and type(packet['error']) is str):
        tag = packet['error']
        if tag in ('TimeoutError', 'ConnectionError'):
            native = {'TimeoutError': TimeoutError, 'ConnectionError': ConnectionError}[tag]
            return native('recorded original fetch I/O failure')
        if tag == 'RetryForbiddenError':
            from bot_utils.network_retry import RetryForbiddenError
            return RetryForbiddenError('recorded original fetch I/O failure')
        if tag in ('RateLimitExceeded', 'DDoSProtection', 'NetworkError', 'RequestTimeout',
                   'ExchangeError', 'InvalidOrder', 'InsufficientFunds'):
            from ccxt.base.errors import (RateLimitExceeded, DDoSProtection, NetworkError,
                RequestTimeout, ExchangeError, InvalidOrder, InsufficientFunds)
            native = {'RateLimitExceeded': RateLimitExceeded, 'DDoSProtection': DDoSProtection,
                'NetworkError': NetworkError, 'RequestTimeout': RequestTimeout,
                'ExchangeError': ExchangeError, 'InvalidOrder': InvalidOrder,
                'InsufficientFunds': InsufficientFunds}[tag]
            return native('recorded original fetch I/O failure')
    from tools.futrend_caller_replay import _decode
    return _decode(packet)


def _same(left, right):
    return canonical(left) == canonical(right)


def _qualified(value, *, cutoff_ms=None):
    available = value.get('linked_evidence_available_by_ms') if type(value) is dict else None
    if (type(value) is not dict or value.get('state') != 'RECORDED'
            or value.get('linked_evidence_available_at_cutoff') is not True
            or type(available) is not int or not 0 < available < 2**63
            or (cutoff_ms is not None and available > cutoff_ms)
            or value.get('retained_namespace_completeness_verified') is not False
            or any(value.get(name) is not False for name in _FALSE)):
        raise ValueError('fetch replay needs a retained timely graph without authority grants')


def _check_deadline(deadline):
    if time.monotonic() >= deadline:
        raise TimeoutError('original fetch replay time budget exceeded')


def _preflight(value, deadline):
    """Bound plain input before cloning; aliases are charged per occurrence."""
    remaining, nodes = 32 * 1024 * 1024, 0
    stack, active = [('visit', value, 0)], set()
    while stack:
        _check_deadline(deadline)
        role, current, depth = stack.pop()
        if role == 'leave':
            active.remove(id(current))
            continue
        nodes += 1
        if nodes > 200000 or depth > 128:
            raise ValueError('fetch replay input exceeds its node or depth budget')
        kind = type(current)
        if kind in (dict, list):
            if id(current) in active:
                raise ValueError('fetch replay input cannot contain cycles')
            count = len(current)
            if count > 200000 - nodes or len(stack) + count * 2 > 400000:
                raise ValueError('fetch replay input exceeds its node budget')
            active.add(id(current))
            stack.append(('leave', current, depth))
            if kind is dict:
                for key, item in current.items():
                    if type(key) is not str:
                        raise ValueError('fetch replay input keys must be plain strings')
                    stack.append(('visit', item, depth + 1))
                    stack.append(('visit', key, depth + 1))
            else:
                stack.extend(('visit', item, depth + 1) for item in current)
            remaining -= 2 + count
        elif kind is str:
            if len(current) > remaining:
                raise ValueError('fetch replay input exceeds its byte budget')
            remaining -= 2 + len(current.encode('utf-8'))
        elif kind is int:
            bits = current.bit_length()
            if bits > 16384:
                raise ValueError('fetch replay input integer exceeds its budget')
            remaining -= 2 + bits * 30103 // 100000
        elif kind is float:
            if not math.isfinite(current):
                raise ValueError('fetch replay input must contain finite plain numbers')
            remaining -= 24
        elif current is None or kind is bool:
            remaining -= 5
        else:
            raise ValueError('fetch replay input must be bounded plain JSON')
        if remaining < 0:
            raise ValueError('fetch replay input exceeds its byte budget')


def _validate_graph(graph, deadline):
    from trading.original_service_port_contract import validate_port_event
    if 'cutoff_ms' not in graph:
        raise ValueError('fetch replay needs its explicit availability cutoff')
    cutoff = graph['cutoff_ms']
    if cutoff is not None and (type(cutoff) is not int or not 0 < cutoff < 2**63):
        raise ValueError('invalid fetch replay availability cutoff')
    _qualified(graph, cutoff_ms=cutoff)
    boundary = graph['boundary']
    _qualified(boundary, cutoff_ms=cutoff)
    root = validate_port_event(boundary['request'])
    final = validate_port_event(boundary['completion'])
    if (root['kind'] != 'original_fetch_port_event_v1'
            or root['request']['service'] != 'host.fetch_closes'
            or final['request_event_id'] != root['record_id']):
        raise ValueError('fetch replay requires its actual original root')
    variable = {'record_id', 'phase', 'observation', 'outcome', 'leaf_records',
                'leaf_capture_failures', 'fetch_records'}
    if not _same({k: v for k, v in root.items() if k not in variable},
                 {k: v for k, v in final.items() if k not in variable}):
        raise ValueError('fetch replay root pair differs')
    rows = graph['records']
    if (type(rows) is not list or len(rows) > 10000
            or not _same([{key: row[key] for key in ('record_id', 'record_sha256', 'queued')}
                          for row in rows], final['fetch_records'])):
        raise ValueError('fetch replay event roster differs from its original declaration')
    events = {root['record_id']: root, final['record_id']: final}
    for row in rows:
        _check_deadline(deadline)
        event = validate_port_event(row['event'])
        if (row['queued'] is not True or row['record_id'] != event['record_id']
                or row['record_sha256'] != digest(event) or event['record_id'] in events
                or event['kind'] not in ('original_fetch_port_event_v1', 'original_retry_port_event_v1')
                or any(not _same(event[name], root[name]) for name in (
                    'scope', 'producer_id', 'process_id', 'invocation_id', 'invocation_sha256'))):
            raise ValueError('fetch replay declared event is missing, repeated or changed')
        events[event['record_id']] = event
    pairs = []
    for pair in [boundary, *graph['pairs']]:
        _check_deadline(deadline)
        _qualified(pair, cutoff_ms=cutoff)
        start, end = pair['request'], pair['completion']
        mutable = variable | {'retry_attempt_records', 'retry_attempt_count'}
        if (not _same(start, events.get(start['record_id']))
                or not _same(end, events.get(end['record_id']))
                or end['request_event_id'] != start['record_id']
                or start['request']['sha256'] != end['request']['sha256']
                or not _same({k: v for k, v in start.items() if k not in mutable},
                             {k: v for k, v in end.items() if k not in mutable})
                or end['leaf_capture_failures']
                or any(declared['queued'] is not True for declared in end['leaf_records'])
                or not _same(pair['leaf_records'], [{**row, 'state': 'RECORDED'}
                                                   for row in end['leaf_records']])):
            raise ValueError('fetch replay pair or linked evidence is incomplete')
        if end['outcome']['status'] not in ('returned', 'raised'):
            raise ValueError('fetch replay cannot execute an unsupported native observation')
        if (end['outcome']['status'] == 'raised'
                and end['outcome']['response']['error'] in ('KeyboardInterrupt', 'SystemExit')):
            raise ValueError('native control interruption is retained but not replayable')
        pairs.append(pair)
    if graph['linked_evidence_available_by_ms'] != max(
            pair['linked_evidence_available_by_ms'] for pair in pairs):
        raise ValueError('fetch replay graph availability differs from its linked pairs')
    for pair in pairs:
        available = pair['linked_evidence_available_by_ms']
        for event in (pair['request'], pair['completion']):
            upper = event['observation']['upper_ms']
            if upper is None or upper > available:
                raise ValueError('fetch replay pair availability contradicts its native clock binding')
    identities = [event['record_id'] for pair in pairs for event in (pair['request'], pair['completion'])]
    if len(identities) != len(set(identities)) or set(identities) != set(events):
        raise ValueError('fetch replay pairs do not cover exactly its declared event roster')
    stack, ordinal = [root], 1
    previous_time = root['observation']['monotonic_ns']
    for row in rows:
        event = row['event']
        now = event['observation']['monotonic_ns']
        if previous_time is not None and now is not None and now < previous_time:
            raise ValueError('fetch replay observation time order changed')
        if now is not None:
            previous_time = now
        if event['phase'] == 'request':
            ordinal += 1
            if (event['request']['ordinal'] != ordinal
                    or event['parent_request_sha256'] != stack[-1]['request']['sha256']):
                raise ValueError('fetch replay event ordering or parent changed')
            stack.append(event)
        else:
            if len(stack) == 1 or event['request_event_id'] != stack[-1]['record_id']:
                raise ValueError('fetch replay completion ordering changed')
            stack.pop()
    if len(stack) != 1:
        raise ValueError('fetch replay is missing a native completion')
    stop = final['observation']['monotonic_ns']
    if previous_time is not None and stop is not None and stop < previous_time:
        raise ValueError('fetch replay root completion precedes its children')
    return root, final, pairs[1:]


def _plan(root, pairs):
    by_parent = {}
    for pair in pairs:
        by_parent.setdefault(pair['request']['parent_request_sha256'], []).append(pair)
    for children in by_parent.values():
        children.sort(key=lambda pair: pair['request']['request']['ordinal'])
    steps, visited = [], set()

    def add(pair):
        event = pair['request']
        identity, sha = event['record_id'], event['request']['sha256']
        if identity in visited:
            raise ValueError('fetch replay repeats a native request')
        visited.add(identity)
        children = by_parent.get(sha, [])
        if event['kind'] == 'original_retry_port_event_v1':
            if event['retry']['role'] != 'boundary' or not children:
                raise ValueError('fetch replay retry needs its actual operation calls')
            declarations = pair['completion']['retry_attempt_records']
            if pair['completion']['retry_attempt_count'] != len(children) or len(declarations) != len(children):
                raise ValueError('fetch replay retry ledger is incomplete')
            steps.append(('retry_boundary', pair, None, None))
            for index, (child, declaration) in enumerate(zip(children, declarations), 1):
                start, end = child['request'], child['completion']
                marker = event['request']['kwargs']['operation']
                if (start['kind'] != 'original_retry_port_event_v1'
                        or start['retry'] != {'role': 'operation', 'attempt': index, 'max_attempts': 2}
                        or declaration != {'attempt': index, 'request_event_id': start['record_id'],
                            'request_sha256': digest(start), 'completion_event_id': end['record_id'],
                            'completion_sha256': digest(end), 'queued': True}
                        or not _same(start['target_loaded'], marker['binding'])
                        or start['target_loaded_sha256'] != marker['binding_sha256']):
                    raise ValueError('fetch replay callback binding differs from its native retry')
                visited.add(start['record_id'])
                for leaf in by_parent.get(start['request']['sha256'], []):
                    add(leaf)
                steps.append(('callback_result', child, pair, index))
        else:
            if children or event['kind'] != 'original_fetch_port_event_v1':
                raise ValueError('fetch replay leaf has unsupported nested I/O')
            steps.append(('port', pair, None, None))
    for child in by_parent.get(root['request']['sha256'], []):
        add(child)
    if len(visited) != len(pairs):
        raise ValueError('fetch replay has events outside its actual helper graph')
    return steps


def replay_original_fetch(graph, *, max_seconds=30.0):
    """Execute canonical parsing and callbacks; never contact an account/network."""
    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30:
        raise ValueError('invalid fetch replay time budget')
    deadline = time.monotonic() + max_seconds
    if (type(graph) is not dict or type(graph.get('records')) is not list
            or len(graph['records']) > 10000 or type(graph.get('pairs')) is not list
            or len(graph['pairs']) > 5000):
        raise ValueError('original fetch replay graph exceeds its declared event limits')
    _preflight(graph, deadline)
    graph = deepcopy(graph)
    root, final, pairs = _validate_graph(graph, deadline)
    from trading import futrend_flow_helpers as flow
    from trading.loaded_code_identity import freeze_function
    from tools.futrend_caller_replay import (
        _IO, _Operation, _Reference, _Services, _Stop, _encode, _validate_native_return,
    )
    frozen = freeze_function(flow.fetch_futrend_closes)
    if frozen.sha256 != root['target_loaded_sha256'] or not _same(frozen.manifest, root['target_loaded']):
        raise ValueError('fetch replay canonical loaded helper differs from its recording')
    from types import CodeType
    from trading.loaded_code_identity import _Encoder, _python_identity
    codes = [code for code in frozen.function.__code__.co_consts
             if type(code) is CodeType and code.co_name == '_fetch_once']
    if len(codes) != 1:
        raise ValueError('fetch replay needs its exact canonical callback code')
    for pair in pairs:
        event = pair['request']
        if event['kind'] == 'original_retry_port_event_v1' and event['retry']['role'] == 'boundary':
            binding = event['request']['kwargs']['operation']['binding']
            encoder = _Encoder()
            current = {'code_sha256': encoder.digest(codes[0], code=True).hex(),
                       'defaults_sha256': encoder.digest(None).hex(),
                       'kwdefaults_sha256': encoder.digest(None).hex(),
                       'python': _python_identity(), 'freevars': list(codes[0].co_freevars)}
            if any(not _same(binding[name], value) for name, value in current.items()):
                raise ValueError('fetch replay callback loaded code differs from its recording')
    steps = _plan(root, pairs)
    context = {'kind': 'derived_original_fetch_replay_v1', 'root_event_sha256': digest(root),
               'invocation_sha256': root['invocation_sha256'],
               'caller_loaded_sha256': root['target_loaded_sha256']}
    decision = {'event_id': 'derived.fetch.' + digest(context)[:32],
                'process_id': root['process_id'], 'state_generation': None, **context}
    _check_deadline(deadline)
    io = _IO(decision, deadline, digest(context))
    services = _Services(io).flow_helpers
    host = _Reference('host', io)
    host.ex, host._shutdown_event = _Reference('exchange', io), _Reference('shutdown', io)
    host._timeframe = _Operation(io, 'host._timeframe')
    facts = root['fetch_invocation']['caller_facts']
    outcome = {}

    def execute():
        try:
            value = frozen.function(host, services, facts['symbol'], facts['need'])
            outcome.update(status='returned', value=_encode(value))
        except _Stop:
            outcome.update(status='stopped')
        except BaseException as error:
            outcome.update(status='raised', error_type=type(error).__name__)
        finally:
            io.requests.put({'done': True}, timeout=max(.1, io.deadline - time.monotonic()))

    worker = threading.Thread(target=execute, name='original-fetch-replay', daemon=True)
    worker.start()
    mappings, retry_requests = [], {}
    try:
        for role, pair, retry, attempt in steps:
            pending = io.requests.get(timeout=io.remaining())
            if pending.get('done'):
                raise ValueError('actual fetch helper finished before its native recorded I/O')
            start, end = pair['request'], pair['completion']
            native = start['request']
            if role == 'callback_result':
                derived_outer = retry_requests[retry['request']['record_id']]
                expected_service = 'service.with_network_retry.callback_result'
                expected_args = [derived_outer['sha256'], attempt]
                observed = end['outcome']
                expected_kwargs = ({'status': 'returned', 'value': _encode(_decode_fetch_response(observed['response']))}
                    if observed['status'] == 'returned' else
                    {'status': 'error', 'error_type': type(_decode_fetch_response(observed['response'])).__name__})
                last = attempt == retry['completion']['retry_attempt_count']
                packet = retry['completion']['outcome']['response'] if last else {'type': 'invoke_callback', 'callback': 'operation'}
            else:
                expected_service, expected_args = native['service'], native['args']
                expected_kwargs = deepcopy(native['kwargs'])
                if role == 'retry_boundary':
                    expected_kwargs['operation'] = {'callback': 'trading.futrend_flow_helpers:fetch_futrend_closes.<locals>._fetch_once'}
                    retry_requests[start['record_id']] = pending
                    packet = {'type': 'invoke_callback', 'callback': 'operation'}
                else:
                    packet = end['outcome']['response']
            if (pending['service'] != expected_service or not _same(pending['args'], expected_args)
                    or not _same(pending['kwargs'], expected_kwargs)):
                raise ValueError('actual fetch helper requested different native I/O operands or order')
            response = _decode_fetch_response(packet)
            _validate_native_return(pending, response)
            mapping = {'derived_request_id': pending['request_id'], 'derived_request_sha256': pending['sha256'],
                'service': pending['service'], 'native_request_event_id': start['record_id'],
                'native_completion_event_id': end['record_id'], 'role': role}
            if role == 'callback_result':
                mapping.update(derived_retry_request_sha256=derived_outer['sha256'], attempt=attempt)
            mappings.append(mapping)
            io.continuation_sha256 = digest({'previous': io.continuation_sha256,
                                             'native_completion_event_sha256': digest(end)})
            io.responses.put(response, timeout=io.remaining())
        done = io.requests.get(timeout=io.remaining())
        if done != {'done': True}:
            raise ValueError('actual fetch helper requested unrecorded additional I/O')
        worker.join(timeout=io.remaining())
        if worker.is_alive() or not frozen.matches(flow.fetch_futrend_closes):
            raise ValueError('actual fetch helper did not finish with its frozen loaded code')
        expected = final['outcome']
        expected_outcome = ({'status': 'returned', 'value': _encode(_decode_fetch_response(expected['response']))}
            if expected['status'] == 'returned' else
            {'status': 'raised', 'error_type': type(_decode_fetch_response(expected['response'])).__name__})
        if not _same(outcome, expected_outcome):
            raise ValueError('actual fetch helper outcome differs from its original native outcome')
    except Empty as error:
        raise TimeoutError('actual fetch replay did not reach its next boundary') from error
    finally:
        io.stopped.set()
        if worker.is_alive():
            try:
                io.responses.put_nowait(_Stop())
            except Exception:
                pass
            worker.join(timeout=.25)
    return {'state': 'REPLAYED', 'outcome': outcome,
        'return_value': outcome.get('value'), 'request_count': len(mappings),
        'root_binding': {'request_event_id': root['record_id'], 'request_event_sha256': digest(root),
                         'completion_event_id': final['record_id'], 'completion_event_sha256': digest(final)},
        'consumed_native_record_ids': [root['record_id'], *[row['record_id'] for row in graph['records']], final['record_id']],
        'native_request_ids': [root['record_id'], *[pair['request']['record_id'] for pair in pairs]],
        'mapped_requests': mappings,
        'domain_mapping': {**context, 'derived_decision': decision,
            'native_order_domain': root['order_domain'],
            'native_clock_bindings': [{'record_id': event['record_id'], 'observation': event['observation']}
                for event in [root, *[row['event'] for row in graph['records']], final]],
            'linked_evidence_available_by_ms': graph['linked_evidence_available_by_ms']},
        'cutoff_ms': graph['cutoff_ms'],
        'full_five_bot_coverage_verified': False,
        'source_authority_verified': False, 'account_truth_verified': False,
        'original_first_ack_verified': False, 'full_private_io_coverage_verified': False,
        'promotion_eligible': False}
