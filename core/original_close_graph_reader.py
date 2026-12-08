"""Read one pinned original Close graph, never an inferred account history."""
from __future__ import annotations

import re

from core.original_service_port_reader import _Budget, _read, read_private_port_pair
from core.original_retry_reader import read_original_retry
from trading.original_close_graph_contract import (
    CLOSE_GRAPH_KIND, FALSE_FIELDS, ROOT_SERVICE, document_parts,
    validate_close_graph_event, validate_close_graph_pair, validate_protective_close_clock_parent,
    validate_protective_dispatch_root, validate_protective_order_budget, PROTECTIVE_CLOSE_CLOCKS,
)
from trading.original_persistence_receipts import canonical

_LEGACY = frozenset({'original_private_port_event_v1', 'original_service_port_event_v2',
                    'original_retry_port_event_v1', 'original_fetch_port_event_v1'})


def _same(left, right):
    return canonical(left) == canonical(right)


def _false_flags():
    return {**{name: False for name in FALSE_FIELDS}, 'promotion_eligible': False}


class _DocumentIdentities:
    """Cross-event identity constraints, not a second mutable replay state."""
    def __init__(self):
        self.types, self.tuples, self.natives, self.roles = {}, {}, {}, {}

    def observe(self, snapshot):
        for node in snapshot['documents']:
            did, typ = node['id'], node['type']
            if did in self.types and self.types[did] != typ:
                raise ValueError('original close document type changed between events')
            self.types[did] = typ
            if typ == 'tuple':
                if did in self.tuples and not _same(self.tuples[did], node['items']):
                    raise ValueError('original close immutable tuple identity changed')
                self.tuples[did] = node['items']
        for item in snapshot['native_refs']:
            nid, role = item['native_ref'], (item['kind'], item['role'])
            if (nid in self.natives and self.natives[nid] != role
                    or role in self.roles and self.roles[role] != nid):
                raise ValueError('original close native reference was rebound')
            self.natives[nid], self.roles[role] = role, nid
        if len(self.types) + len(self.natives) > 4096:
            raise ValueError('original close cumulative document identity budget exceeded')

    def receiver(self, descriptor, *, allow_first_exchange=False):
        if descriptor is None:
            return
        identity, role = descriptor['native_ref'], (descriptor['kind'], descriptor['role'])
        if identity not in self.natives and allow_first_exchange and descriptor['kind'] == 'exchange':
            if role in self.roles:
                raise ValueError('original close first method receiver rebinds an existing native role')
            self.natives[identity], self.roles[role] = role, identity
            if len(self.types) + len(self.natives) > 4096:
                raise ValueError('original close cumulative document identity budget exceeded')
        if self.natives.get(identity) != role:
            raise ValueError('original close method receiver was not observed in its native reference stream')


def _bound(row):
    witness = row['witness']
    event = row['record']
    observed = (event['original_ack_upper_ms'] if 'original_ack_upper_ms' in event
                else event['observation']['upper_ms'])
    return (max(observed, witness['available_by_ms'])
            if witness is not None and witness['available_by_ms'] is not None
            and observed is not None else None)


def _v5_pair(connections, request_row, completion_row, budget, leaf_ids, *, validator=None):
    if validator is None:
        validator = validate_close_graph_pair
    start = request_row['record']
    end = None if completion_row is None else completion_row['record']
    if end is not None:
        start, end = validator(start, end)
    loss = (end is not None and (end['outcome']['status'].startswith('unsupported_')
            or end['graph_capture_failures'] > 0 or end['leaf_capture_failures'] > 0))
    pending = request_row['witness'] is None or (completion_row is not None and completion_row['witness'] is None)
    bounds = [_bound(request_row)] + ([_bound(completion_row)] if completion_row is not None else [])
    leaves = []
    if end is not None:
        for declaration in end['leaf_records']:
            identity = declaration['record_id']
            if identity in leaf_ids:
                raise ValueError('original close persistence leaf has several owners')
            leaf_ids.add(identity)
            row = _read(connections, identity, budget)
            loss = loss or declaration['queued'] is not True or row is None
            if row is not None:
                record = row['record']
                evidence = record.get('binding_evidence')
                if (row['record_sha256'] != declaration['record_sha256']
                        or type(evidence) is not dict or evidence.get('schema_version') != 3
                        or not _same(evidence.get('parent_port_request'), start)):
                    raise ValueError('original close persistence leaf differs from its direct native parent')
                pending = pending or row['witness'] is None
                bounds.append(_bound(row))
            else:
                bounds.append(None)
            leaves.append({**declaration, 'record': None if row is None else row['record'],
                'state': 'MISSING' if row is None else 'PENDING' if row['witness'] is None else 'RECORDED'})
    return {'request': start, 'completion': end, 'leaf_records': leaves,
            'loss': loss, 'pending': pending, 'bounds': bounds}


def _result(event):
    return document_parts(event['document_after'], after=True)[3]


def _args(event):
    nodes, args, _, _ = document_parts(event['document_before'])
    return nodes[args['document']]['items']


def _contexts(pairs, *, incomplete, kind=CLOSE_GRAPH_KIND):
    contexts = {}
    for pair in pairs:
        event = pair['request']
        if event['kind'] != kind or event['context'] is None:
            continue
        link = event['context']
        current = contexts.setdefault(link['context_id'], {})
        role = event['graph_role']
        if role in current:
            raise ValueError('original close context phase repeats')
        current[role] = pair
    for current in contexts.values():
        factory, entered, exited = (current.get(name) for name in (
            'context_factory', 'context_enter', 'context_exit'))
        if entered is not None and exited is not None:
            enter_event, exit_event = entered['request'], exited['request']
            if (exit_event['context']['enter_request_sha256'] != enter_event['request']['sha256']
                    or exit_event['context']['role'] != enter_event['context']['role']
                    or exit_event['request']['ordinal'] <= enter_event['request']['ordinal']):
                raise ValueError('original context Exit points at another Enter')
        if factory is None:
            if incomplete:
                continue
            raise ValueError('original close context has no original factory')
        first = factory['request']
        factory_end = factory['completion']
        for part in (entered, exited):
            if part is not None:
                link = part['request']['context']
                if (link['factory_request_sha256'] != first['request']['sha256']
                        or link['role'] != first['context']['role']):
                    raise ValueError('original close context points at another factory')
        if factory_end is None:
            continue
        if factory_end['outcome']['status'] in ('raised', 'unsupported_error'):
            if entered is not None or exited is not None:
                raise ValueError('failed original context factory was entered')
            continue
        if factory_end['outcome']['status'] != 'returned':
            continue
        context_ref = _result(factory_end)
        if type(context_ref) is not dict or context_ref.get('kind') != 'context':
            raise ValueError('original context factory did not return its opaque native context')
        if entered is None:
            if not incomplete:
                raise ValueError('original close context was never entered')
            continue
        enter_event = entered['request']
        if enter_event['request']['ordinal'] <= first['request']['ordinal']:
            raise ValueError('original context entered before its factory')
        args = _args(enter_event)
        if len(args) != 1 or not _same(args[0], context_ref):
            raise ValueError('original context Enter used another native context')
        end = entered['completion']
        if end is None:
            continue
        if end['outcome']['status'] in ('raised', 'unsupported_error'):
            if exited is not None:
                raise ValueError('failed original context Enter cannot run Exit')
            continue
        if end['outcome']['status'] != 'returned':
            continue
        if exited is None:
            if not incomplete:
                raise ValueError('entered original close context has no Exit')
            continue
        exit_event = exited['request']
        if (exit_event['context']['enter_request_sha256'] != enter_event['request']['sha256']
                or exit_event['request']['ordinal'] <= enter_event['request']['ordinal']):
            raise ValueError('original context Exit points at another Enter')
        args = _args(exit_event)
        if len(args) != 4 or not _same(args[0], context_ref):
            raise ValueError('original context Exit used another native context')
        typ, error, trace = args[1:]
        if not (typ is None and error is None and trace is None):
            if (type(typ) is not dict or typ.get('kind') != 'exception_type'
                    or type(error) is not dict or error.get('kind') != 'exception'
                    or trace is not None and (type(trace) is not dict or trace.get('kind') != 'traceback')):
                raise ValueError('original context Exit lost its native exception triple')
    return contexts


def _current_futrend_family(name):
    """Select actual original validators, never a caller-supplied family object."""
    from trading import original_recovery_graph_contract as contract
    from trading.native_training_qualification import _origin
    if type(name) is not str:
        raise ValueError('explicit original current FUTREND graph family required')
    families = {
        'monitor_row': ('original_futrend_monitor_row_graph_event_v1','host.monitor_row',
            'validate_monitor_row_graph_event','validate_monitor_row_graph_pair'),
        'physical_partial': ('original_futrend_physical_partial_graph_event_v1',
            'host.physical_partial_tp', 'validate_physical_graph_event', 'validate_physical_graph_pair'),
        'physical_partial_recovery': ('original_futrend_physical_partial_recovery_graph_event_v1',
            'host.physical_partial_recovery', 'validate_physical_graph_event', 'validate_physical_graph_pair'),
        'physical_offline': ('original_futrend_physical_offline_graph_event_v1',
            'host.physical_offline', 'validate_physical_graph_event', 'validate_physical_graph_pair'),
        'cash_worker': ('original_futrend_cash_maintenance_graph_event_v1',
            'host.advance_cash_entry', 'validate_cash_graph_event', 'validate_cash_graph_pair'),
        'current_cash_stream_worker': ('original_futrend_current_cash_stream_graph_event_v1',
            'host.advance_current_cash_stream', 'validate_current_cash_stream_graph_event',
            'validate_current_cash_stream_graph_pair'),
        'closed_cash_worker': ('original_futrend_closed_cash_maintenance_graph_event_v1',
            'host.advance_closed_cash_anchor', 'validate_closed_cash_graph_event', 'validate_closed_cash_graph_pair'),
        'native_closed_cash_worker': ('original_futrend_native_closed_cash_maintenance_graph_event_v1',
            'host.advance_native_closed_cash_anchor', 'validate_native_closed_cash_graph_event',
            'validate_native_closed_cash_graph_pair'),
    }
    if name not in families:
        raise ValueError('unsupported original current FUTREND graph family')
    kind, root, event_name, pair_name = families[name]
    held = []
    for attribute in (event_name, pair_name):
        function, proof = _origin(contract.__name__, attribute)
        if getattr(contract, attribute) is not function or not proof.matches(function):
            raise ValueError('original current graph validator differs')
        held.append((attribute, function, proof))
    return kind, root, held[0][1], held[1][1], contract, tuple(held)


def read_original_close_graph(connection, request_event_id, completion_event_id=None, *,
                              expected_scope, expected_invocation_id, cutoff_ms=None, _family=None,
                              _budget=None, _current_futrend_family_name=None):
    """Join exactly one declared graph from caller-pinned read transactions.

    Local completeness does not establish full instrumentation, account truth,
    source authority, FirstACK, independent samples, or a whole capture day.
    """
    held_current = None
    if _current_futrend_family_name is not None:
        if _family is not None:
            raise ValueError('original graph family selectors are incompatible')
        kind, root_service, validate_event, validate_pair, owner, held_current = _current_futrend_family(
            _current_futrend_family_name)
    elif _family is None:
        kind, root_service = CLOSE_GRAPH_KIND, ROOT_SERVICE
        validate_event, validate_pair = validate_close_graph_event, validate_close_graph_pair
    else:
        kind, root_service = _family.RECOVERY_GRAPH_KIND, _family.ROOT_SERVICE
        validate_event, validate_pair = _family.validate_recovery_graph_event, _family.validate_recovery_graph_pair
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    if (not 1 <= len(connections) <= 128 or len({id(conn) for conn in connections}) != len(connections)
            or any(not conn.in_transaction
                   or conn.execute('PRAGMA read_uncommitted').fetchone()[0] != 0 for conn in connections)):
        raise ValueError('original close read needs caller-pinned isolated segment snapshots')
    if cutoff_ms is not None and (type(cutoff_ms) is not int or not 0 < cutoff_ms < 2**63):
        raise ValueError('invalid original close historical cutoff')
    budget = _Budget() if _budget is None else _budget
    root_row = _read(connections, request_event_id, budget)
    if root_row is None:
        return None
    root = validate_event(root_row['record'])
    if (root['kind'] != kind or root['phase'] != 'request' or root['graph_role'] != 'root'
            or root['request']['service'] != root_service
            or root['invocation_id'] != expected_invocation_id or not _same(root['scope'], expected_scope)):
        raise ValueError('original close request differs from its caller scope or root')
    final_row = None if completion_event_id is None else _read(connections, completion_event_id, budget)
    final = None if final_row is None else final_row['record']
    root_pair = _v5_pair(connections, root_row, final_row, budget, set(), validator=validate_pair)
    rows = []
    row_by_id = {root['record_id']: root_row}
    requests_by_hash = {root['request']['sha256']: root}
    all_ids = set(row_by_id)
    if final is not None:
        all_ids.add(final['record_id'])
    loss, pending, bounds = root_pair['loss'], root_pair['pending'], list(root_pair['bounds'])
    missing = False
    if final is not None:
        for declaration in final['close_records']:
            identity = declaration['record_id']
            row = _read(connections, identity, budget)
            all_ids.add(identity)
            if row is None:
                loss, missing = True, True
            else:
                event = row['record']
                if (row['record_sha256'] != declaration['record_sha256']
                        or event['kind'] not in (_LEGACY | {kind})
                        or any(not _same(event[name], root[name]) for name in (
                            'producer_id', 'process_id', 'scope', 'invocation_id', 'invocation_sha256'))):
                    raise ValueError('original close child differs from its exact graph binding')
                if event['kind'] == kind:
                    event = validate_event(event)
                    if event['graph_role'] == 'root' or not _same(event['close_invocation'], root['close_invocation']):
                        raise ValueError('original close child belongs to another native root')
                    service = event['request']['service']
                    parent_event = requests_by_hash.get(event['parent_request_sha256'])
                    if parent_event is not None or not missing:
                        if service in PROTECTIVE_CLOSE_CLOCKS:
                            validate_protective_close_clock_parent(root, event, parent_event)
                        if kind == CLOSE_GRAPH_KIND and service == 'service.try_consume_api_call':
                            validate_protective_order_budget(root, event, parent_event)
                    if event['phase'] == 'request':
                        requests_by_hash[event['request']['sha256']] = event
                    if 'protective_dispatch' in event:
                        validate_protective_dispatch_root(root, event)
                if any(event[name] is not False for name in FALSE_FIELDS):
                    raise ValueError('original close children cannot confer authority')
                row_by_id[identity] = row
            loss = loss or declaration['queued'] is not True
            rows.append({**declaration, 'event': None if row is None else row['record']})
    starts = {item['record']['record_id']: item for item in row_by_id.values()
              if item['record']['phase'] == 'request'}
    ends = {}
    for row in rows:
        event = row['event']
        if event is not None and event['phase'] == 'completion':
            request_id = event['request_event_id']
            if request_id in ends:
                raise ValueError('original close request has several completions')
            ends[request_id] = row_by_id[event['record_id']]
            if request_id not in starts:
                loss = True
    root_leaf_ids = {item['record_id'] for item in root_pair['leaf_records']}
    leaf_ids, pairs = set(root_leaf_ids), [root_pair]
    if leaf_ids & all_ids:
        raise ValueError('original close persistence leaf aliases a port event')
    for item in rows:
        event = item['event']
        if event is None or event['phase'] != 'request':
            continue
        request_id = event['record_id']
        end_row = ends.get(request_id)
        if event['kind'] == kind:
            pair = _v5_pair(connections, starts[request_id], end_row, budget, leaf_ids, validator=validate_pair)
        else:
            legacy = read_private_port_pair(connections, request_id,
                None if end_row is None else end_row['record']['record_id'],
                expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
                cutoff_ms=cutoff_ms, _budget=budget)
            for leaf in legacy['leaf_records']:
                if leaf['record_id'] in leaf_ids:
                    raise ValueError('original close leaf is duplicated across port families')
                leaf_ids.add(leaf['record_id'])
            pair = {**legacy, 'loss': legacy['state'] == 'DATA_LOSS',
                'pending': legacy['state'] == 'PENDING',
                'bounds': [legacy['linked_evidence_available_by_ms']]}
        pairs.append(pair)
        loss = loss or pair['loss'] or pair['completion'] is None
        pending = pending or pair['pending']
        bounds.extend(pair['bounds'])
    if leaf_ids & all_ids:
        raise ValueError('original close leaf identity aliases its declared native events')
    retries, retry_operations = [], set()
    for pair in pairs:
        event = pair['request']
        if (event['kind'] != 'original_retry_port_event_v1'
                or event['request']['service'] != 'service.with_network_retry'):
            continue
        end = pair['completion']
        retry = read_original_retry(connections, event['record_id'],
            None if end is None else end['record_id'], expected_scope=expected_scope,
            expected_invocation_id=expected_invocation_id, cutoff_ms=cutoff_ms, _budget=budget)
        loss = loss or retry['state'] in ('DATA_LOSS', 'UNFINISHED')
        pending = pending or retry['state'] == 'PENDING'
        bounds.append(retry['linked_evidence_available_by_ms'])
        for attempt in retry['attempts']:
            for phase in ('request', 'completion'):
                record = attempt.get(phase)
                if record is None:
                    loss = True
                    continue
                identity = record['record_id']
                if identity in retry_operations:
                    raise ValueError('original close retry attempt has several owners')
                retry_operations.add(identity)
                # A boundary's subsidiary ledger cannot silently substitute
                # for the root's complete flat execution-order ledger.
                if identity not in row_by_id:
                    loss = True
        retries.append(retry)
    for pair in pairs:
        event = pair['request']
        if (event['kind'] == 'original_retry_port_event_v1'
                and event['request']['service'] == 'service.with_network_retry.operation'
                and event['record_id'] not in retry_operations):
            loss = True
    uncertain_order = (missing or any(not item['queued'] for item in rows)
        or any(pair['request']['kind'] == kind and pair['completion'] is not None
               and pair['completion']['graph_capture_failures'] > 0 for pair in pairs))
    stack, ordinal, last_time = [root], 1, root['observation']['monotonic_ns']
    completed = set()
    identities = _DocumentIdentities()
    identities.observe(root['document_before'])
    for item in rows:
        event = item['event']
        if event is None:
            continue
        now = event['observation']['monotonic_ns']
        if last_time is not None and now is not None and now < last_time:
            raise ValueError('original close observed event time moved backwards')
        if now is not None:
            last_time = now
        if event['phase'] == 'request':
            current = event['request']['ordinal']
            if current <= ordinal or not uncertain_order and current != ordinal + 1:
                raise ValueError('original close request ordinal order differs')
            ordinal = current
            parent = event['parent_request_sha256']
            if parent in completed or not uncertain_order and parent != stack[-1]['request']['sha256']:
                raise ValueError('original close request left its native parent stack')
            stack.append(event)
        else:
            completed.add(event['request']['sha256'])
            if not uncertain_order:
                if len(stack) == 1 or event['request_event_id'] != stack[-1]['record_id']:
                    raise ValueError('original close completion left its native parent stack')
                stack.pop()
        if event['kind'] == kind:
            snapshot = event['document_before'] if event['phase'] == 'request' else event['document_after']
            if snapshot is not None:
                identities.observe(snapshot)
            if event['phase'] == 'request':
                identities.receiver(event['receiver'],
                    allow_first_exchange=event['request']['service'].startswith('exchange.'))
    if final is not None:
        stop = final['observation']['monotonic_ns']
        if last_time is not None and stop is not None and stop < last_time:
            raise ValueError('original close completion precedes its native children')
        if final['document_after'] is not None:
            identities.observe(final['document_after'])
    if not uncertain_order and len(stack) != 1:
        loss = True
    contexts = _contexts(pairs, incomplete=loss or final is None, kind=kind)
    if kind == 'original_futrend_monitor_row_graph_event_v1':
        _validate_fair_dispatch_budget(pairs, incomplete=loss or final is None)
    complete = final is not None and not loss
    available = max(bounds) if complete and not pending and all(bound is not None for bound in bounds) else None
    budget.check()
    if held_current is not None and any(getattr(owner, name) is not function
            or not proof.matches(function) for name, function, proof in held_current):
        raise ValueError('original current graph validator changed during read')
    return {'root': root_pair, 'records': rows, 'pairs': pairs, 'contexts': contexts, 'retries': retries,
        'graph_complete': complete, 'state': 'DATA_LOSS' if loss else
            'UNFINISHED' if final is None else 'PENDING' if pending else 'RECORDED',
        'linked_evidence_available_by_ms': available,
        'linked_evidence_available_at_cutoff': available is not None and
            (cutoff_ms is None or available <= cutoff_ms),
        'cutoff_ms': cutoff_ms, 'read_scope': 'caller_supplied_pinned_segments',
        'graph_scope': 'declared_original_invocation_records',
        'native_execution_replay_verified': False,
        'retained_namespace_completeness_verified': False, **_false_flags()}


_STRING_CONTROL = re.compile(rb'["\\]')
_SCALAR_END = re.compile(rb'[] \t\r\n,}:]')


def _graph_export_preflight(raw, deadline):
    """Count wire tokens before materializing JSON containers or strings."""
    from time import monotonic
    if type(raw) is not bytes or not 0 < len(raw) <= 32 * 1024 * 1024:
        raise ValueError('bounded original graph export bytes required')
    stack = []
    nodes = 0
    inside = escaped = scalar = False
    # Preserve the deadline check at every original byte boundary, even inside a token.
    for start in range(0, len(raw), 4096):
        if monotonic() >= deadline:
            raise TimeoutError('original graph wire time budget exceeded')
        index = start
        end = min(start + 4096, len(raw))
        while index < end:
            if inside:
                if escaped:
                    escaped = False
                    index += 1
                    continue
                control = _STRING_CONTROL.search(raw, index, end)
                if control is None:
                    break
                index = control.end()
                escaped = raw[index - 1] == 92
                inside = escaped
                continue
            if scalar:
                delimiter = _SCALAR_END.search(raw, index, end)
                if delimiter is None:
                    break
                index = delimiter.start()
                scalar = False
            byte = raw[index]
            index += 1
            if byte in b' \t\r\n,:':
                continue
            if byte in (125, 93):
                if not stack or stack.pop() != (123 if byte == 125 else 91):
                    raise ValueError('original graph wire container mismatch')
                continue
            nodes += 1
            if nodes > 400000 or len(stack) > 128:
                raise ValueError('original graph wire exceeds its node or depth budget')
            if byte == 34:
                inside = True
            elif byte in (123, 91):
                stack.append(byte)
            else:
                scalar = True
    if inside or stack or nodes == 0:
        raise ValueError('original graph wire is incomplete')
    if monotonic() >= deadline:
        raise TimeoutError('original graph wire time budget exceeded')


def _graph_export_bytes(value, *, deadline=None):
    """Bound the canonical wire document by bytes and the caller's deadline."""
    import json
    from time import monotonic

    if deadline is not None and monotonic() >= deadline:
        raise TimeoutError('original graph wire time budget exceeded')
    max_bytes = 32 * 1024 * 1024
    check_interval = 4096
    next_check = check_interval if deadline is not None else max_bytes + 1
    output = bytearray()
    encoder = json.JSONEncoder(sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    for chunk in encoder.iterencode(value):
        raw = chunk.encode('utf-8')
        size = len(output) + len(raw)
        if size > max_bytes:
            raise ValueError('original graph export exceeds its byte budget')
        if size >= next_check:
            if monotonic() >= deadline:
                raise TimeoutError('original graph wire time budget exceeded')
            next_check = size + check_interval
        output.extend(raw)
    wire = bytes(output)
    if deadline is not None and monotonic() >= deadline:
        raise TimeoutError('original graph wire time budget exceeded')
    return wire


def export_original_close_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms, _family=None):
    """Export current pinned DATA with original subjects, never issuer authority.

    The caller owns every BEGIN through this entire call. No files are opened,
    discovered, copied or repaired. Incomplete graphs have no wire export.
    """
    return _export_original_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, family=_family)


def export_original_monitor_row_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms, fair_expiry=False):
    """Export one recorded schema-17 monitor row without a nested Close."""
    if type(fair_expiry) is not bool:
        raise ValueError('invalid monitor Fair-Price expiry export mode')
    return _export_original_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, monitor_row=True, fair_expiry=fair_expiry)


def export_original_physical_partial_recovery_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms):
    """Export a fully returned schema-8 partial recovery as historical DATA."""
    return _export_original_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, physical_family='physical_partial_recovery')


def export_original_physical_partial_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms):
    """Export a fully recorded schema-7 initial partial close as historical DATA."""
    return _export_original_graph(connection, request_event_id, completion_event_id,
        expected_scope=expected_scope, expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms, physical_family='physical_partial')


def _export_original_graph(connection, request_event_id, completion_event_id, *,
        expected_scope, expected_invocation_id, cutoff_ms, family=None, monitor_row=False, fair_expiry=False,
        physical_family=None):
    current_family = 'monitor_row' if monitor_row else physical_family
    connections=tuple(connection)if type(connection)in(list,tuple)else(connection,)
    budget=_Budget()
    graph=read_original_close_graph(connections,request_event_id,completion_event_id,
        expected_scope=expected_scope,expected_invocation_id=expected_invocation_id,
        cutoff_ms=cutoff_ms,_family=family,_budget=budget,_current_futrend_family_name=current_family)
    payload = _graph_export_payload(connections, graph, budget, family=family, monitor_row=monitor_row,

                                    fair_expiry=fair_expiry, physical_family=physical_family)
    raw = _graph_export_bytes(payload, deadline=budget.deadline)
    _graph_export_preflight(raw,budget.deadline)
    budget.check()
    return raw


def _graph_export_payload(connections, graph, budget, *, family=None, monitor_row=False, joined_close=False,

                          fair_expiry=False, physical_family=None):
    from trading.original_persistence_receipts import digest
    if(graph is None or graph['state']!='RECORDED'or graph['graph_complete']is not True
            or graph['linked_evidence_available_at_cutoff']is not True
            or type(graph['cutoff_ms']) is not int):
        raise ValueError('complete historically available original graph required for export')
    if monitor_row:
        kind, domain = 'original_futrend_monitor_row_graph_event_v1', 'monitor_row'
    elif physical_family is not None:
        kind = _current_futrend_family(physical_family)[0]
        domain = physical_family
    elif family is None:
        kind, domain = CLOSE_GRAPH_KIND, 'close'
    else:
        kind, domain = family.RECOVERY_GRAPH_KIND, 'recovery'
    events=[graph['root']['request'],*[row['event']for row in graph['records']],graph['root']['completion']]
    if domain == 'close' and not joined_close:
        from trading.original_close_graph_contract import close_event_uses_mark_deadline

        if any(close_event_uses_mark_deadline(event) for event in events):
            raise ValueError('deadline-bound close requires its Fair-Price monitor graph')
    if any(event['kind']!=kind for event in events)or graph['retries']:
        if monitor_row:
            raise ValueError('wire export requires one original native monitor row domain')
        raise ValueError('wire export supports only the original native Close or Recovery domain')
    if monitor_row:
        if not joined_close and any(event['request']['service'] == 'host.monitor_close' for event in events):
            raise ValueError('standalone monitor row wire export cannot contain nested Close')
        if not (joined_close or fair_expiry) and any(
                event['request']['service'] == 'service.fetch_mexc_liquidation_mark' for event in events):
            raise ValueError('Fair-Price monitor row requires a bound offline continuation')
        expiry_id = _monitor_fair_expiry_request(graph) if fair_expiry else None
        if any(event['phase'] == 'completion' and event['outcome']['status'] != 'returned'
               and event['request_event_id'] != expiry_id for event in events):
            raise ValueError('standalone monitor row wire export requires returned native pairs')
    elif physical_family is not None and any(
            event['phase'] == 'completion' and event['outcome']['status'] != 'returned'
            for event in events):
        raise ValueError('physical partial wire export requires returned native pairs')
    selected={event['record_id']:event for event in events}
    if len(selected)!=len(events):raise ValueError('original graph event identity repeats')
    for pair in graph['pairs']:
        for leaf in pair['leaf_records']:
            if leaf['record_id']in selected:raise ValueError('original graph leaf identity repeats')
            selected[leaf['record_id']]=leaf['record']
    receipts=[]
    for identity in sorted(selected):
        row=_read(connections,identity,budget)
        if(row is None or row['witness']is None or not _same(row['record'],selected[identity])):
            raise ValueError('original graph subject unavailable in its pinned snapshot')
        receipts.append(dict(record=row['record'],record_sha256=row['record_sha256'],
            witness=row['witness'],witness_sha256=digest(row['witness'])))
    budget.check()
    return dict(schema_version=1,kind='original_native_graph_export_v1',
        domain=domain,graph=graph,receipts=receipts,
        durable_original_issuer='UNKNOWN',capability_recovered=False,continuation_verified=False,
        serving_authorized=False)


def export_original_monitor_row_close_join(connection, row_request_id, row_completion_id,
        close_request_id, close_completion_id, *, expected_scope, row_invocation_id,
        close_invocation_id, cutoff_ms):
    """Export one complete deadline-bound monitor and its Close as offline DATA."""
    if type(cutoff_ms) is not int:
        raise ValueError('joined monitor close export requires a numeric cutoff')
    budget = _Budget()
    connections = tuple(connection) if type(connection) in (list, tuple) else (connection,)
    joined = read_monitor_row_close_join(connections, row_request_id, row_completion_id,
        close_request_id, close_completion_id, expected_scope=expected_scope, row_invocation_id=row_invocation_id,
        close_invocation_id=close_invocation_id, cutoff_ms=cutoff_ms, _budget=budget)
    if (joined is None or joined['parent_join_verified'] is not True
            or joined.get('fair_price_deadline_link_verified') is not True):
        raise ValueError('complete historically available Fair-Price monitor close required')
    parent = _graph_export_payload(connections, joined['parent'], budget, monitor_row=True, joined_close=True)
    child = _graph_export_payload(connections, joined['child'], budget, joined_close=True)
    raw = _graph_export_bytes(dict(schema_version=1, kind='original_monitor_close_join_export_v1',
                                   monitor=parent, close=child), deadline=budget.deadline)
    _graph_export_preflight(raw, budget.deadline)
    budget.check()
    return raw


def _validate_fair_dispatch_budget(pairs, *, incomplete):

    """Bind an observed GET decision, including local expiry, to its actual reservation."""

    from core.constants import TICKER_STALE_MAX_SEC

    from trading.original_close_graph_contract import document_plain_value

    from trading.original_service_dto import validate_service_response_packet



    dispatches = [pair for pair in pairs

                  if pair['completion'] is not None and 'fair_dispatch' in pair['completion']]

    if not dispatches:

        return

    by_hash = {pair['request']['request']['sha256']: pair for pair in pairs}

    children = {}

    for pair in pairs:

        children.setdefault(pair['request']['parent_request_sha256'], []).append(pair)

    for dispatch in dispatches:

        request = dispatch['request']

        parent_hash = request['parent_request_sha256']

        parent = by_hash.get(parent_hash)

        prefix = [pair for pair in children[parent_hash]

                  if pair['request']['request']['ordinal'] < request['request']['ordinal']]

        if incomplete and (parent is None or len(prefix) < 2 or any(pair['completion'] is None for pair in prefix)):

            continue

        if (parent is None or parent['request']['request']['service'] != 'service.fetch_mexc_liquidation_mark'

                or [pair['request']['request']['service'] for pair in prefix] != [

                    'clock.monotonic_ns', 'service.try_consume_api_call']

                or any(pair['completion'] is None or pair['completion']['outcome']['status'] != 'returned'

                       for pair in prefix)):

            raise ValueError('Fair-Price dispatch lacks its actual starting clock and critical reservation')

        clock, reservation = (pair['completion'] for pair in prefix)

        started = document_parts(clock['document_after'], after=True)[3] / 1_000_000_000

        before = reservation['document_before']

        _, args, kwargs, _ = document_parts(before)

        options = document_plain_value(before, kwargs)

        after = reservation['document_after']

        token = document_parts(after, after=True)[3]

        budget = validate_service_response_packet('service.try_consume_api_call',

                                                  document_plain_value(after, token), options)

        endpoint = 'unpriced_liquidation_fair_price'

        packet = dispatch['completion']['fair_dispatch']

        if (document_plain_value(before, args) != [endpoint] or options.get('critical') is not True

                or budget.get('allowed') is not True or budget.get('ledger_endpoint') != endpoint

                or packet['sample_monotonic'] < started

                or packet['deadline_monotonic'] != started + TICKER_STALE_MAX_SEC

                or options.get('deadline_monotonic') != packet['deadline_monotonic']):

            raise ValueError('Fair-Price dispatch differs from its actual critical reservation deadline')





def _monitor_fair_expiry_request(graph):

    """Qualify one local timeout, its original reservation and error reporting."""

    from trading.original_close_graph_contract import document_plain_value



    pairs = graph['pairs']

    if any(pair['leaf_records'] or pair['request']['request']['service'] == 'host.monitor_close'

           for pair in pairs):

        raise ValueError('Fair-Price expiry must terminate without Close or persistence leaves')

    fair, = (pair for pair in pairs if pair['request']['request']['service'] == 'service.fetch_mexc_liquidation_mark')

    fair_request = fair['request']

    guard = next((pair['request'] for pair in pairs

                  if pair['request']['request']['sha256'] == fair_request['parent_request_sha256']), None)

    fair_after = fair['completion']['document_after']

    root_after = graph['root']['completion']['document_after']

    if (guard is None or guard['request']['service'] != 'host.protect_unpriced_position'

            or document_parts(fair_after, after=True)[3] is not None

            or document_parts(root_after, after=True)[3] is not False):

        raise ValueError('Fair-Price expiry does not belong to the native unpriced-position return')

    leaves = [pair for pair in pairs if pair['request']['parent_request_sha256'] == fair_request['request']['sha256']]

    leaves.sort(key=lambda pair: pair['request']['request']['ordinal'])

    if [pair['request']['request']['service'] for pair in leaves] != [

        'clock.monotonic_ns', 'service.try_consume_api_call', 'exchange.fetch_mexc_fair_price',

        'service.record_api_error',

    ]:

        raise ValueError('Fair-Price expiry lacks its exact native callback and error sequence')

    dispatch = leaves[2]['completion']

    packet = dispatch.get('fair_dispatch')

    if (packet is None or packet['effective_timeout'] is not None

            or dispatch['outcome'] != {'status': 'raised', 'error_tag': 'TimeoutError'}):

        raise ValueError('Fair-Price expiry requires its original local TimeoutError')

    _validate_fair_dispatch_budget(pairs, incomplete=False)

    after = dispatch['document_after']

    error = document_parts(after, after=True)[3]

    error_views = [(pair[phase]['record_id'], field, descriptor)

                   for pair in pairs for phase in ('request', 'completion')

                   for field in ('document_before', 'document_after')

                   for descriptor in (pair[phase][field] or {}).get('native_refs', ())

                   if descriptor['kind'] in ('exception', 'exception_type', 'traceback')]

    if len(error_views) != 1 or error_views[0][:2] != (dispatch['record_id'], 'document_after'):

        raise ValueError('Fair-Price expiry exception escaped its own dispatch result')

    descriptor = error_views[0][2]

    pending = [after['root'], *[node['items'] for node in after['documents']]]

    uses = 0

    while pending:

        token = pending.pop()

        if type(token) is list:

            pending.extend(token)

        elif token == descriptor:

            uses += 1

    if type(error) is not dict or error.get('kind') != 'exception' or error != descriptor or uses != 1:

        raise ValueError('Fair-Price expiry exception escaped its own dispatch result')

    admission_after = leaves[1]['completion']['document_after']

    reservation = document_plain_value(admission_after, document_parts(admission_after, after=True)[3])

    error_before = leaves[3]['request']['document_before']

    _, args, kwargs, _ = document_parts(error_before)

    if (not _same(document_plain_value(error_before, args), ['unpriced_liquidation_fair_price', reservation])

            or document_plain_value(error_before, kwargs)):

        raise ValueError('Fair-Price expiry error report differs from its original reservation')

    return leaves[2]['request']['record_id']





def _fair_price_close_link(parent, child, call_pair, fair_pair, options, cutoff_ms):

    """Recompute the deadline from the actual five leaves of the parent GET."""

    from core.constants import TICKER_STALE_MAX_SEC

    from trading.original_close_graph_contract import document_plain_value

    from trading.original_service_dto import validate_service_response_packet

    from trading.position_funding import _integer



    def operands(event):

        before = event['document_before']

        _, args, kwargs, _ = document_parts(before)

        return document_plain_value(before, args), document_plain_value(before, kwargs)



    def result(pair):

        end = pair['completion']

        if end is None or end['outcome']['status'] != 'returned':

            raise ValueError('Fair-Price close requires returned native pairs')

        after = end['document_after']

        _, _, _, value = document_parts(after, after=True)

        return document_plain_value(after, value)



    call = call_pair['request']

    fair = fair_pair['request']

    parent_sha = fair['parent_request_sha256']

    protection = [pair for pair in parent['pairs']

                  if pair['request']['request']['sha256'] == parent_sha

                  and pair['request']['request']['service'] == 'host.protect_unpriced_position']

    leaves = [pair for pair in parent['pairs']

              if pair['request']['parent_request_sha256'] == fair['request']['sha256']]

    services = [pair['request']['request']['service'] for pair in leaves]

    original_services = ['clock.monotonic_ns', 'service.try_consume_api_call',

                         'exchange.fetch_mexc_fair_price', 'clock.monotonic_ns',

                         'clock.mexc_fair_price_now_ms']

    updated_services = original_services + ['clock.mexc_fair_price_final_monotonic']

    if (len(protection) != 1 or call['parent_request_sha256'] != parent_sha

            or fair['request']['ordinal'] >= call['request']['ordinal']

            or services not in (original_services, updated_services)

            or leaves[-1]['request']['request']['ordinal'] >= call['request']['ordinal']):

        raise ValueError('protective Close does not follow its actual Fair-Price read')

    result(call_pair)

    result(child['root'])

    started_at, budget, reply, received_at, epoch_ms = (result(pair) for pair in leaves[:5])

    dispatch = leaves[2]['completion'].get('fair_dispatch')

    if (dispatch is not None) != (services == updated_services):

        raise ValueError('Fair-Price close lost either dispatch or final clock evidence')

    quote = result(fair_pair)

    budget_args, budget_options = operands(leaves[1]['request'])

    budget = validate_service_response_packet('service.try_consume_api_call', budget, budget_options)

    endpoint = 'unpriced_liquidation_fair_price'

    if (budget_args != [endpoint] or budget_options.get('critical') is not True

            or budget.get('allowed') is not True or budget.get('ledger_endpoint') != endpoint

            or budget.get('row_id') is None):

        raise ValueError('protective Close lacks its actual durable Fair-Price reservation')

    fair_data = reply.get('data') if type(reply) is dict else None

    market = parent['root']['request']['close_invocation']['caller_facts']['symbol'].split('/')[0]+'_USDT'

    if (type(fair_data) is not dict or reply.get('success') is not True

            or _integer(reply.get('code')) != 0 or fair_data.get('symbol') != market

            or type(fair_data.get('fairPrice')) not in (float, int, str)):

        raise ValueError('protective Close lacks its actual native Fair-Price response')

    mark = float(fair_data['fairPrice'])

    age = (epoch_ms - _integer(fair_data.get('timestamp'), positive=True)) / 1_000

    deadline = started_at / 1_000_000_000 + TICKER_STALE_MAX_SEC

    if dispatch is not None:

        checked_at = result(leaves[-1])

        if (dispatch['deadline_monotonic'] != deadline or dispatch['effective_timeout'] is None

                or not started_at / 1_000_000_000 <= dispatch['sample_monotonic']

                    <= received_at / 1_000_000_000 <= checked_at < deadline):

            raise ValueError('Fair-Price dispatch or final clock differs from its actual deadline')

    fresh_until = min(deadline, received_at / 1_000_000_000 + TICKER_STALE_MAX_SEC - age)

    if (started_at >= received_at or received_at / 1_000_000_000 >= deadline

            or not 0 <= age < TICKER_STALE_MAX_SEC

            or budget_options['deadline_monotonic'] != deadline or quote != [mark, fresh_until]

            or options.get('protective_mark_deadline') != fresh_until):

        raise ValueError('protective Close lost its actual Fair-Price quantity or deadline')

    child_root = child['root']

    observed = [event['observation']['monotonic_ns'] for event in (

        fair_pair['completion'], call, child_root['request'],

        child_root['completion'], call_pair['completion'])]

    if any(type(value) is not int for value in observed) or observed != sorted(observed):

        raise ValueError('protective Close escaped its actual observed parent call interval')

    parent_pairs = [fair_pair, *leaves, call_pair]

    required_ids = {pair[phase]['record_id'] for pair in parent_pairs

                    for phase in ('request', 'completion')}

    required_ids.add(protection[0]['request']['record_id'])

    queued_ids = {row['record_id'] for row in parent['records'] if row['queued'] is True}

    # The monitor completion supplies the ledger declarations checked above.

    bounds = [*parent['root']['bounds'][:2], protection[0]['bounds'][0]]

    for pair in (*parent_pairs, child_root):

        if pair['pending'] or pair['loss']:

            return False

        bounds.extend(pair['bounds'])

    return required_ids <= queued_ids and all(

        type(bound) is int and (cutoff_ms is None or bound <= cutoff_ms) for bound in bounds)





def read_monitor_row_close_join(connection,row_request_id,row_completion_id,
        close_request_id,close_completion_id,*,expected_scope,row_invocation_id,
        close_invocation_id,cutoff_ms=None,_budget=None):
    """Explicit actual parent/child join; never a financial or coverage grant."""
    budget=_Budget() if _budget is None else _budget
    parent=read_original_close_graph(connection,row_request_id,row_completion_id,
        expected_scope=expected_scope,expected_invocation_id=row_invocation_id,
        cutoff_ms=cutoff_ms,_budget=budget,_current_futrend_family_name='monitor_row')
    child=read_original_close_graph(connection,close_request_id,close_completion_id,
        expected_scope=expected_scope,expected_invocation_id=close_invocation_id,
        cutoff_ms=cutoff_ms,_budget=budget)
    joined = _join_monitor_row_close_graphs(parent, child, cutoff_ms)
    budget.check()
    return joined


def _join_monitor_row_close_graphs(parent, child, cutoff_ms):
    if parent is None or child is None:return None
    root=parent['root']['request'];nested=child['root']['request']
    from trading.original_close_graph_contract import close_event_uses_mark_deadline

    deadline_bound = close_event_uses_mark_deadline(nested)
    fair_reads = [pair for pair in parent.get('pairs',())
                  if pair['request']['request']['service'] == 'service.fetch_mexc_liquidation_mark']
    if deadline_bound and len(fair_reads) != 1:
        raise ValueError('deadline-bound close requires its Fair-Price monitor graph')
    invocation=nested['close_invocation'];facts=invocation['caller_facts']
    if (nested['invocation_id']==root['invocation_id']
            or invocation['parent_invocation_id']!=root['invocation_id']
            or invocation['parent_invocation_sha256']!=root['invocation_sha256']
            or nested['producer_id']!=root['producer_id'] or nested['process_id']!=root['process_id']
            or not _same(nested['scope'],root['scope'])
            or not _same(facts['row'],root['close_invocation']['caller_facts']['row'])
            or facts['symbol']!=root['close_invocation']['caller_facts']['symbol']
            or facts['reason']!='Liq protection (unverified entry basis)'):
        raise ValueError('private close does not belong to the actual monitor row')
    calls=[p for p in parent['pairs'] if p['request']['request']['service']=='host.monitor_close']
    if len(calls)!=1:
        raise ValueError('monitor parent needs its actual observed protective close call')
    from trading.original_close_graph_contract import document_parts,document_plain_value
    call=calls[0]['request'];_,args,kwargs,_=document_parts(call['document_before'])
    values=document_plain_value(call['document_before'],args)
    options = document_plain_value(call['document_before'],kwargs)
    child_before = nested['document_before']
    _, _, child_kwargs, _ = document_parts(child_before)
    if (values!=[facts['symbol'].split('/')[0],facts['row'],facts['reason']]
            or options != document_plain_value(child_before,child_kwargs)):
        raise ValueError('monitor close call differs from actual child root operands')
    fair_link = {}
    if deadline_bound:
        fair_link['fair_price_deadline_link_verified'] = _fair_price_close_link(
            parent,child,calls[0],fair_reads[0],options,cutoff_ms)
    recorded = parent['state']==child['state']=='RECORDED' and calls[0]['completion'] is not None
    if deadline_bound:
        recorded = (recorded and fair_link['fair_price_deadline_link_verified']
                    and parent['linked_evidence_available_at_cutoff']
                    and child['linked_evidence_available_at_cutoff'])
    return {'state':'RECORDED' if recorded else 'INCOMPLETE','parent':parent,'child':child,
        'parent_join_verified':recorded,'parent_references_match':True,**fair_link,
        'retained_scope':'explicit_original_monitor_close_invocation_join',
        'native_execution_replay_verified':False,'financial_authority':False,**_false_flags()}
