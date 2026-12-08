"""Execute a recorded native close in an explicitly trusted isolated host.

Internal helpers execute normally. Only declared external leaves consume the
existing private I/O protocol. This API grants no CLI, account or namespace
authority and never supplies a live host or a fallback exchange itself.
"""
from copy import deepcopy
import os
import math
from queue import Empty
import sys
import threading
import time
from types import FunctionType, MethodType, ModuleType
from uuid import UUID

from trading.original_persistence_receipts import canonical, digest


class UnsupportedCloseReplay(ValueError):
    """The graph cannot safely execute under this narrow native protocol."""


class _Abort(BaseException):
    pass


class _Secret:
    def __init__(self, present):
        self.present = present

    def __bool__(self):
        return self.present


_OUTER = frozenset({'host.C', 'host._log_error', 'service.utc_time_str',
    'service.log_event', 'service.log_struct', 'service.send_telegram',
    'resolve.service.TELEGRAM_TOKEN', 'resolve.service.TELEGRAM_CHAT_ID', 'source.uuid4',
    'clock.availability_time_interval_ms', 'clock.monotonic_ns',
    'source.public_funding_interval_response','source.bitget_public_funding_rate_response'})
_RECOVERY_OUTER = frozenset({'source.now_utc', 'source.time_time', 'source.telegram_credentials'})
_MONITOR_ROW_OUTER = frozenset({'host.C', 'service.try_consume_api_call', 'service.record_api_error'})
_FAIR_PRICE_OUTER = frozenset({

    'clock.monotonic_ns', 'clock.mexc_fair_price_now_ms', 'clock.mexc_fair_price_final_monotonic',

    'exchange.fetch_mexc_fair_price',

})

_PROTECTIVE_LOCK_CLOCK = 'clock.protective_close_monotonic'

_PROTECTIVE_PREPARE_STOP = 'clock.protective_before_submit'

_PROTECTIVE_INTENT_STOP = 'service.try_consume_api_call'

_PROTECTIVE_CREATE_STOP = 'exchange.create_order'

_PROTECTIVE_POSITION_READ = 'exchange.request_protective_positions'

_PROTECTIVE_CLOSE_CLOCKS = {

    _PROTECTIVE_LOCK_CLOCK, _PROTECTIVE_PREPARE_STOP,

    'clock.protective_before_budget', 'clock.protective_method_resolved',

}

_FUNDING_LEAVES = frozenset({'exchange.fetch_funding_history', 'exchange.fetch_funding_payments'})
_FUNDING_POLICY = 'single_direct_receiver_text_blind_funding_transport_v1'


class _FundingTransport:
    """A consumed, validated leaf error, raised outside the observer guard."""
    def __init__(self, error):
        self.error = error


def _same(left, right):
    return canonical(left) == canonical(right)


def _close_preflight(value, deadline):
    """Bound complete Close graphs, including repeated request/pair views.

    Native PID cash adds original SQL/identity documents: the measured 219-record
    Full graph has 218994 occurrences. Keep 400000 fixed nodes and the original
    32 MiB/depth/time limits; aliases are still charged on every occurrence.
    Fetch retains its separate original preflight budget.
    """
    return _native_graph_preflight(value, deadline, node_limit=400000)


def _recovery_preflight(value, deadline):
    """Original v2 pending recovery: 196 records / 212432 measured nodes.

    A separate fixed 400000-node policy retains the same byte/depth/time caps.
    """
    return _native_graph_preflight(value, deadline, node_limit=400000)


def _native_graph_preflight(value, deadline, *, node_limit):
    remaining, nodes = 32 * 1024 * 1024, 0
    stack, active = [('visit', value, 0)], set()
    while stack:
        if time.monotonic() >= deadline:
            raise TimeoutError('original close replay time budget exceeded')
        role, current, depth = stack.pop()
        if role == 'leave':
            active.remove(id(current))
            continue
        nodes += 1
        if nodes > node_limit or depth > 128:
            raise ValueError('close replay input exceeds its node or depth budget')
        kind = type(current)
        if kind in (dict, list):
            if id(current) in active:
                raise ValueError('close replay input cannot contain cycles')
            count = len(current)
            if count > node_limit - nodes or len(stack) + count * 2 > node_limit * 2:
                raise ValueError('close replay input exceeds its node budget')
            active.add(id(current))
            stack.append(('leave', current, depth))
            if kind is dict:
                for key, item in current.items():
                    if type(key) is not str:
                        raise ValueError('close replay input keys must be plain strings')
                    stack.append(('visit', item, depth + 1))
                    stack.append(('visit', key, depth + 1))
            else:
                stack.extend(('visit', item, depth + 1) for item in current)
            remaining -= 2 + count
        elif kind is str:
            if len(current) > remaining:
                raise ValueError('close replay input exceeds its byte budget')
            remaining -= 2 + len(current.encode('utf-8'))
        elif kind is int:
            bits = current.bit_length()
            if bits > 16384:
                raise ValueError('close replay input integer exceeds its budget')
            remaining -= 2 + bits * 30103 // 100000
        elif kind is float:
            if not math.isfinite(current):
                raise ValueError('close replay input must contain finite plain numbers')
            remaining -= 24
        elif current is None or kind is bool:
            remaining -= 5
        else:
            raise ValueError('close replay input must be bounded plain JSON')
        if remaining < 0:
            raise ValueError('close replay input exceeds its byte budget')


def _funding_plan(events, *, family=None):
    """Qualify only one direct native funding leaf, never general error replay."""
    from trading.loaded_code_identity import freeze_function
    from trading.original_close_graph_contract import document_parts
    raised = [event for event in events if event['phase'] == 'completion'
              and event['outcome']['status'] != 'returned']
    if not raised:
        return {}
    if len(raised) != 1 or raised[0]['outcome'] != {'status': 'raised', 'error_tag': 'TransportError'}:
        raise UnsupportedCloseReplay('funding opt-in requires exactly one native transport error')
    end = raised[0]
    requests = {event['record_id']: event for event in events if event['phase'] == 'request'}
    by_sha = {event['request']['sha256']: event for event in requests.values()}
    leaf = requests[end['request_event_id']]
    parent = by_sha.get(leaf['parent_request_sha256'])
    if (leaf['request']['service'] not in _FUNDING_LEAVES or leaf['graph_role'] != 'call'
            or parent is None or parent['request']['service'] != 'service.fetch_realized_funding'
            or parent['graph_role'] != 'call' or parent['receiver'] is not None):
        raise UnsupportedCloseReplay('transport error has no direct native funding parent')
    module = sys.modules.get('bot_utils.futures_funding')
    helper = module.__dict__.get('fetch_realized_funding') if type(module) is ModuleType else None
    if (type(helper) is not FunctionType or helper.__globals__ is not module.__dict__
            or helper.__module__ != 'bot_utils.futures_funding' or helper.__qualname__ != 'fetch_realized_funding'):
        raise UnsupportedCloseReplay('original native funding helper is not already loaded')
    frozen = freeze_function(helper)
    if frozen.sha256 != parent['target_loaded_sha256'] or not _same(frozen.manifest, parent['target_loaded']):
        raise UnsupportedCloseReplay('funding parent has another loaded native target')
    ancestor = by_sha.get(parent['parent_request_sha256'])
    if family is None:
        chain = (('policy.close_inner', 'trading.futrend_close_policy', 'run_futrend_close_inner', False),
                 ('host._close_inner', None, None, True),
                 ('host.close_position', 'trading.futrend_close_policy', 'run_futrend_close_position', False))
    else:
        chain = (('host._record_offline_close', 'core.futures_bot_reconcile',
                  'FuturesReconcileMixin._record_offline_close', True),
                 ('host.handle_exit_recovery_gate', 'trading.futrend_flow_helpers',
                  'handle_futrend_exit_recovery_gate', False))
    for role, module_name, name, method in chain:
        if ancestor is None or ancestor['request']['service'] != role:
            raise UnsupportedCloseReplay('funding transport error has another native ancestor chain')
        if name is not None:
            owner = sys.modules.get(module_name)
            target = owner.__dict__.get(name.split('.')[0]) if type(owner) is ModuleType else None
            if '.' in name and type(target) is type:
                target = type.__getattribute__(target, '__dict__').get(name.split('.')[1])
            if type(target) is not FunctionType or target.__globals__ is not owner.__dict__:
                raise UnsupportedCloseReplay('native funding ancestor is unavailable')
            manifest = freeze_function(target).manifest
            if method:
                manifest['binding_kind'] = 'bound_method'
            if digest(manifest) != ancestor['target_loaded_sha256'] or not _same(manifest, ancestor['target_loaded']):
                raise UnsupportedCloseReplay('funding ancestor has another loaded target')
        ancestor = by_sha.get(ancestor['parent_request_sha256'])
    if ancestor is not None:
        raise UnsupportedCloseReplay('funding root has an additional ancestor')
    nodes, args, _kwargs, _value = document_parts(parent['document_before'])
    operands = nodes[args['document']]['items']
    leaf_nodes, leaf_args, _leaf_kwargs, _leaf_value = document_parts(leaf['document_before'])
    if (len(operands) != 3 or type(operands[0]) is not dict or operands[0].get('kind') != 'exchange'
            or leaf['receiver'] != operands[0]
            or leaf_nodes[leaf_args['document']]['items'] != [operands[1]]):
        raise UnsupportedCloseReplay('funding transport requires the same direct exchange receiver and symbol')
    _after_nodes, _after_args, _after_kwargs, descriptor = document_parts(end['document_after'], after=True)
    if (type(descriptor) is not dict or set(descriptor) != {'native_ref', 'kind', 'role'}
            or descriptor['kind'] != 'exception'):
        raise UnsupportedCloseReplay('funding transport lacks its original exception identity')
    occurrences = []
    for event in events:
        for name in ('document_before', 'document_after'):
            snapshot = event[name]
            if snapshot is None:
                continue
            for reference in snapshot['native_refs']:
                if reference['kind'] in ('exception', 'exception_type', 'traceback') and reference != descriptor:
                    raise UnsupportedCloseReplay('funding transport contains another opaque error reference')
            # Native registrations are deduplicated; count semantic uses too.
            work = [snapshot['root'], *[node['items'] for node in snapshot['documents']]]
            while work:
                token = work.pop()
                if type(token) is dict:
                    if token.get('kind') in ('exception', 'exception_type', 'traceback'):
                        if token != descriptor:
                            raise UnsupportedCloseReplay('funding transport contains an unbound error alias')
                        occurrences.append((event['record_id'], name))
                    else:
                        work.extend(token.values())
                elif type(token) is list:
                    work.extend(token)
    if occurrences != [(end['record_id'], 'document_after')]:
        raise UnsupportedCloseReplay('funding exception is reused outside its single leaf result')
    return {leaf['record_id']: {'descriptor': descriptor, 'parent_id': parent['record_id'],
        'function': helper, 'binding': frozen, 'module': module}}


def _monitor_transport_role(service):
    # This continuation sends a validated effect document to the caller
    # transport, not its bare budget DTO response.
    if service == 'service.try_consume_api_call':
        return 'monitor_row.document.try_consume_api_call'
    return service


def _validate_monitor_position_reservations(events):
    from trading.original_close_graph_contract import document_parts, document_plain_value
    from trading.original_service_dto import validate_service_response_packet

    requests = {event['request']['sha256']: event for event in events if event['phase'] == 'request'}
    for index, event in enumerate(events):
        if event['phase'] != 'request' or event['request']['service'] != 'exchange.fetch_positions':
            continue
        if index < 2:
            raise UnsupportedCloseReplay('monitor position read lacks its original budget reservation')
        reservation, completion = events[index - 2:index]
        if (
            reservation['phase'] != 'request' or completion['phase'] != 'completion'
            or reservation['request']['service'] != 'service.try_consume_api_call'
            or completion['request_event_id'] != reservation['record_id']
            or reservation['parent_request_sha256'] != event['parent_request_sha256']
        ):
            raise UnsupportedCloseReplay('monitor position read lacks its original budget reservation')
        parent = requests[event['parent_request_sha256']]
        parent_role = parent['request']['service']
        if parent_role == 'host.fetch_exchange_position':
            prefix, critical = 'fetch_positions:', False
        elif parent_role == 'service.fetch_open_position':
            parent_before = parent['document_before']
            _, _, keywords, _ = document_parts(parent_before)
            parent_options = document_plain_value(parent_before, keywords)
            prefix, critical = parent_options['_api_endpoint_prefix'], parent_options['_api_critical']
        else:
            raise UnsupportedCloseReplay('monitor position read has another original caller')
        native_before = event['document_before']
        _, native_args, _, _ = document_parts(native_before)
        scope = 'scoped' if document_plain_value(native_before, native_args) else 'global'
        endpoint = prefix + scope
        before = reservation['document_before']
        _, arguments, keywords, _ = document_parts(before)
        options = document_plain_value(before, keywords)
        if (document_plain_value(before, arguments) != [endpoint]
                or options != {'critical': critical, 'return_reservation': True}):
            raise UnsupportedCloseReplay('monitor budget endpoint or critical mode differs from position read')
        after = completion['document_after']
        _, _, _, returned = document_parts(after, after=True)
        packet = document_plain_value(after, returned)
        validate_service_response_packet('service.try_consume_api_call', packet, options)
        if packet['allowed'] is not True or packet['ledger_endpoint'] != endpoint:
            raise UnsupportedCloseReplay('monitor position read lacks admission in its original ledger endpoint')


def _validate(graph, deadline, *, allow_funding_transport_errors=False, funding_plan=None,
              family=None, monitor_row=False, joined_close=False, fair_expiry=False, create_expiry=False,
              physical_family=None):
    _preflight = _close_preflight if family is None else _recovery_preflight
    from trading.original_close_graph_contract import (
        CLOSE_GRAPH_KIND, FALSE_FIELDS, ROOT_SERVICE, EXCHANGE_SERVICES,
        validate_close_graph_pair, validate_protective_close_clock_parent, validate_protective_dispatch_root,
        validate_protective_order_budget, PROTECTIVE_CLOSE_CLOCKS,
    )
    if monitor_row and (family is not None or allow_funding_transport_errors or funding_plan is not None):
        raise UnsupportedCloseReplay('standalone monitor row requires its original wire policy')
    if family is not None:
        CLOSE_GRAPH_KIND, ROOT_SERVICE = family.RECOVERY_GRAPH_KIND, family.ROOT_SERVICE
        validate_close_graph_pair = family.validate_recovery_graph_pair
    outer = _OUTER if family is None else _OUTER | _RECOVERY_OUTER
    _preflight(graph, deadline)
    if monitor_row or physical_family is not None:
        from core.original_close_graph_reader import _current_futrend_family
        current_family = 'monitor_row' if monitor_row else physical_family
        CLOSE_GRAPH_KIND, ROOT_SERVICE, _, validate_close_graph_pair, owner, held = (
            _current_futrend_family(current_family))
        if monitor_row:
            outer = _MONITOR_ROW_OUTER
    if (type(graph) is not dict or graph.get('state') != 'RECORDED'
            or graph.get('graph_complete') is not True
            or graph.get('native_execution_replay_verified') is not False
            or graph.get('retained_namespace_completeness_verified') is not False
            or graph.get('promotion_eligible') is not False
            or any(graph.get(key) is not False for key in FALSE_FIELDS)):
        raise UnsupportedCloseReplay('original close graph is not locally recorded')
    cutoff, available = graph.get('cutoff_ms'), graph.get('linked_evidence_available_by_ms')
    if (type(cutoff) is not int or type(available) is not int
            or not 0 < available <= cutoff < 2**63
            or graph.get('linked_evidence_available_at_cutoff') is not True):
        raise UnsupportedCloseReplay('original close needs numeric historical availability')
    root_pair = graph['root']
    root, final = validate_close_graph_pair(root_pair['request'], root_pair['completion'])
    if root['request']['service'] != ROOT_SERVICE:
        raise UnsupportedCloseReplay('original close has another root')
    records, pairs = graph.get('records'), graph.get('pairs')
    if type(records) is not list or type(pairs) is not list or len(records) > 10000 or len(pairs) > 5000:
        raise UnsupportedCloseReplay('original close graph exceeds its bounded roster')
    events = [root, *[row['event'] for row in records], final]
    if family is None and not monitor_row and physical_family is None and not joined_close:
        from trading.original_close_graph_contract import close_event_uses_mark_deadline

        if any(close_event_uses_mark_deadline(event) for event in events):
            raise UnsupportedCloseReplay('deadline-bound close requires its Fair-Price monitor graph')
    declarations = [{'record_id': row['record_id'], 'record_sha256': row['record_sha256'],
                     'queued': row['queued']} for row in records]
    if not _same(declarations, final['close_records']):
        raise UnsupportedCloseReplay('original close flat record ledger differs')
    seen, requests, completions = set(), {}, {}
    requests_by_hash = {}
    for event in events:
        if (type(event) is not dict or event.get('kind') != CLOSE_GRAPH_KIND
                or event['record_id'] in seen):
            raise UnsupportedCloseReplay('close replay does not infer unsupported port families')
        if monitor_row and not (joined_close or fair_expiry) and event['request']['service'] == 'service.fetch_mexc_liquidation_mark':

            raise ValueError('Fair-Price monitor row requires a bound offline continuation')

        if monitor_row and not joined_close and event['request']['service'] == 'host.monitor_close':
            raise UnsupportedCloseReplay('standalone monitor row replay cannot contain nested Close')
        service = event['request']['service']
        parent_event = requests_by_hash.get(event['parent_request_sha256'])
        if service in PROTECTIVE_CLOSE_CLOCKS:
            validate_protective_close_clock_parent(root, event, parent_event)
        if family is None and not monitor_row and physical_family is None and service == 'service.try_consume_api_call':
            validate_protective_order_budget(root, event, parent_event)
        if 'protective_dispatch' in event:
            validate_protective_dispatch_root(root, event)
        seen.add(event['record_id'])
        if event['phase'] == 'request':
            requests[event['record_id']] = event
            requests_by_hash[event['request']['sha256']] = event
        else:
            if event['request_event_id'] in completions:
                raise UnsupportedCloseReplay('original close repeats a completion')
            completions[event['request_event_id']] = event
    if len(requests) != len(completions) or len(pairs) != len(requests):
        raise UnsupportedCloseReplay('original close has incomplete native pairs')
    allowed = _funding_plan(events, family=family) if allow_funding_transport_errors else {}
    expiry_id = _validate_local_protective_expiry(graph) if create_expiry else None
    if fair_expiry:
        from core.original_close_graph_reader import _monitor_fair_expiry_request

        expiry_id = _monitor_fair_expiry_request(graph)
    if funding_plan is not None:
        funding_plan.update(allowed)
    from core.original_close_graph_reader import _DocumentIdentities, _contexts
    from core.original_receipt_store import _validate_record
    documents = _DocumentIdentities()
    pair_ids, leaf_ids, bounds = set(), set(), []
    for pair in pairs:
        start, end = validate_close_graph_pair(pair['request'], pair['completion'])
        if (start['record_id'] in pair_ids
                or not _same(requests.get(start['record_id']), start)
                or not _same(completions.get(start['record_id']), end)
                or pair.get('loss') is not False or pair.get('pending') is not False
                or any(not _same(start[name], root[name]) for name in (
                    'producer_id', 'process_id', 'scope', 'invocation_id', 'invocation_sha256', 'close_invocation'))
                or end['leaf_capture_failures'] or end['graph_capture_failures']):
            raise UnsupportedCloseReplay('original close pair differs from its ledger')
        pair_ids.add(start['record_id'])
        if (start['request']['service'] in outer | EXCHANGE_SERVICES
                and end['outcome']['status'] != 'returned' and start['record_id'] not in allowed

                and start['record_id'] != expiry_id):
            raise UnsupportedCloseReplay('external error classifier semantics are not recorded')
        for event in (start, end):
            upper = event['observation']['upper_ms']
            if type(upper) is not int or not 0 <= upper <= available:
                raise UnsupportedCloseReplay('original close observation has unknown availability')
        if type(pair.get('bounds')) is not list or not pair['bounds']:
            raise UnsupportedCloseReplay('original close witness bounds are missing')
        if any(type(bound) is not int or bound < 0 or bound > available for bound in pair['bounds']):
            raise UnsupportedCloseReplay('original close witness bounds are unknown or late')
        leaves = pair.get('leaf_records')
        if type(leaves) is not list or len(pair['bounds']) != 2 + len(leaves):
            raise UnsupportedCloseReplay('original close persistence witness roster differs')
        if monitor_row and leaves and (
            len(leaves) != 1 or start['request']['service'] not in (
                'service.update_many_if_current', 'service.remove_with_restore_fields',
            )
        ):
            raise UnsupportedCloseReplay('unsupported isolated monitor persistence boundary')
        if not _same([{key: leaf[key] for key in ('record_id', 'record_sha256', 'queued')}
                      for leaf in leaves], end['leaf_records']):
            raise UnsupportedCloseReplay('original close persistence declarations differ')
        native_bounds = [start['observation']['upper_ms'], end['observation']['upper_ms']]
        for leaf in leaves:
            identity, record = leaf['record_id'], leaf['record']
            if (identity in seen or identity in leaf_ids or leaf['queued'] is not True
                    or leaf['state'] != 'RECORDED' or type(record) is not dict
                    or digest(record) != leaf['record_sha256']):
                raise UnsupportedCloseReplay('original close persistence leaf was lost or changed')
            checked = _validate_record(canonical(record))
            evidence = checked.get('binding_evidence')
            if (checked['record_id'] != identity or type(evidence) is not dict
                    or evidence.get('schema_version') != 3
                    or not _same(evidence.get('parent_port_request'), start)):
                raise UnsupportedCloseReplay('original close persistence leaf has another native parent')
            leaf_ids.add(identity)
            native_bounds.append(checked['original_ack_upper_ms'])
        if any(type(observed) is not int or observed > bound
               for observed, bound in zip(native_bounds, pair['bounds'])):
            raise UnsupportedCloseReplay('original close witness precedes its native observation')
        bounds.extend(pair['bounds'])
        if (end['outcome']['status'] != 'returned' and start['record_id'] not in allowed
                and start['record_id'] != expiry_id):
            raise UnsupportedCloseReplay('native exception replay requires further semantic evidence')
    if max(bounds) != available:
        raise UnsupportedCloseReplay('original close aggregate availability differs')
    if not _same(root_pair, next(pair for pair in pairs if pair['request']['record_id'] == root['record_id'])):
        raise UnsupportedCloseReplay('original close root pair has another evidence roster')
    if not _same(graph.get('contexts'), _contexts(pairs, incomplete=False, kind=CLOSE_GRAPH_KIND)):
        raise UnsupportedCloseReplay('original close context lifecycle differs')
    for row in records:
        if row['queued'] is not True or digest(row['event']) != row['record_sha256']:
            raise UnsupportedCloseReplay('original close queued child was lost or changed')
    stack, ordinal, last_monotonic = [], 0, None
    for index, event in enumerate(events):
        monotonic = event['observation']['monotonic_ns']
        if monotonic is not None:
            if last_monotonic is not None and monotonic < last_monotonic:
                raise UnsupportedCloseReplay('original close publication precedes its native clock order')
            last_monotonic = monotonic
        if (event['phase']=='completion' and event['request']['service']=='source.bitget_public_funding_rate_response'
                and event['outcome']=={'status':'returned','error_tag':None}):
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_completion
            if index<3:
                raise UnsupportedCloseReplay('Bitget source completion has no exact rate/source pair')
            validate_bitget_public_funding_rate_completion(events[index-3],events[index-2],events[index-1],event)
        documents.observe(event['document_before'])
        documents.receiver(event['receiver'], allow_first_exchange=event['request']['service'].startswith('exchange.'))
        if event['document_after'] is not None:
            documents.observe(event['document_after'])
        if event['phase'] == 'request':
            ordinal += 1
            if event['request']['service'] == 'exchange.mexc_close_market_order':
                from trading.original_close_graph_contract import document_parts, document_plain_value

                if index < 2:
                    raise UnsupportedCloseReplay('MEXC close order has no native mode predecessor')
                mode_start, mode_end = events[index - 2:index]
                if (mode_start['phase'] != 'request' or mode_end['phase'] != 'completion'
                        or mode_start['request']['service'] != 'exchange.mexc_close_position_mode'
                        or mode_end['request_event_id'] != mode_start['record_id']
                        or not _same(mode_start['receiver'], event['receiver'])
                        or mode_start['parent_request_sha256'] != event['parent_request_sha256']
                        or mode_end['outcome']['status'] != 'returned'):
                    raise UnsupportedCloseReplay('MEXC close order and native mode receiver differ')
                before, after = event['document_before'], mode_end['document_after']
                _, close_args, _, _ = document_parts(before)
                _, _, _, mode_result = document_parts(after, after=True)
                close_mode = document_plain_value(before, close_args)[3]['positionMode']
                reply = document_plain_value(after, mode_result)
                if (type(reply) is not dict or reply.get('success') is not True
                        or (type(reply.get('code')), reply.get('code')) not in ((int, 0), (str, '0'))
                        or (type(reply.get('data')), reply.get('data')) not in ((int, close_mode), (str, str(close_mode)))):
                    raise UnsupportedCloseReplay('MEXC close order differs from its authenticated mode acknowledgement')
            if event['request']['service'] == 'source.public_funding_interval_response':
                from trading.original_close_graph_contract import validate_public_funding_interval_link
                if index < 2:
                    raise UnsupportedCloseReplay('public funding response has no SDK predecessor')
                validate_public_funding_interval_link(events[index-2], events[index-1], event)
            if event['request']['service']=='source.bitget_public_funding_rate_response':
                from trading.original_close_graph_contract import validate_bitget_public_funding_rate_link
                if index<2:
                    raise UnsupportedCloseReplay('Bitget public source has no immediate rate SDK predecessor')
                validate_bitget_public_funding_rate_link(events[index-2],events[index-1],event)
            if (event['request']['ordinal'] != ordinal
                    or event['parent_request_sha256'] != (stack[-1]['request']['sha256'] if stack else None)):
                raise UnsupportedCloseReplay('original close execution stack differs')
            stack.append(event)
        else:
            if not stack or stack[-1]['record_id'] != event['request_event_id']:
                raise UnsupportedCloseReplay('original close completion stack differs')
            stack.pop()
    if stack:
        raise UnsupportedCloseReplay('original close stack is unfinished')
    if monitor_row:
        _validate_monitor_position_reservations(events)
    if monitor_row or physical_family is not None:
        current_family_label = current_family.replace('_', ' ')
        if any(getattr(owner, name) is not function or not proof.matches(function)
               for name, function, proof in held):
            raise UnsupportedCloseReplay(f'original {current_family_label} graph validator changed during validation')
        if time.monotonic() >= deadline:
            raise TimeoutError(f'original {current_family_label} validation time budget exceeded')
    return root, final, events


class _Session:
    replay_mode = True

    def __init__(self, graph, host, io, events, funding_plan=None, *, family=None, monitor_row=False):
        self.family = 'monitor_row' if monitor_row else 'close' if family is None else 'recovery'
        self.outer = _MONITOR_ROW_OUTER if monitor_row else _OUTER if family is None else _OUTER | _RECOVERY_OUTER
        self.expected_monitor_writes = {
            pair['request']['record_id']: pair['leaf_records'] for pair in graph['pairs']
            if monitor_row and pair['leaf_records']
        }
        self.verified_monitor_writes = []
        self.reservation_views = {}
        self.expected_recovery_reads = {pair['request']['record_id']: [leaf for leaf in pair['leaf_records']
            if leaf['record']['kind'] == 'accounting_existing_trade_read_ack'] for pair in graph['pairs']}
        self.pending_recovery_reads = {}
        self.completed_recovery_reads = []
        from trading.original_document_graph import ReplayDocumentPool
        self.host, self.io, self.events = host, io, events
        self.thread, self.process = threading.get_ident(), os.getpid()
        self.pool = ReplayDocumentPool()
        self.cursor, self.stack = 0, []
        self.targets = {}
        self.public_source_arguments = {}
        self.internal_calls = []
        self.secret_slots = {}
        self.funding_plan = {} if funding_plan is None else funding_plan
        self.funding_errors_replayed = 0

    def current(self):
        from trading.original_close_capture import _CLOSE
        return (_CLOSE.get() is self and threading.get_ident() == self.thread and os.getpid() == self.process)

    def _check(self):
        if not self.current() or self.io.stopped.is_set():
            raise _Abort('native close replay left its explicit execution scope')
        self.io.remaining()

    def reference_owner(self, role, owner):
        self._check()
        if role.startswith('resolve.host.') and owner is not self.host:
            raise _Abort('original close resolved another host')
        if not role.startswith(('resolve.host.', 'resolve.service.')) and not (
            self.family in ('recovery', 'monitor_row') and role.startswith('resolve.state.')
        ):
            raise _Abort('unsupported close attribute owner')

    def _bind(self, snapshot, value):
        from trading.original_document_graph import _document_type
        nodes = {node['id']: node for node in snapshot['documents']}
        active = set()

        def visit(token, actual):
            if type(token) is not dict:
                return
            if 'native_ref' in token:
                self.pool.bind_native(actual, kind=token['kind'], role=token['role'])
                return
            did = token['document']
            if did in active:
                raise UnsupportedCloseReplay('cyclic close operands are unsupported')
            node = nodes[did]
            active.add(did)
            try:
                actual_type = _document_type(actual)
            except ValueError:
                actual_type = None
            if actual_type != node['type']:
                raise UnsupportedCloseReplay('native close document operand has another exact type')
            if node['type'] in ('dict', 'trade_recovery_order'):
                if list(dict.keys(actual)) != [pair[0] for pair in node['items']]:
                    raise UnsupportedCloseReplay('native close mapping operands differ')
                for key, child in node['items']:
                    visit(child, dict.__getitem__(actual, key))
            else:
                if type(actual) not in (tuple, list) or len(actual) != len(node['items']):
                    raise UnsupportedCloseReplay('native close sequence operands differ')
                for child, item in zip(node['items'], actual):
                    visit(child, item)
            active.remove(did)
        visit(snapshot['root'], value)

    def _secret(self, label, value):
        present = bool(value)
        key = label + (':present' if present else ':absent')
        if key not in self.secret_slots:
            self.secret_slots[key] = _Secret(present)
        return self.secret_slots[key]

    def _view(self, role, args, kwargs):
        from trading.original_close_capture import close_notification_view
        positions = {'host._close_inner': (8, 9), 'policy.close_inner': (10, 11),
                     'service.send_telegram': (0, 1)}.get(role)
        if positions is not None:
            args = list(args)
            for index, label in zip(positions, ('telegram_token', 'telegram_chat_id')):
                args[index] = self._secret(label, args[index])
            args = tuple(args)
        if (role == 'service.record_api_error' and

                (self.family in ('recovery', 'monitor_row') or getattr(self, 'create_expiry', False) is True)):
            from trading.original_recovery_capture import reservation_view
            args = tuple(reservation_view(self, value) for value in args)
        return close_notification_view(role, args, kwargs)

    def _begin(self, role, function, args, kwargs, *, graph_role='call', binding=None, context_role=None):
        from trading.loaded_code_identity import freeze_function
        self._check()
        if self.cursor >= len(self.events):
            raise UnsupportedCloseReplay('actual close requested unrecorded work')
        event = self.events[self.cursor]
        if (event['phase'] != 'request' or event['request']['service'] != role
                or event['graph_role'] != graph_role
                or context_role is not None and event['context']['role'] != context_role):
            raise UnsupportedCloseReplay('actual native close call order or role differs')
        if role == 'source.public_funding_interval_response':
            from trading.original_close_capture import _public_funding_response_target
            from trading.original_close_graph_contract import validate_public_funding_interval_link
            if self.cursor < 2:
                raise UnsupportedCloseReplay('actual public funding source has no SDK predecessor')
            validate_public_funding_interval_link(self.events[self.cursor-2], self.events[self.cursor-1], event)
            _public_funding_response_target(self.host, function, args, kwargs)
        if role=='source.bitget_public_funding_rate_response':
            from trading.original_close_capture import _bitget_public_funding_response_target
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_link
            if self.cursor<2:
                raise UnsupportedCloseReplay('actual Bitget source has no native rate predecessor')
            validate_bitget_public_funding_rate_link(self.events[self.cursor-2],self.events[self.cursor-1],event)
            _bitget_public_funding_response_target(self.host,function,args,kwargs)
        if role == 'clock.monotonic_ns' and binding is None:
            from trading.original_close_capture import freeze_position_clock_target
            frozen = freeze_position_clock_target(function)
        elif ((role == 'clock.mexc_fair_price_final_monotonic' and isinstance(self, _MonitorClosePrefix))

              or (role in _PROTECTIVE_CLOSE_CLOCKS and isinstance(self, _ProtectiveCloseLock))):

            from trading.original_close_capture import _PositionClockBinding

            frozen = _PositionClockBinding(function, protective_close=True)

        elif self.family == 'recovery' and binding is None:
            from trading.original_recovery_capture import freeze_recovery_target
            frozen = freeze_recovery_target(role, function)
        else:
            frozen = freeze_function(function) if binding is None else binding
        if frozen.sha256 != event['target_loaded_sha256'] or not _same(frozen.manifest, event['target_loaded']):
            raise UnsupportedCloseReplay('actual close loaded helper differs')
        if role == 'exchange.fetch_funding_interval':
            from trading.original_close_capture import _funding_interval_target
            if type(args) is not tuple or len(args) != 1 or kwargs or not _funding_interval_target(self.host, function, args[0]):
                raise UnsupportedCloseReplay('actual funding interval SDK provider differs')
        if (role=='exchange.fetch_funding_rate' and type(function)is MethodType
                and getattr(function.__self__,'id',None)=='bitget'):
            from trading.original_close_capture import _bitget_funding_rate_target
            if type(args)is not tuple or len(args)!=1 or kwargs:
                raise UnsupportedCloseReplay('actual original Bitget rate operands differ')
            _bitget_funding_rate_target(self.host,function,args[0])
        for plan in self.funding_plan.values():
            if event['record_id'] == plan['parent_id'] and (
                    function is not plan['function'] or not plan['binding'].matches(function)
                    or plan['module'].__dict__.get('fetch_realized_funding') is not function):
                raise UnsupportedCloseReplay('actual funding parent is not the retained native helper')
        receiver = event.get('receiver')
        actual_receiver = function.__self__ if type(function) is MethodType else None
        if receiver is not None:
            if actual_receiver is None:
                raise UnsupportedCloseReplay('native close receiver disappeared')
            self.pool.bind_native(actual_receiver, kind=receiver['kind'], role=receiver['role'])
        elif actual_receiver is not None:
            raise UnsupportedCloseReplay('native close gained an unrecorded receiver')
        views = self._view(role, args, kwargs)
        self._bind(event['document_before'], views)
        self.pool.assert_native_effect(event['document_before'], views)
        self.cursor += 1
        self.stack.append(event)
        self.targets[event['record_id']] = function, frozen
        if role in ('source.public_funding_interval_response','source.bitget_public_funding_rate_response'):
            self.public_source_arguments[event['record_id']] = (args, kwargs)
        return event, views

    def _target_unchanged(self, start):
        function, binding = self.targets[start['record_id']]
        if not binding.matches(function):
            raise UnsupportedCloseReplay('retained native close callable changed during execution')
        if start['request']['service'] == 'source.public_funding_interval_response':
            from trading.original_close_capture import _public_funding_response_target
            _public_funding_response_target(self.host, function, *self.public_source_arguments[start['record_id']])
        if start['request']['service']=='source.bitget_public_funding_rate_response':
            from trading.original_close_capture import _bitget_public_funding_response_target
            _bitget_public_funding_response_target(self.host,function,*self.public_source_arguments[start['record_id']])
        if (start['request']['service']=='exchange.fetch_funding_rate' and type(function)is MethodType
                and getattr(function.__self__,'id',None)=='bitget'):
            from trading.original_close_capture import _bitget_funding_rate_target
            from trading.original_close_graph_contract import document_parts,document_plain_value
            _,arguments,_,_=document_parts(start['document_before'])
            _bitget_funding_rate_target(self.host,function,document_plain_value(start['document_before'],arguments)[0])
        if start['request']['service'] == 'exchange.fetch_funding_interval':
            from trading.original_close_capture import _funding_interval_target
            from trading.original_close_graph_contract import document_parts, document_plain_value
            _, arguments, _, _ = document_parts(start['document_before'])
            symbol = document_plain_value(start['document_before'], arguments)[0]
            if not _funding_interval_target(self.host, function, symbol):
                raise UnsupportedCloseReplay('retained funding interval SDK provider changed')

    def _verify_monitor_state_write(self, start, state, location, before_revision):
        leaves = self.expected_monitor_writes.get(start['record_id'], ())
        if not leaves:
            return
        if (
            len(leaves) != 1 or leaves[0]['record']['kind'] != 'state_file_write_ack'
            or start['request']['service'] not in (
                'service.update_many_if_current', 'service.remove_with_restore_fields',
            )
        ):
            raise UnsupportedCloseReplay('unsupported isolated monitor persistence boundary')
        self._verify_durable_state_snapshot(state, location, before_revision, leaves[0])
        self.verified_monitor_writes.append(leaves[0]['record_id'])

    def _verify_durable_state_snapshot(self, state, location, before_revision, leaf):
        if (
            self.host.state is not state or state._db_file != location
            or state._persisted_rev <= before_revision
        ):
            raise UnsupportedCloseReplay('isolated State CAS produced no new durable revision')
        if not _same(self._read_isolated_state(location), leaf['record']['facts']['snapshot']):
            raise UnsupportedCloseReplay('isolated durable State differs from original snapshot')

    @staticmethod
    def _read_isolated_state(location):
        import json
        from core.original_receipt_store import _unique
        from trading.file_paths import checked_path, io_path
        from trading.original_persistence_receipts import MAX_FACT_BYTES

        path = checked_path(location, label='isolated replay State')
        with io_path(path).open('rb') as stream:
            raw = stream.read(4 * MAX_FACT_BYTES + 1)
        if len(raw) > 4 * MAX_FACT_BYTES:
            raise UnsupportedCloseReplay('isolated State exceeds replay bound')
        return json.loads(raw, object_pairs_hook=_unique)

    def _finish(self, start, views, result):
        self._check()
        self._target_unchanged(start)
        if self.family == 'recovery' and any(leaf['record_id'] not in self.completed_recovery_reads
                for leaf in self.expected_recovery_reads[start['record_id']]):
            raise UnsupportedCloseReplay('actual recovery did not acknowledge its recorded existing-trade read')
        if self.cursor >= len(self.events):
            raise UnsupportedCloseReplay('actual close has no recorded completion')
        event = self.events[self.cursor]
        if event['phase'] != 'completion' or event['request_event_id'] != start['record_id']:
            raise UnsupportedCloseReplay('native close completed before its recorded children')
        if start['request']['service'] == 'source.uuid4':
            result = {'uuid': result.hex}
        if self.family == 'recovery' and start['request']['service'] == 'service.try_consume_api_call':
            from trading.original_recovery_capture import reservation_view
            result = reservation_view(self, result)
        values = (*views, result)
        self._bind(event['document_after'], values)
        self.pool.assert_native_effect(event['document_after'], values)
        self.cursor += 1
        self.stack.pop()
        del self.targets[start['record_id']]
        self.public_source_arguments.pop(start['record_id'], None)
        return event

    def _recovery_read_frame(self, parent, caller_frame):
        from types import FrameType
        function = self.targets[parent['record_id']][0]
        if (type(caller_frame) is not FrameType or type(function) is not FunctionType
                or caller_frame.f_code is not function.__code__
                or caller_frame.f_globals is not function.__globals__):
            raise UnsupportedCloseReplay('native recovery read has another executing frame')
        current = sys._getframe()
        for _ in range(128):
            if current is caller_frame:
                return
            if current is None:
                break
            current = current.f_back
        raise UnsupportedCloseReplay('native recovery read caller frame is no longer executing')

    def prepare_accounting_recovery_read(self, facts, *, caller_frame=None):
        """Compare actual isolated SQLite-read facts; never mint a receipt."""
        try:
            self._check()
            if self.family != 'recovery' or not self.stack:
                raise UnsupportedCloseReplay('accounting read left its recovery replay')
            parent = self.stack[-1]
            if parent['request']['service'] != 'service.save_trade_db':
                raise UnsupportedCloseReplay('accounting read has another native caller')
            self._target_unchanged(parent)
            self._recovery_read_frame(parent, caller_frame)
            expected = self.expected_recovery_reads[parent['record_id']]
            if (len(expected) != 1 or expected[0]['record_id'] in self.completed_recovery_reads
                    or not _same(expected[0]['record']['facts'], facts)
                    or any(value[1] == parent['record_id'] for value in self.pending_recovery_reads.values())):
                raise UnsupportedCloseReplay('actual existing-trade read differs from its recorded facts')
            token = object()
            self.pending_recovery_reads[id(token)] = token, parent['record_id'], expected[0]['record_id'], caller_frame
            return token
        except Exception as error:
            raise _Abort('native recovery read preparation differs') from error

    def acknowledge_accounting_recovery_read(self, token, *, caller_frame=None):
        try:
            self._check()
            pending = self.pending_recovery_reads.get(id(token))
            if (pending is None or pending[0] is not token or not self.stack
                    or self.stack[-1]['record_id'] != pending[1] or caller_frame is not pending[3]):
                raise UnsupportedCloseReplay('native recovery read ACK lost its exact pending token')
            self._target_unchanged(self.stack[-1])
            self._recovery_read_frame(self.stack[-1], caller_frame)
            self.completed_recovery_reads.append(pending[2])
            del self.pending_recovery_reads[id(token)]
        except Exception as error:
            raise _Abort('native recovery read acknowledgement differs') from error

    def _external(self, start, views):
        end = self.events[self.cursor]
        if end['phase'] != 'completion' or end['request_event_id'] != start['record_id']:
            raise UnsupportedCloseReplay('external close boundary has unexecuted native children')
        service = start['request']['service']
        document_budget = self.family == 'monitor_row' or getattr(self, 'protective_create_replay', False) is True

        transport = _monitor_transport_role(service) if document_budget else service
        snapshot = self.io.call(transport,
            (start['document_before'],), {'native_request_sha256': start['request']['sha256']})
        self._target_unchanged(start)
        plan = self.funding_plan.get(start['record_id'])
        neutral = None
        if plan is not None:
            parent = self.stack[-2] if len(self.stack) >= 2 else None
            retained = self.targets.get(plan['parent_id'])
            if (parent is None or parent['record_id'] != plan['parent_id'] or retained is None
                    or retained[0] is not plan['function'] or not plan['binding'].matches(retained[0])
                    or plan['module'].__dict__.get('fetch_realized_funding') is not retained[0]
                    or not _same(snapshot, end['document_after'])):
                raise UnsupportedCloseReplay('funding error lost its actual native parent or snapshot binding')
            neutral = OSError()
            if type(neutral) is not OSError or neutral.args != ():
                raise UnsupportedCloseReplay('neutral funding transport error has another exact type')
            self.pool.bind_native(neutral, kind='exception', role=plan['descriptor']['role'])
        for descriptor in snapshot['native_refs']:
            if descriptor['kind'] == 'secret':
                label, state = descriptor['role'].rsplit(':', 1)
                if label not in ('telegram_token', 'telegram_chat_id') or state not in ('present', 'absent'):
                    raise UnsupportedCloseReplay('unsupported opaque secret slot')
                value = self._secret(label, state == 'present')
                self.pool.bind_native(value, kind='secret', role=descriptor['role'])
        after = self.pool.apply_external_effect(snapshot)
        if (type(after) is not tuple or len(after) != 3
                or after[0] is not views[0] or after[1] is not views[1]):
            raise UnsupportedCloseReplay('external close effect changed its operand bindings')
        value = after[2]
        if plan is not None and value is not neutral:
            raise UnsupportedCloseReplay('funding transport error lost its native exception identity')
        self.cursor += 1
        self.stack.pop()
        del self.targets[start['record_id']]
        self.public_source_arguments.pop(start['record_id'], None)
        if plan is not None:
            self.funding_errors_replayed += 1
            return _FundingTransport(neutral)
        if start['request']['service'] == 'source.uuid4':
            if type(value) is not dict or set(value) != {'uuid'}:
                raise UnsupportedCloseReplay('UUID source has another recorded shape')
            value = UUID(hex=value['uuid'])
        if start['request']['service'] == 'source.public_funding_interval_response':
            from trading.original_close_graph_contract import validate_public_funding_interval_response
            validate_public_funding_interval_response(value)
        if start['request']['service']=='source.bitget_public_funding_rate_response':
            from trading.original_close_graph_contract import validate_bitget_public_funding_rate_response
            validate_bitget_public_funding_rate_response(value)
        if self.family == 'recovery' and start['request']['service'] == 'source.now_utc':
            from datetime import datetime
            if type(value) is not dict or set(value) != {'utc_datetime'}:
                raise UnsupportedCloseReplay('recovery clock has another recorded shape')
            value = datetime.fromisoformat(value['utc_datetime'])
        if (start['request']['service'] == 'service.try_consume_api_call'

                and (self.family == 'monitor_row' or getattr(self, 'protective_create_replay', False) is True)):
            from bot_utils.api_budget import ApiCallReservation
            from trading.original_close_graph_contract import document_parts, document_plain_value
            from trading.original_service_dto import validate_service_response_packet

            before = start['document_before']
            _, _, keywords, _ = document_parts(before)
            options = document_plain_value(before, keywords)
            requested = options.get('return_reservation', False)
            if requested is True:
                validate_service_response_packet('service.try_consume_api_call', value, options)
                reservation = ApiCallReservation(
                    value['allowed'], value['row_id'], ledger_endpoint=value['ledger_endpoint'],
                )
                self.reservation_views[id(reservation)] = reservation, value
                value = reservation
            elif requested is not False or type(value) is not bool:
                raise UnsupportedCloseReplay('recorded budget return mode differs')
        return value

    def invoke(self, role, function, args, kwargs, *, external=False, graph_role='call'):
        from trading.original_close_graph_contract import EXCHANGE_SERVICES
        try:
            start, views = self._begin(role, function, args, kwargs, graph_role=graph_role)
            if external or role in self.outer | EXCHANGE_SERVICES:
                if role not in self.outer | EXCHANGE_SERVICES:
                    raise UnsupportedCloseReplay('unlisted external close boundary')
                value = self._external(start, views)
                if type(value) is not _FundingTransport:
                    return value
                funding_error = value.error
            else:
                self.internal_calls.append({'service': role, 'native_request_sha256': start['request']['sha256']})
                if start['record_id'] in self.expected_monitor_writes:
                    from bot_utils.trade_state import TradeState
                    state = self.host.state
                    if type(state) is not TradeState:
                        raise UnsupportedCloseReplay('isolated monitor write requires original TradeState')
                    location, before_revision = state._db_file, state._persisted_rev
                    value = function(*args, **kwargs)
                    self._verify_monitor_state_write(start, state, location, before_revision)
                else:
                    value = function(*args, **kwargs)
                self._finish(start, views, value)
                return value
        except Exception as error:
            detail = str(error) if type(error) is UnsupportedCloseReplay else 'native close helper differs from its recorded execution'
            raise _Abort(role + ': ' + detail) from error
        # Only this exact, already bound/consumed error enters the native helper.
        # I/O, document-binding and deadline errors above remain observer vetoes.
        raise funding_error

    def context(self, factory, args, kwargs, *, role, owner=None):
        from trading.original_context_capture import NativeContextHooks, observe_native_context

        def before(phase, actual_role, binding, target, operands, options):
            if phase == 'exit' and len(operands) == 4 and type(operands[2]) is _Abort:
                # Preserve the original replay veto while the shared context
                # foundation releases its already acquired native resource.
                raise operands[2]
            try:
                return self._begin('context.' + phase, target, operands, options,
                    graph_role='context_' + phase, binding=binding if phase == 'factory' else None,
                    context_role=actual_role)
            except Exception as error:
                raise _Abort('native close context request differs') from error

        def after(token, phase, actual_role, binding, target, operands, options, result, error):
            if error is not None:
                raise _Abort('native close context raised an unrecorded exception') from error
            try:
                self._finish(*token, result)
            except Exception as mismatch:
                raise _Abort('native close context effect differs') from mismatch

        def loss(_phase, _role, reason):
            if type(reason) is str and reason in (
                    'observer_control_after_enter', 'observer_control_before_exit'):
                return
            raise _Abort('native close context observation is unsupported')

        return observe_native_context(factory, args, kwargs, role=role, owner=owner,
            hooks=NativeContextHooks(before, after, loss))



def _import_original_graph(raw, deadline, *, family=None, allow_funding_transport_errors=False,
                           monitor_row=False, fair_expiry=False):
    """Validate full original subjects before any trusted replay host is entered."""
    value = _decode_original_graph_wire(raw, deadline)
    return _import_original_graph_payload(value, deadline, family=family,
        allow_funding_transport_errors=allow_funding_transport_errors, monitor_row=monitor_row,
        fair_expiry=fair_expiry)


def _decode_original_graph_wire(raw, deadline):
    import json
    from core.original_receipt_store import _unique
    from core.original_close_graph_reader import _graph_export_bytes, _graph_export_preflight
    _graph_export_preflight(raw,deadline)
    value=json.loads(raw,object_pairs_hook=_unique)
    _native_graph_preflight(value,deadline,node_limit=400000)
    if _graph_export_bytes(value, deadline=deadline)!=raw:
        raise UnsupportedCloseReplay('original graph export must retain canonical bytes')
    return value


def _import_original_graph_payload(value, deadline, *, family=None, allow_funding_transport_errors=False,
                                   monitor_row=False, joined_close=False, fair_expiry=False, create_expiry=False,
                                   physical_family=None):
    from core.original_receipt_store import _validate_record, _validate_witness
    from core.original_close_graph_reader import _bound
    fields={'schema_version','kind','domain','graph','receipts','durable_original_issuer',
        'capability_recovered','continuation_verified','serving_authorized'}
    domain = 'monitor_row' if monitor_row else 'close' if family is None else 'recovery'
    if physical_family is not None:
        domain = physical_family
    if(type(value)is not dict or set(value)!=fields or type(value['schema_version'])is not int
            or value['schema_version']!=1 or value['kind']!='original_native_graph_export_v1'
            or value['domain']!=domain
            or value['durable_original_issuer']!='UNKNOWN'
            or any(value[key]is not False for key in('capability_recovered','continuation_verified','serving_authorized'))):
        raise UnsupportedCloseReplay('original graph export domain or authority metadata differs')
    graph=value['graph']
    from trading.original_close_graph_contract import FALSE_FIELDS
    graph_fields={'root','records','pairs','contexts','retries','graph_complete','state',
        'linked_evidence_available_by_ms','linked_evidence_available_at_cutoff','cutoff_ms',
        'read_scope','graph_scope','native_execution_replay_verified',
        'retained_namespace_completeness_verified','promotion_eligible',*FALSE_FIELDS}
    if(type(graph)is not dict or set(graph)!=graph_fields or graph['retries']!=[]
            or graph['read_scope']!='caller_supplied_pinned_segments'
            or graph['graph_scope']!='declared_original_invocation_records'):
        raise UnsupportedCloseReplay('original graph export closure differs')
    pair_fields={'request','completion','leaf_records','loss','pending','bounds'}
    leaf_fields={'record_id','record_sha256','queued','record','state'}
    def check_pair(pair):
        if(type(pair)is not dict or set(pair)!=pair_fields or type(pair['leaf_records'])is not list
                or any(type(leaf)is not dict or set(leaf)!=leaf_fields for leaf in pair['leaf_records'])):
            raise UnsupportedCloseReplay('original graph pair or leaf wrapper differs')
    if(type(graph['records'])is not list or any(type(row)is not dict
            or set(row)!={'record_id','record_sha256','queued','event'}for row in graph['records'])
            or type(graph['pairs'])is not list or type(graph['contexts'])is not dict):
        raise UnsupportedCloseReplay('original graph record or context wrapper differs')
    check_pair(graph['root'])
    for pair in graph['pairs']:check_pair(pair)
    for context in graph['contexts'].values():
        if type(context)is not dict or not set(context)<={'context_factory','context_enter','context_exit'}:
            raise UnsupportedCloseReplay('original graph context role wrapper differs')
        for pair in context.values():check_pair(pair)
    _root,_final,events=_validate(graph,deadline,family=family,
        allow_funding_transport_errors=allow_funding_transport_errors,monitor_row=monitor_row,
        joined_close=joined_close, fair_expiry=fair_expiry, create_expiry=create_expiry,
        physical_family=physical_family)
    selected={event['record_id']:event for event in events}
    for pair in graph['pairs']:
        for leaf in pair['leaf_records']:selected[leaf['record_id']]=leaf['record']
    receipts=value['receipts']
    if(type(receipts)is not list or len(receipts)!=len(selected)
            or any(type(row)is not dict or set(row)!={'record','record_sha256','witness','witness_sha256'}for row in receipts)):
        raise UnsupportedCloseReplay('original graph export receipt inventory differs')
    checked={}
    for row in receipts:
        if time.monotonic()>=deadline:raise TimeoutError('original graph import time budget exceeded')
        record=_validate_record(canonical(row['record']));identity=record['record_id']
        if(identity in checked or identity not in selected or not _same(record,selected[identity])
                or digest(record)!=row['record_sha256']):
            raise UnsupportedCloseReplay('original graph export record subject differs')
        witness=_validate_witness(canonical(row['witness']),row['witness_sha256'],identity,row['record_sha256'])
        checked[identity]=dict(record=record,witness=witness)
    if [row['record']['record_id']for row in receipts]!=sorted(selected):
        raise UnsupportedCloseReplay('original graph export inventory order differs')
    for pair in graph['pairs']:
        identities=[pair['request']['record_id'],pair['completion']['record_id'],
            *[leaf['record_id']for leaf in pair['leaf_records']]]
        if pair['bounds']!=[_bound(checked[identity])for identity in identities]:
            raise UnsupportedCloseReplay('original graph availability differs from its unchanged witnesses')
    if time.monotonic()>=deadline:raise TimeoutError('original graph import time budget exceeded')
    return graph


def import_original_monitor_row_close_join(raw, *, max_seconds=30.):

    """Reconstruct one joined monitor and its exact Close from validated wire DATA."""

    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30:

        raise UnsupportedCloseReplay('bounded joined monitor close import required')

    return _import_original_monitor_row_close_join(raw, time.monotonic() + max_seconds)





def _import_original_monitor_row_close_join(raw, deadline, *, create_expiry=False):

    from core.original_close_graph_reader import _join_monitor_row_close_graphs



    try:

        value = _decode_original_graph_wire(raw, deadline)

        if (type(value) is not dict or set(value) != {'schema_version','kind','monitor','close'}

                or type(value['schema_version']) is not int or value['schema_version'] != 1

                or value['kind'] != 'original_monitor_close_join_export_v1'):

            raise UnsupportedCloseReplay('joined monitor close wire requires exactly one monitor and one Close')

        parent = _import_original_graph_payload(value['monitor'], deadline, monitor_row=True, joined_close=True)

        child = _import_original_graph_payload(value['close'], deadline, joined_close=True, create_expiry=create_expiry)

        if parent['cutoff_ms'] != child['cutoff_ms']:

            raise UnsupportedCloseReplay('joined monitor close requires the same historical cutoff')

        parent_ids = {row['record']['record_id'] for row in value['monitor']['receipts']}

        child_ids = {row['record']['record_id'] for row in value['close']['receipts']}

        if parent_ids & child_ids:

            raise UnsupportedCloseReplay('joined monitor close receipt identity repeats across graphs')

        joined = _join_monitor_row_close_graphs(parent, child, parent['cutoff_ms'])

        if (joined['parent_join_verified'] is not True

                or joined.get('fair_price_deadline_link_verified') is not True):

            raise UnsupportedCloseReplay('joined monitor close is missing the exact Fair-Price deadline link')

        if time.monotonic() >= deadline:

            raise TimeoutError('joined monitor close import time budget exceeded')

        return joined

    except UnsupportedCloseReplay:

        raise

    except Exception as error:

        raise UnsupportedCloseReplay('joined monitor close wire failed closed validation') from error





def prepare_original_monitor_close_replay(raw, *, max_seconds=30., create_expiry=False):

    """Build the receipt-bound event order for a protective Close or local Create expiry."""

    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30 or type(create_expiry) is not bool:

        raise UnsupportedCloseReplay('bounded protective replay preparation required')

    deadline = time.monotonic() + max_seconds

    joined = _import_original_monitor_row_close_join(raw, deadline, create_expiry=create_expiry)

    try:

        return _prepare_protective_close_tape(joined, deadline, create_expiry=create_expiry)

    except UnsupportedCloseReplay:

        raise

    except Exception as error:

        raise UnsupportedCloseReplay('protective replay preparation failed closed validation') from error





def _validate_local_protective_expiry(graph):

    """Qualify only the actual no-submit decision, error propagation and undo."""

    from core.database import _is_futrend_locally_unsent_claim_mirror

    from trading.futures_physical_close_pending import FIELD

    from trading.original_close_graph_contract import document_parts, document_plain_value, protective_deadline



    def one(role):

        pair, = (pair for pair in graph['pairs'] if pair['request']['request']['service'] == role)

        return pair



    def plain_result(event):

        after = event['document_after']

        return document_plain_value(after, document_parts(after, after=True)[3])



    root = graph['root']['request']

    base = root['close_invocation']['caller_facts']['symbol'].split('/')[0]

    deadline = protective_deadline(root)

    create = one('exchange.create_order')

    start, end = create['request'], create['completion']

    dispatch = end.get('protective_dispatch')

    policy = one('policy.close_inner')

    parent = policy['request']['request']['sha256']

    if (dispatch is None or dispatch['sdk_attempted'] is not False or deadline != dispatch['deadline_monotonic']

            or dispatch['sample_monotonic'] < deadline or start['parent_request_sha256'] != parent

            or end['outcome'] != {'status': 'raised', 'error_tag': 'FuturesOrderDeadlineExpired'}):

        raise UnsupportedCloseReplay('protective expiry requires its recorded local Create decision')



    error = one('service.record_api_error')

    order_endpoint = 'create_order:trend close ' + base

    budget, = (pair for pair in graph['pairs']

               if pair['request']['request']['service'] == 'service.try_consume_api_call'

               and pair['request']['request']['ordinal'] == start['request']['ordinal'] - 2)

    reservation = plain_result(budget['completion'])

    before = error['request']['document_before']

    nodes, args, kwargs, _ = document_parts(before)

    budget_result = document_parts(budget['completion']['document_after'], after=True)[3]

    operands = nodes[args['document']]['items']

    if (len(operands) != 2 or operands[1] != budget_result

            or error['request']['parent_request_sha256'] != parent

            or error['request']['request']['ordinal'] != start['request']['ordinal'] + 1

            or reservation.get('ledger_endpoint') != order_endpoint or reservation.get('row_id') is None

            or reservation.get('allowed') is not True or plain_result(error['completion']) is not None

            or document_plain_value(before, kwargs)

            or not _same(document_plain_value(before, args), [order_endpoint, reservation])):

        raise UnsupportedCloseReplay('protective expiry error report differs from its Create reservation')



    exception = document_parts(end['document_after'], after=True)[3]

    exits = [pair for pair in graph['pairs'] if pair['request']['request']['service'] == 'context.exit']

    guard, = (pair for pair in exits

              if pair['request']['context']['role'] == 'bot_utils.trade_state.registry_order_guard')

    lock, = (pair for pair in exits if pair['request']['context']['role'] == 'core.symbol_locks.close_lock')

    suffix = [pair for pair in graph['pairs']

              if pair['request']['request']['ordinal'] >= start['request']['ordinal']]

    suffix.sort(key=lambda pair: pair['request']['request']['ordinal'])

    if suffix != [create, error, guard, lock]:

        raise UnsupportedCloseReplay('protective expiry contains an unexpected request after local Create')

    before = guard['request']['document_before']

    nodes, args, _, _ = document_parts(before)

    _owner, kind, actual, trace = nodes[args['document']]['items']

    lock_before = lock['request']['document_before']

    lock_nodes, lock_args, _, _ = document_parts(lock_before)

    if (type(exception) is not dict or exception.get('kind') != 'exception'

            or kind.get('kind') != 'exception_type' or trace.get('kind') != 'traceback'

            or guard['request']['parent_request_sha256'] != parent

            or guard['request']['request']['ordinal'] != error['request']['request']['ordinal'] + 1

            or not _same(actual, exception) or plain_result(guard['completion']) is not False

            or lock_nodes[lock_args['document']]['items'][1:] != [None, None, None]

            or plain_result(lock['completion']) is not False):

        raise UnsupportedCloseReplay('protective expiry did not propagate its error through the native guard')

    guard_start, guard_end = guard['request']['record_id'], guard['completion']['record_id']

    error_documents = {

        (end['record_id'], 'document_after'): [exception],

        (guard_start, 'document_before'): [kind, actual, trace],

        (guard_end, 'document_before'): [kind, actual, trace],

        (guard_end, 'document_after'): [kind, actual, trace],

    }

    error_kinds = ('exception', 'exception_type', 'traceback')

    for pair in graph['pairs']:

        for phase in ('request', 'completion'):

            event = pair[phase]

            for field in ('document_before', 'document_after'):

                snapshot = event[field]

                if snapshot is None:

                    continue

                expected = error_documents.pop((event['record_id'], field), [])

                refs = [token for token in snapshot['native_refs'] if token['kind'] in error_kinds]

                if not _same(refs, expected):

                    raise UnsupportedCloseReplay('protective expiry has an unexpected error identity')

                if refs:

                    pending = [snapshot['root'], *(node['items'] for node in snapshot['documents'])]

                    count = 0

                    while pending:

                        token = pending.pop()

                        if type(token) is list:

                            pending.extend(token)

                        elif type(token) is dict and token.get('kind') in error_kinds:

                            count += 1

                    if count != len(expected):

                        raise UnsupportedCloseReplay('protective expiry reuses its error outside the recorded guard exit')

    if error_documents:

        raise UnsupportedCloseReplay('protective expiry lacks its original error documents')



    init, = one('state.physical_initialize')['leaf_records']

    cid, undo = policy['leaf_records']

    report, = one('state.physical_reporting')['leaf_records']

    receipts = [leaf['record'] for leaf in (init, cid, report, undo)]

    revisions = [record['facts']['revision'] for record in receipts]

    if (sum(len(pair['leaf_records']) for pair in graph['pairs']) != 4

            or any(record['kind'] != 'state_file_write_ack' for record in receipts)

            or len({record['writer_id'] for record in receipts}) != 1

            or len(set(revisions)) != 4 or sorted(revisions) != revisions):

        raise UnsupportedCloseReplay('protective expiry lacks its original State write chain')

    pre, post = (record['facts']['snapshot'] for record in receipts[-2:])

    current = pre[base]

    scope = current[FIELD]['scope']

    if (not _is_futrend_locally_unsent_claim_mirror(current, post[base], runtime_scope=scope, symbol=base)

            or not _same({k: v for k, v in pre.items() if k != base}, {k: v for k, v in post.items() if k != base})

            or not guard['completion']['observation']['monotonic_ns'] <= receipts[-1]['original_ack_monotonic_ns']

                <= lock['request']['observation']['monotonic_ns']):

        raise UnsupportedCloseReplay('protective expiry State undo differs from its original guarded postimage')

    return start['record_id']





def _prepare_protective_close_tape(joined, deadline, *, create_expiry=False):

    from trading.original_close_graph_contract import (

        document_parts, document_plain_value, protective_deadline, validate_protective_order_budget,

    )



    def service(pair):

        return pair['request']['request']['service']



    def children(graph, parent):

        parent_hash = parent['request']['request']['sha256']

        matches = (pair for pair in graph['pairs']

                   if pair['request']['parent_request_sha256'] == parent_hash)

        return sorted(matches, key=lambda pair: pair['request']['request']['ordinal'])



    def returned(pair):

        event = pair['completion']

        if event['outcome']['status'] != 'returned':

            raise UnsupportedCloseReplay('protective replay requires a returned clock or reservation')

        after = event['document_after']

        return document_plain_value(after, document_parts(after, after=True)[3])



    def clock_sample(pair):

        sample = returned(pair)

        lower, upper = (pair[phase]['observation']['monotonic_ns'] for phase in ('request', 'completion'))

        if type(lower) is not int or type(upper) is not int or not lower / 1e9 <= sample <= upper / 1e9:

            raise UnsupportedCloseReplay('protective replay clock falls outside its recorded call interval')

        return sample



    parent, child = joined['parent'], joined['child']

    fair, = (pair for pair in parent['pairs'] if service(pair) == 'service.fetch_mexc_liquidation_mark')

    bridge, = (pair for pair in parent['pairs'] if service(pair) == 'host.monitor_close')

    fair_leaves = children(parent, fair)

    if ('fair_dispatch' not in fair_leaves[2]['completion']

            or service(fair_leaves[-1]) != 'clock.mexc_fair_price_final_monotonic'):

        raise UnsupportedCloseReplay('protective replay requires the recorded Fair-Price dispatch and final clock')



    root = child['root']

    facts = root['request']['close_invocation']['caller_facts']

    base = facts['symbol'].split('/')[0]

    mark_deadline = protective_deadline(root['request'])

    root_calls = children(child, root)

    root_clocks = [pair for pair in root_calls if service(pair) == 'clock.protective_close_monotonic']

    lock_context, = (roles for roles in child['contexts'].values()

                     if roles['context_factory']['request']['context']['role'] == 'core.symbol_locks.close_lock')

    lock, enter, release = (lock_context[role] for role in ('context_factory', 'context_enter', 'context_exit'))

    before = lock['request']['document_before']

    _, lock_args, lock_kwargs, _ = document_parts(before)

    lock_options = document_plain_value(before, lock_kwargs)

    if document_plain_value(before, lock_args) != [base] or lock_options.get('bot_name') != 'FUTREND':

        raise UnsupportedCloseReplay('protective replay Close lock belongs to another position scope')

    host_inner, = (pair for pair in root_calls if service(pair) == 'host._close_inner')

    state_get, = (pair for pair in root_calls if service(pair) == 'state.get')

    generation, = (pair for pair in root_calls if service(pair) == 'service.same_position_generation')

    if len(root_clocks) != 3:

        raise UnsupportedCloseReplay('protective replay requires the three recorded Close decision clocks')

    first, checked, rechecked = root_clocks

    lock_path = [first, lock, enter, state_get, generation, checked, rechecked, host_inner, release]

    if [pair for pair in root_calls if pair in lock_path] != lock_path or returned(enter) is not True:

        raise UnsupportedCloseReplay('protective replay requires the recorded acquired Close lock')

    before = state_get['request']['document_before']

    live = returned(state_get)

    if (document_plain_value(before, document_parts(before)[1]) != [base]

            or type(live) is not dict or not live.get('entry_id')

            or live['entry_id'] != facts['row'].get('entry_id')

            or live.get('entry_price_unverified') is not True

            or live.get('verified_flat_pending_accounting') or returned(generation) is not True):

        raise UnsupportedCloseReplay('protective replay state differs from the locked Close generation')

    root_samples = [clock_sample(pair) for pair in root_clocks]

    expected_timeout = min(5.0, mark_deadline - root_samples[0])

    if expected_timeout <= 0 or lock_options.get('timeout') != expected_timeout:

        raise UnsupportedCloseReplay('protective replay Close lock timeout differs from the recorded clock')



    policy, = (pair for pair in children(child, host_inner) if service(pair) == 'policy.close_inner')

    inner_calls = children(child, policy)

    order, = (pair for pair in inner_calls if service(pair) == 'exchange.create_order')

    dispatch = order['completion'].get('protective_dispatch')

    if dispatch is None or dispatch['sdk_attempted'] is not (not create_expiry):

        raise UnsupportedCloseReplay('protective replay requires the recorded SDK dispatch decision')

    clocks = []

    for role in ('clock.protective_before_submit', 'clock.protective_before_budget',

                 'clock.protective_method_resolved'):

        clock, = (pair for pair in inner_calls if service(pair) == role)

        clocks.append(clock)

    submit, budget, resolved = (inner_calls.index(pair) for pair in clocks)

    if not (submit < budget < resolved == budget + 2 and inner_calls[resolved + 1] is order):

        raise UnsupportedCloseReplay('protective replay does not have the recorded submit and reservation sequence')

    reservation = inner_calls[budget + 1]

    if service(reservation) != 'service.try_consume_api_call':

        raise UnsupportedCloseReplay('protective replay lacks its order reservation')

    before = reservation['request']['document_before']

    _, args, kwargs, _ = document_parts(before)

    if (document_plain_value(before, args) != ['create_order:trend close ' + base]

            or document_plain_value(before, kwargs).get('deadline_monotonic') != mark_deadline):

        raise UnsupportedCloseReplay('protective replay reservation differs from the order deadline or endpoint')

    validate_protective_order_budget(root['request'], reservation['completion'], policy['request'])

    reservation_value = returned(reservation)

    if reservation_value.get('allowed') is not True or reservation_value.get('row_id') is None:

        raise UnsupportedCloseReplay('protective replay lacks its durable order reservation')

    samples = [clock_sample(pair) for pair in clocks]

    if not (returned(fair_leaves[-1]) <= root_samples[0] <= root_samples[1] <= root_samples[2]

            <= samples[0] <= samples[1] <= samples[2] < mark_deadline

            and samples[2] <= dispatch['sample_monotonic']

            and (dispatch['sample_monotonic'] >= mark_deadline) is create_expiry):

        raise UnsupportedCloseReplay('protective replay clock sequence differs from its deadline')



    def graph_events(graph):

        return [graph['root']['request'], *(row['event'] for row in graph['records']),

                graph['root']['completion']]



    parent_events, child_events = graph_events(parent), graph_events(child)

    edge = parent_events.index(bridge['request'])

    if parent_events[edge + 1] != bridge['completion']:

        raise UnsupportedCloseReplay('protective replay bridge is not a single paired parent call')

    timeline = [

        *(('monitor', event) for event in parent_events[:edge + 1]),

        *(('close', event) for event in child_events),

        *(('monitor', event) for event in parent_events[edge + 1:]),

    ]

    events = []

    last_observed = None

    for lane, event in timeline:

        if time.monotonic() >= deadline:

            raise TimeoutError('protective replay preparation exceeded its time budget')

        observed = event['observation']['monotonic_ns']

        if observed is not None:

            if last_observed is not None and observed < last_observed:

                raise UnsupportedCloseReplay('protective replay crosses the original monitor Close interval')

            last_observed = observed

        events.append({'lane': lane, 'phase': event['phase'], 'service': event['request']['service'],

                       'record_id': event['record_id'], 'record_sha256': digest(event)})

    if time.monotonic() >= deadline:

        raise TimeoutError('protective replay preparation exceeded its time budget')

    return {**joined, 'event_tape': events, 'monitor_close_record_id': bridge['request']['record_id']}





def import_original_close_graph(raw, *, max_seconds=30., allow_funding_transport_errors=False, _family=None):
    """Import current DATA only; no original issuer or FirstACK is reconstructed."""
    if(type(max_seconds)not in(int,float)or not 0<max_seconds<=30
            or type(allow_funding_transport_errors)is not bool):
        raise UnsupportedCloseReplay('bounded original graph import policy required')
    try:
        return _import_original_graph(raw,time.monotonic()+max_seconds,family=_family,
            allow_funding_transport_errors=allow_funding_transport_errors)
    except UnsupportedCloseReplay:raise
    except Exception as error:
        raise UnsupportedCloseReplay('original graph export failed closed validation')from error


def import_original_physical_partial_recovery_graph(raw, *, max_seconds=30.):
    """Validate exported schema-8 partial recovery DATA without opening a replay host."""
    return _import_original_physical_partial_wire(raw, max_seconds, 'physical_partial_recovery')


def import_original_physical_partial_graph(raw, *, max_seconds=30.):
    """Validate exported schema-7 initial partial-close DATA without opening a replay host."""
    return _import_original_physical_partial_wire(raw, max_seconds, 'physical_partial')


def _import_original_physical_partial_wire(raw, max_seconds, family):
    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30:
        raise UnsupportedCloseReplay(f'bounded {family.replace("_", " ")} import required')
    deadline = time.monotonic() + max_seconds
    try:
        value = _decode_original_graph_wire(raw, deadline)
        return _import_original_graph_payload(value, deadline, physical_family=family)
    except (UnsupportedCloseReplay, TimeoutError):
        raise
    except Exception as error:
        raise UnsupportedCloseReplay(f'invalid {family.replace("_", " ")} wire') from error


_PARTIAL_RECOVERY_ROOT = 'host.physical_partial_recovery'
_PARTIAL_RECOVERY_CID = 'exchange.contractPrivateGetOrderExternalSymbolExternalOid'
_PARTIAL_RECOVERY_POSITIONS = 'exchange.request_protective_positions'
_PARTIAL_RECOVERY_CHECKPOINT = 'state.physical_checkpoint'
_PARTIAL_RECOVERY_CLOCK = ('clock.availability_time_interval_ms', 'service.utc_time_str',
                           'clock.availability_time_interval_ms')
_PARTIAL_RECOVERY_ROLES = (
    _PARTIAL_RECOVERY_ROOT, 'resolve.host.state', 'service._find_order_by_client_id', _PARTIAL_RECOVERY_CID,
    'service.try_consume_api_call', *_PARTIAL_RECOVERY_CLOCK, _PARTIAL_RECOVERY_POSITIONS, *_PARTIAL_RECOVERY_CLOCK,
    'service.try_consume_api_call', *_PARTIAL_RECOVERY_CLOCK, _PARTIAL_RECOVERY_POSITIONS, *_PARTIAL_RECOVERY_CLOCK,
    *_PARTIAL_RECOVERY_CLOCK, _PARTIAL_RECOVERY_CHECKPOINT,
)
_RECOVERY_CID_INDEX = _PARTIAL_RECOVERY_ROLES.index(_PARTIAL_RECOVERY_CID)
_MEXC_PARTIAL_RECOVERY_ROLES = (
    *_PARTIAL_RECOVERY_ROLES[:_RECOVERY_CID_INDEX],
    'service.try_consume_api_call', *_PARTIAL_RECOVERY_ROLES[_RECOVERY_CID_INDEX:],
)
_PARTIAL_RECOVERY_EXTERNAL = frozenset({
    _PARTIAL_RECOVERY_CID, _PARTIAL_RECOVERY_POSITIONS, 'service.try_consume_api_call', *_PARTIAL_RECOVERY_CLOCK,
})

_PARTIAL_SUBMIT_ROOT = 'host.physical_partial_tp'
_PARTIAL_SUBMIT_STATE = ('state.physical_initialize', 'state.physical_reporting', 'state.physical_observation')
_PARTIAL_SUBMIT_ROLES = (
    _PARTIAL_SUBMIT_ROOT, 'resolve.host.state', _PARTIAL_SUBMIT_STATE[0], 'exchange.amount_to_precision',
    'source.uuid4', 'service.utc_time_str', _PARTIAL_SUBMIT_STATE[1], 'context.factory', 'context.enter',
    'service.try_consume_api_call', *_PARTIAL_RECOVERY_CLOCK, _PARTIAL_RECOVERY_POSITIONS, *_PARTIAL_RECOVERY_CLOCK,
    'service.try_consume_api_call', *_PARTIAL_RECOVERY_CLOCK, _PARTIAL_RECOVERY_POSITIONS, *_PARTIAL_RECOVERY_CLOCK,
    'exchange.create_order', 'service.utc_time_str', 'context.exit',
    'service._find_order_by_client_id', _PARTIAL_RECOVERY_CID, _PARTIAL_SUBMIT_STATE[2],
)
_PARTIAL_SUBMIT_EXTERNAL = _PARTIAL_RECOVERY_EXTERNAL | {
    'exchange.amount_to_precision', 'source.uuid4', 'exchange.create_order',
}
_MEXC_CLOSE_MODE = 'exchange.mexc_close_position_mode'
_MEXC_CLOSE_POST = 'exchange.mexc_close_market_order'
_MEXC_CLOSE_PORTS = frozenset({_MEXC_CLOSE_MODE, _MEXC_CLOSE_POST})
_MARKET_SUBMIT_INDEX = _PARTIAL_SUBMIT_ROLES.index('exchange.create_order')
_PARTIAL_SUBMIT_CID_INDEX = _PARTIAL_SUBMIT_ROLES.index(_PARTIAL_RECOVERY_CID)
_ARCHIVED_MEXC_PARTIAL_SUBMIT_ROLES = (
    *_PARTIAL_SUBMIT_ROLES[:_MARKET_SUBMIT_INDEX],
    'service.try_consume_api_call', _MEXC_CLOSE_MODE, _MEXC_CLOSE_POST,
    *_PARTIAL_SUBMIT_ROLES[_MARKET_SUBMIT_INDEX + 1:],
)
_MEXC_PARTIAL_SUBMIT_ROLES = (
    *_PARTIAL_SUBMIT_ROLES[:_MARKET_SUBMIT_INDEX],
    'service.try_consume_api_call', 'service.try_consume_api_call', _MEXC_CLOSE_MODE, _MEXC_CLOSE_POST,
    *_PARTIAL_SUBMIT_ROLES[_MARKET_SUBMIT_INDEX + 1:_PARTIAL_SUBMIT_CID_INDEX],
    'service.try_consume_api_call', *_PARTIAL_SUBMIT_ROLES[_PARTIAL_SUBMIT_CID_INDEX:],
)
_MEXC_PARTIAL_SUBMIT_EXTERNAL = (_PARTIAL_SUBMIT_EXTERNAL - {'exchange.create_order'}) | _MEXC_CLOSE_PORTS


class _PhysicalPartialRecoveryTape:
    def __init__(self, events, deadline, *, external=_PARTIAL_RECOVERY_EXTERNAL):
        self.deadline = deadline
        self.stopped = threading.Event()
        self.cursor = 0
        self.pairs = [(start, end) for start, end in zip(events, events[1:])
                      if start['phase'] == 'request' and start['request']['service'] in external]
        if any(end['phase'] != 'completion' or end['request_event_id'] != start['record_id']
               for start, end in self.pairs):
            raise UnsupportedCloseReplay('physical recovery external request has native children')

    def remaining(self):
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('physical partial recovery replay deadline exceeded')
        return remaining

    def call(self, role, args, kwargs):
        self.remaining()
        if self.cursor >= len(self.pairs):
            raise UnsupportedCloseReplay('physical recovery requested an unrecorded external effect')
        start, end = self.pairs[self.cursor]
        if (role != start['request']['service'] or kwargs != {'native_request_sha256': start['request']['sha256']}
                or not _same(args, (start['document_before'],))):
            raise UnsupportedCloseReplay('physical recovery external request identity differs')
        self.cursor += 1
        return deepcopy(end['document_after'])


class _PhysicalPartialRecoverySession(_Session):
    sdk_roles = frozenset({_PARTIAL_RECOVERY_CID, _PARTIAL_RECOVERY_POSITIONS})

    def __init__(self, graph, host, io, events, leaf, lease, *, mexc_recovery_budget=False):
        super().__init__(graph, host, io, events)
        self.family = 'physical_partial_recovery'
        self.outer = _PARTIAL_RECOVERY_EXTERNAL
        self.exchange = host.ex
        self.lease = lease
        self.checkpoint = leaf
        self.checkpoint_verified = False
        self.mexc_recovery_budget_replay = mexc_recovery_budget

    def _require_sdk(self, role, function):
        from trading.original_close_capture import _position_request_target
        from trading.spot_cash_native_collect import _receiver, _same_lease
        current, lease, _ = _receiver(self.exchange)
        if (self.host.ex is not self.exchange or type(function) is not MethodType
                or function.__self__ is not current or not _same_lease(self.lease, lease)
                or (role == _PARTIAL_RECOVERY_POSITIONS and not _position_request_target(self.host, function))):
            raise UnsupportedCloseReplay('physical recovery SDK receiver or lease changed')
        if self.mexc_recovery_budget_replay or getattr(self, 'mexc_native_close_replay', False):
            from trading.original_persistence_receipts import require_credential_capture_binding

            require_credential_capture_binding(self.host, self.events[0]['scope'], self.exchange, receiver=current)

    def _begin(self, role, function, args, kwargs, **options):
        from trading.original_close_capture import _MexcExternalOrderBinding
        if role in self.sdk_roles:
            self._require_sdk(role, function)
        if role == _PARTIAL_RECOVERY_CID:
            options['binding'] = _MexcExternalOrderBinding(self, function)
        return super()._begin(role, function, args, kwargs, **options)

    def _target_unchanged(self, start):
        role = start['request']['service']
        if role in self.sdk_roles:
            self._require_sdk(role, self.targets[start['record_id']][0])
        super()._target_unchanged(start)

    def _external(self, start, views):
        result = super()._external(start, views)
        role = start['request']['service']
        if role == 'service.try_consume_api_call':
            from bot_utils.api_budget import ApiCallReservation
            from trading.original_close_graph_contract import document_parts, document_plain_value
            from trading.original_service_dto import validate_service_response_packet

            before = start['document_before']
            _, _, keywords, _ = document_parts(before)
            validate_service_response_packet(role, result, document_plain_value(before, keywords))
            return ApiCallReservation(result['allowed'], result['row_id'], ledger_endpoint=result['ledger_endpoint'])
        return result

    def invoke(self, role, function, args, kwargs, *, external=False, graph_role='call'):
        if role != _PARTIAL_RECOVERY_CHECKPOINT:
            return super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)
        from bot_utils.trade_state import TradeState

        try:
            start, views = self._begin(role, function, args, kwargs, graph_role=graph_role)
            state = self.host.state
            if type(state) is not TradeState or type(function) is not MethodType or function.__self__ is not state:
                raise UnsupportedCloseReplay('physical recovery checkpoint lost its original State')
            location, revision = state._db_file, state._persisted_rev
            _physical_recovery_isolated_store(location)
            result = function(*args, **kwargs)
            self._verify_durable_state_snapshot(state, location, revision, self.checkpoint)
            self._finish(start, views, result)
            self.checkpoint_verified = True
            return result
        except Exception as error:
            raise _Abort('physical recovery checkpoint differs') from error


class _PhysicalPartialSubmitSession(_PhysicalPartialRecoverySession):
    sdk_roles = (_PhysicalPartialRecoverySession.sdk_roles
                 | {'exchange.create_order', 'exchange.amount_to_precision'} | _MEXC_CLOSE_PORTS)

    def __init__(self, graph, host, io, events, leaves, lease, *, mexc_native_close):
        super().__init__(graph, host, io, events, None, lease)
        self.family = 'physical_partial'
        self.mexc_native_close_replay = mexc_native_close
        self.mexc_close_submit_seen = False
        self.outer = _MEXC_PARTIAL_SUBMIT_EXTERNAL if mexc_native_close else _PARTIAL_SUBMIT_EXTERNAL
        self.leaves = leaves
        self.initial_revision = None
        self.verified_writes = []

    def _require_sdk(self, role, function):
        if role == 'exchange.amount_to_precision':
            from trading.spot_cash_native_collect import _receiver, _same_lease
            _, lease, _ = _receiver(self.exchange)
            if (self.host.ex is not self.exchange or type(function) is not MethodType
                    or function.__self__ is not self.exchange.base or not _same_lease(self.lease, lease)):
                raise UnsupportedCloseReplay('physical submit precision lost its original SDK base')
        else:
            super()._require_sdk(role, function)
            if role in _MEXC_CLOSE_PORTS:
                import ccxt
                from config.native_tls_policy import _PinnedSession

                if (type(function.__self__) is not ccxt.mexc or function.__func__ is not ccxt.mexc.fetch2
                        or type(function.__self__.session) is not _PinnedSession):
                    raise UnsupportedCloseReplay('physical submit lost the original pinned MEXC transport receiver')

    def invoke(self, role, function, args, kwargs, *, external=False, graph_role='call'):
        if role == 'service.try_consume_api_call' and args == ('mexc_contract_close_position_mode',):
            from trading.original_close_graph_contract import document_parts, document_plain_value

            self._check()
            snapshot = self.events[self.cursor]['document_before']
            _, _, options_token, _ = document_parts(snapshot)
            recorded = document_plain_value(snapshot, options_token)
            recorded_deadline = recorded.get('deadline_monotonic')
            live_deadline = kwargs.get('deadline_monotonic')
            if (type(recorded_deadline) is not float or not 0 < recorded_deadline < math.inf
                    or type(live_deadline) is not float or not time.monotonic() < live_deadline < math.inf):
                raise _Abort('MEXC replay position-mode reservation lost its valid deadline')
            # Only the recorded budget port sees the captured absolute clock.
            # The surrounding replay still uses its own real timeout.
            kwargs = {**kwargs, 'deadline_monotonic': recorded_deadline}
        if role in ('exchange.create_order', _MEXC_CLOSE_POST):
            state = self.host.state
            if role == _MEXC_CLOSE_POST:
                body = args[3]
                base = self.events[0]['close_invocation']['caller_facts']['symbol'].split('/', 1)[0]
                row = state.get(base)
                if (type(row) is not dict or row.get('partial_exit_client_order_id') != body.get('externalOid')
                        or row.get('partial_exit_requested_amount') != body.get('vol')):
                    raise _Abort('MEXC physical replay POST differs from its persisted partial intent')
                self.mexc_close_submit_seen = True
            else:
                base = args[0].split('/', 1)[0]
            with state._lock:
                guard_count = state._registry_order_inflight.get(base, 0)
            if guard_count != 1 or self.verified_writes != list(_PARTIAL_SUBMIT_STATE[:2]):
                raise _Abort('physical submit Create lacks its durable intent and active order guard')
        if role not in _PARTIAL_SUBMIT_STATE:
            return super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)
        from bot_utils.trade_state import TradeState
        from trading.futrend_close_policy import _physical_claim_mirror

        try:
            start, views = self._begin(role, function, args, kwargs, graph_role=graph_role)
            state = self.host.state
            if (type(state) is not TradeState or type(function) is not MethodType
                    or function.__self__ is not state or function.__func__ is not TradeState.update_many):
                raise UnsupportedCloseReplay('physical submit write lost its original State')
            location, revision = state._db_file, state._persisted_rev
            _physical_recovery_isolated_store(location)
            if role == 'state.physical_reporting':
                initial = self.leaves['state.physical_initialize']['record']['facts']['revision']
                intent = self.leaves[_PARTIAL_SUBMIT_ROOT]
                if self.initial_revision is None or revision - self.initial_revision != intent['record']['facts']['revision'] - initial:
                    raise UnsupportedCloseReplay('physical submit has no matching durable intent revision')
                self._verify_durable_state_snapshot(state, location, self.initial_revision, intent)
                _physical_claim_mirror(self.host, args[0], kwargs['expected_row'])
            result = function(*args, **kwargs)
            if result is not True:
                raise UnsupportedCloseReplay('physical submit State write did not succeed')
            self._verify_durable_state_snapshot(state, location, revision, self.leaves[role])
            self._finish(start, views, result)
            if role == 'state.physical_initialize':
                self.initial_revision = state._persisted_rev
            self.verified_writes.append(role)
            return result
        except Exception as error:
            raise _Abort('physical submit State write differs') from error


def _invoke_physical_partial_replay(host, function, args, kwargs, frame, kind):
    from trading.original_close_capture import _CLOSE
    session = _CLOSE.get()
    if session is None or session.replay_mode is not True:
        return False, None
    submit = kind == 'private_partial_tp'
    expected = _PhysicalPartialSubmitSession if submit else _PhysicalPartialRecoverySession
    if submit and session.family != 'physical_partial':
        return False, None
    if (type(session) is not expected or session.host is not host
            or not session.current() or session.cursor != 0 or session.stack):
        raise _Abort('physical partial replay lost its original root scope')
    from trading.original_runtime_capture import _PhysicalCallerFrame
    binding = _PhysicalCallerFrame(host, kind, args, kwargs, frame)
    result = session.invoke(_PARTIAL_SUBMIT_ROOT if submit else _PARTIAL_RECOVERY_ROOT,
                            function, args, kwargs, graph_role='root')
    if not binding.matches():
        raise _Abort('physical recovery original wrapper changed during replay')
    return True, result


def _physical_recovery_isolated_store(location):
    from core import database, paths
    from research_runtime import research_runtime_paths
    from trading.file_paths import checked_path

    runtime = research_runtime_paths(paths.PROJECT_ROOT)
    if runtime is None:
        raise UnsupportedCloseReplay('physical recovery needs a configured isolated research runtime')
    state = checked_path(location, label='physical recovery replay State')
    db = checked_path(database.DB_PATH, label='physical recovery replay DB')
    if db != paths.DB_PATH or state == db:
        raise UnsupportedCloseReplay('physical recovery State and DB paths differ from the configured store')
    for path in (state, db, *(db.with_name(db.name + suffix) for suffix in ('-wal', '-shm', '-journal'))):
        checked = checked_path(path, label='physical recovery replay file')
        if (not checked.is_relative_to(runtime.runtime_root)
                or (checked.exists() and (not checked.is_file() or checked.stat().st_nlink != 1))):
            raise UnsupportedCloseReplay('physical recovery file is outside the isolated store')
    sql = database.get_connection()
    attached = sql.execute('PRAGMA database_list').fetchall()
    if (sql.in_transaction or any(row[1] not in ('main', 'temp') for row in attached)
            or checked_path(attached[0][2], label='physical recovery active SQLite') != db):
        raise UnsupportedCloseReplay('physical recovery connection left its isolated store')
    return state


def replay_original_physical_partial_recovery_graph(raw, *, trusted_host_factory, max_seconds=30.):
    """Replay one recorded successful Schema 8 partial recovery on a local preimage.

    The trusted factory owns a dedicated, quiescent research host and disposes
    of its isolated preimage after divergence, including a late checkpoint error.
    """
    return _replay_physical_partial_graph(
        raw, trusted_host_factory, max_seconds, family='physical_partial_recovery')


def replay_original_physical_partial_graph(raw, *, trusted_host_factory, max_seconds=30.):
    """Replay one recorded MEXC nonterminal Schema 7 submit on its isolated preimage.

    The Create response is replayed from the graph. The dedicated host owns
    the actual local State writes and must be discarded after divergence.
    """
    return _replay_physical_partial_graph(raw, trusted_host_factory, max_seconds, family='physical_partial')


def _replay_physical_partial_graph(raw, trusted_host_factory, max_seconds, *, family):
    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30:
        raise UnsupportedCloseReplay('bounded physical partial replay required')
    deadline = time.monotonic() + max_seconds
    submit = family == 'physical_partial'
    try:
        graph = _import_original_graph_payload(_decode_original_graph_wire(raw, deadline), deadline, physical_family=family)
        root, _, events = _validate(graph, deadline, physical_family=family)
        requests = [event for event in events if event['phase'] == 'request']
        actual_roles = tuple(event['request']['service'] for event in requests)
        mexc_native_close = submit and actual_roles == _MEXC_PARTIAL_SUBMIT_ROLES
        mexc_recovery_budget = not submit and actual_roles == _MEXC_PARTIAL_RECOVERY_ROLES
        if submit:
            role_roster = _MEXC_PARTIAL_SUBMIT_ROLES if mexc_native_close else _PARTIAL_SUBMIT_ROLES
        else:
            role_roster = _MEXC_PARTIAL_RECOVERY_ROLES if mexc_recovery_budget else _PARTIAL_RECOVERY_ROLES
        archived_submit = submit and actual_roles == _ARCHIVED_MEXC_PARTIAL_SUBMIT_ROLES
        if (actual_roles != role_roster and not archived_submit
                or (submit or mexc_recovery_budget) and root['scope']['venue'] != 'mexc'):
            raise UnsupportedCloseReplay('unsupported physical partial request roster or venue')
        if not (mexc_native_close or mexc_recovery_budget):
            raise UnsupportedCloseReplay('historical physical partial graph has no recorded order recovery budget')
        lookup_parent = requests[role_roster.index('service._find_order_by_client_id')]['request']['sha256']
        recovery_budget_request = (requests[role_roster.index(_PARTIAL_RECOVERY_CID) - 1]
                                   if mexc_native_close or mexc_recovery_budget else None)
        if any(event['parent_request_sha256'] != (lookup_parent if role == _PARTIAL_RECOVERY_CID or event is recovery_budget_request
                                                 else root['request']['sha256'])
               for role, event in zip(role_roster[1:], requests[1:], strict=True)):
            raise UnsupportedCloseReplay('physical partial request parents differ')
        leaf_pairs = [(pair['request']['request']['service'], leaf) for pair in graph['pairs']
                      for leaf in pair['leaf_records']]
        expected_leaves = (_PARTIAL_SUBMIT_ROOT, *_PARTIAL_SUBMIT_STATE) if submit else (_PARTIAL_RECOVERY_CHECKPOINT,)
        if (tuple(role for role, _ in leaf_pairs) != expected_leaves
                or any(leaf['record']['kind'] != 'state_file_write_ack' for _, leaf in leaf_pairs)):
            raise UnsupportedCloseReplay('physical partial replay needs its original State write evidence')
        leaves = dict(leaf_pairs)
        tape = _PhysicalPartialRecoveryTape(events, deadline,
            external=_MEXC_PARTIAL_SUBMIT_EXTERNAL if mexc_native_close else _PARTIAL_SUBMIT_EXTERNAL
                     if submit else _PARTIAL_RECOVERY_EXTERNAL)

        from bot_utils.thread_exchange import ThreadLocalExchange
        from bot_utils.trade_state import TradeState
        from core.futures_bot import FuturesBot
        from core.futures_bot_exits import FuturesExitsMixin
        from core.trend_futures_bot import TrendFuturesBot
        from trading.futrend_close_policy import _physical_claim_mirror, _physical_live_row
        from trading.futures_reduce_fill_ledger import runtime_scope
        from trading.original_close_capture import _CLOSE
        from trading.original_persistence_receipts import require_credential_capture_binding
        from trading.original_runtime_capture import _RUNTIME
        from trading.spot_cash_native_collect import _receiver, _same_lease

        with trusted_host_factory(deepcopy(graph)) as host:
            if (not isinstance(host, TrendFuturesBot) or host.simulation is not False
                    or host.BOT_NAME != 'FUTREND' or type(host.state) is not TradeState
                    or type(host.ex) is not ThreadLocalExchange or _CLOSE.get() is not None or _RUNTIME.get() is not None
                    or any(FuturesBot._runtime_threads(host).values())):
                raise UnsupportedCloseReplay('physical partial recovery needs a quiescent isolated original FUTREND host')
            state_owner = host.state
            state = _physical_recovery_isolated_store(state_owner._db_file)
            scope = runtime_scope(host)
            if any(root['scope'].get(key) != value for key, value in scope.items()):
                raise UnsupportedCloseReplay('physical recovery original scope differs')
            receiver, lease, _ = _receiver(host.ex)
            require_credential_capture_binding(host, root['scope'], host.ex, receiver=receiver)
            facts = root['close_invocation']['caller_facts']
            base = facts['symbol'].split('/', 1)[0]
            row = host.state.get(base)
            if not _same(row, facts['row']) or not _same(_Session._read_isolated_state(state).get(base), row):
                raise UnsupportedCloseReplay('physical recovery State preimage differs')
            if submit:
                try:
                    _physical_claim_mirror(host, base, row)
                except ValueError as error:
                    raise UnsupportedCloseReplay('physical submit Claim preimage differs') from error
                caller, target = host._execute_partial_tp, FuturesExitsMixin._execute_partial_tp
                args = (base, row, *(facts[name] for name in
                    ('curr', 'move_pct', 'pnl_pct_margin', 'entry', 'liq_price', 'margin', 'lev', 'pos_type')))
                session = _PhysicalPartialSubmitSession(
                    graph, host, tape, events, leaves, lease, mexc_native_close=mexc_native_close,
                )
            else:
                caller, target = host._recover_pending_partial_exit, TrendFuturesBot._recover_pending_partial_exit
                args = (base, row, facts['curr'])
                session = _PhysicalPartialRecoverySession(
                    graph, host, tape, events, leaves[_PARTIAL_RECOVERY_CHECKPOINT], lease,
                    mexc_recovery_budget=mexc_recovery_budget,
                )
            if type(caller) is not MethodType or caller.__self__ is not host or caller.__func__ is not target:
                raise UnsupportedCloseReplay('physical partial replay needs its original wrapper')
            token = _CLOSE.set(session)
            try:
                result = caller(*args)
                verified = (session.verified_writes == list(_PARTIAL_SUBMIT_STATE) if submit else session.checkpoint_verified)
                expected_return = False if submit else True
                if (result is not expected_return or session.stack or session.targets or session.cursor != len(events)
                        or tape.cursor != len(tape.pairs) or not verified):
                    raise UnsupportedCloseReplay('physical partial replay did not consume its recorded execution')
                tape.remaining()
            finally:
                _CLOSE.reset(token)
            _, final_lease, _ = _receiver(session.exchange)
            if (host.state is not state_owner or host.ex is not session.exchange
                    or _physical_recovery_isolated_store(state_owner._db_file) != state
                    or runtime_scope(host) != scope or not _same_lease(lease, final_lease)
                    or any(FuturesBot._runtime_threads(host).values())):
                raise UnsupportedCloseReplay('physical recovery final owner or store differs')
            expected = leaves[expected_leaves[-1]]['record']['facts']['snapshot'][base]
            final = _physical_live_row(host, base, expected)
            _physical_claim_mirror(host, base, final)
            if submit and state_owner._registry_order_inflight:
                raise UnsupportedCloseReplay('physical submit retained an active State order guard')
            tape.remaining()
        return dict(state='REPLAYED', consumed_event_pairs=len(events)//2, external_answers=tape.cursor,
                    native_execution_replay_verified=True, checkpoint_verified=not submit,
                    durable_original_issuer='UNKNOWN', original_first_ack_verified=False,
                    account_truth_verified=False, source_authority_verified=False, serving_authorized=False)
    except UnsupportedCloseReplay:
        raise
    except (_Abort, Exception) as error:
        detail = 'physical partial submit replay diverged' if submit else 'physical partial recovery replay diverged'
        raise UnsupportedCloseReplay(detail) from error

def import_original_monitor_row_graph(raw, *, max_seconds=30.):
    """Import bounded schema-17 monitor row DATA without a nested Close."""
    if type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30:
        raise UnsupportedCloseReplay('bounded original graph import policy required')
    try:
        return _import_original_graph(raw, time.monotonic() + max_seconds, monitor_row=True)
    except UnsupportedCloseReplay:
        raise
    except Exception as error:
        raise UnsupportedCloseReplay('original monitor row export failed closed validation') from error


def replay_original_monitor_row_graph(raw, *, trusted_host_factory, max_seconds=30.):
    """Continue an exported monitor row in a trusted isolated host."""
    if type(raw) is not bytes:
        raise UnsupportedCloseReplay('monitor row continuation requires its original wire export')
    return replay_original_close_graph(
        raw, trusted_host_factory=trusted_host_factory, max_seconds=max_seconds, _monitor_row=True,
    )


class _MonitorCloseReached(BaseException):
    pass


class _ProtectiveCloseLock(_Session):

    def __init__(self, graph, host, io, events, started, finished, *, full=False, create_expiry=False):

        super().__init__(graph, host, io, events)

        self.outer = self.outer | _PROTECTIVE_CLOSE_CLOCKS

        self.stop_role = None if full else events[-1]['request']['service']

        self.protective_create_execution = full

        self.create_expiry = create_expiry

        self.expiry_error = None

        if create_expiry:

            self.outer = self.outer | {'service.record_api_error'}

        self.protective_create_replay = full or self.stop_role == _PROTECTIVE_CREATE_STOP

        self.create_sample = None

        self.approval_verified = False

        self.report_revision = None

        if self.protective_create_replay:

            self.outer = self.outer | {_PROTECTIVE_INTENT_STOP}

        self.reached = _Abort('protective close reached its recorded stop request')

        self.started, self.finished = started, finished

        self.verified_physical_writes = {}

        self.initial_revision = None

        self.order_guard = None

        self.position_reads = []

        self.physical_pairs = {pair['request']['request']['service']: pair for pair in graph['pairs']

                               if pair['request']['request']['service'] in (

                                   'policy.close_inner', 'state.physical_initialize', 'state.physical_reporting',

                                   'state.physical_checkpoint',

                               )}



    def require_isolated_state(self):

        from pathlib import Path

        from bot_utils.trade_state import TradeState

        from core import database

        from core.paths import PROJECT_ROOT

        from research_runtime import research_runtime_paths



        state = self.host.state

        research = research_runtime_paths(PROJECT_ROOT)

        if research is None or type(state) is not TradeState:

            raise _Abort('protective close requires isolated research lock, database and State paths')

        state_path = Path(state._db_file).resolve(strict=True)

        database_path = Path(database.DB_PATH).resolve(strict=True)

        if (any(not path.is_file() or not path.is_relative_to(research.runtime_root)

                for path in (state_path, database_path)) or state_path.samefile(database_path)):

            raise _Abort('protective close requires isolated research lock, database and State paths')

        connection = database.get_connection()

        main, = (file for _, name, file in connection.execute('PRAGMA database_list') if name == 'main')

        if not main or Path(main).resolve(strict=True) != database_path or connection.in_transaction:

            raise _Abort('protective close advisory database handle differs from its isolated path or transaction')

        if connection.execute(

            "SELECT 1 FROM temp.sqlite_schema WHERE lower(tbl_name) IN ('advisory_locks','bot_open_positions') LIMIT 1"

        ).fetchone() is not None:

            raise _Abort('isolated SQLite has temporary shadowing of the protective close tables')



    def context(self, factory, args, kwargs, *, role, owner=None):

        if (role == 'bot_utils.trade_state.registry_order_guard'

                and (self.stop_role == _PROTECTIVE_INTENT_STOP or self.protective_create_replay)):

            from bot_utils.trade_state import TradeState



            state, base, _row = args

            native = state.registry_order_guard

            if (state is not self.host.state or type(state) is not TradeState

                    or type(native) is not MethodType or native.__self__ is not state

                    or native.__func__ is not TradeState.registry_order_guard or self.order_guard is not None):

                raise _Abort('isolated physical intent requires its native State order guard')

            self.order_guard = (state, base)

            self.verify_order_guard(0)

        return super().context(factory, args, kwargs, role=role, owner=owner)



    def verify_order_guard(self, expected):

        if self.order_guard is None:

            raise _Abort('isolated physical intent lost its State order guard')

        state, base = self.order_guard

        with state._lock:

            actual = state._registry_order_inflight.get(base, 0)

        if self.host.state is not state or type(actual) is not int or actual != expected:

            raise _Abort('isolated physical intent State order guard count differs')



    def invoke(self, role, function, args, kwargs, *, external=False, graph_role='call'):

        if role == 'state.get' or role == 'policy.close_inner' and self.stop_role != 'host._close_inner':

            from bot_utils.trade_state import TradeState

            state = self.host.state

            if type(state) is not TradeState or (role == 'state.get' and (

                type(function) is not MethodType or function.__self__ is not state

                or function.__func__ is not TradeState.get

            )):

                raise _Abort('protective close requires the isolated native State read')

            if not state._registry_lock.acquire(timeout=self.io.remaining()):

                raise _Abort('protective close could not acquire its State registry lock')

            try:

                if state._registry_retry_pending:

                    raise _Abort('protective close State has pending registry writes')

                if role == 'policy.close_inner' and self.create_expiry:

                    for name in ('clear_futrend_locally_unsent_full_intent', '_clear_futrend_physical_intent'):

                        actual = getattr(state, name)

                        if (type(actual) is not MethodType or actual.__self__ is not state

                                or actual.__func__ is not getattr(TradeState, name)):

                            raise _Abort('isolated Create expiry requires its original native State undo')

                value = super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)

                if role == 'policy.close_inner' and self.create_expiry:

                    self._verify_local_undo()

                return value

            finally:

                state._registry_lock.release()

        if role in ('state.physical_initialize', 'state.physical_reporting', 'state.physical_checkpoint'):

            return self._write_physical_state(role, function, args, kwargs, graph_role)

        if role == _PROTECTIVE_POSITION_READ and self.protective_create_replay:

            from trading.original_close_capture import _ProtectivePositionFrame



            expected = ('fetch_positions:scoped', 'fetch_positions:global') * (

                2 if self.protective_create_execution and not self.create_expiry else 1

            )

            if len(self.position_reads) >= len(expected):

                raise _Abort('protective preflight requested an extra positions read')

            endpoint = expected[len(self.position_reads)]

            try:

                frame = _ProtectivePositionFrame(self.host, function)

                self._verify_active_reservation(frame.reservation, endpoint)

                if frame.endpoint != endpoint or self.stack[-1]['request']['service'] != 'policy.close_inner':

                    raise UnsupportedCloseReplay('protective position frame differs from its bound endpoint or parent')

                value = super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)

                if not frame.matches():

                    raise UnsupportedCloseReplay('protective position receiver or reservation changed during replay')

                self.position_reads.append(endpoint)

                return value

            except Exception as error:

                raise _Abort('protective preflight lost its actual SDK frame or reservation') from error

        if role == _PROTECTIVE_CREATE_STOP:

            raise _Abort('protective Create requires its deadline-bound replay request')

        if role != self.stop_role:

            return super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)

        try:

            if role == _PROTECTIVE_PREPARE_STOP and 'state.physical_initialize' not in self.verified_physical_writes:

                raise UnsupportedCloseReplay('physical preparation lacks its verified durable State write')

            if role == _PROTECTIVE_INTENT_STOP:

                self._verify_retained_intent()

            self._begin(role, function, args, kwargs, graph_role=graph_role)

            if self.cursor != len(self.events):

                raise UnsupportedCloseReplay('protective close did not reach its bound locked inner call')

        except Exception as error:

            raise _Abort('actual protective locked inner call differs from its receipt') from error

        raise self.reached



    def _verify_retained_intent(self):

        if set(self.verified_physical_writes) != {

            'state.physical_initialize', 'policy.close_inner', 'state.physical_reporting',

        }:

            raise UnsupportedCloseReplay('physical intent lacks its verified durable CID and report writes')

        self.verify_order_guard(1)



    def _verify_active_reservation(self, reservation, endpoint):

        from bot_utils.api_budget import ApiCallReservation



        cached = self.reservation_views.get(id(reservation))

        if (type(reservation) is not ApiCallReservation or cached is None or cached[0] is not reservation

                or reservation.allowed is not True or reservation.ledger_endpoint != endpoint

                or cached[1].get('ledger_endpoint') != endpoint or cached[1].get('row_id') != reservation.row_id):

            raise UnsupportedCloseReplay('protective request lost its actual recorded reservation')



    def protective_create_clock(self):

        self._check()

        if self.create_sample is None or not self.stack or self.stack[-1]['request']['service'] != _PROTECTIVE_CREATE_STOP:

            raise _Abort('protective approval clock left its bound request')

        return self.create_sample



    def observe_protective_create_request(self, function, args, kwargs, before_native):

        try:

            import ccxt

            from bot_utils.funding_schedule import _native_receiver

            from bot_utils.futures_order import FuturesOrderDeadlineExpired, create_order_with_retry

            from config.native_tls_policy import _PinnedSession

            from trading.original_close_graph_contract import protective_deadline



            if not self.protective_create_replay:

                raise UnsupportedCloseReplay('Create request left the protective replay boundary')

            receiver, local, _ = _native_receiver(self.host.ex)

            if (type(receiver) is not ccxt.mexc or local is None or type(function) is not MethodType

                    or function.__self__ is not receiver or function.__func__ is not ccxt.mexc.create_order

                    or receiver is self.host.ex._base or type(receiver.session) is not _PinnedSession

                    or receiver.session is self.host.ex._base.session or receiver.session.trust_env is not False

                    or receiver.apiKey or receiver.secret):

                raise UnsupportedCloseReplay('protective Create requires the isolated credential-free SDK clone')

            caller = create_order_with_retry

            if (type(before_native) is not FunctionType or before_native.__globals__ is not caller.__globals__

                    or before_native.__code__.co_name != 'approve_native'

                    or not any(code is before_native.__code__ for code in caller.__code__.co_consts)):

                raise UnsupportedCloseReplay('protective Create lost its native approval callback')

            frame = sys._getframe(2)

            if (frame.f_code is not caller.__code__ or frame.f_globals is not caller.__globals__

                    or frame.f_locals.get('approve_native') is not before_native):

                raise UnsupportedCloseReplay('protective Create left its actual order caller')

            closed = dict(zip(before_native.__code__.co_freevars,

                              (cell.cell_contents for cell in before_native.__closure__), strict=True))

            deadline = protective_deadline(self.events[0])

            if (not _same(closed.get('submission_deadline'), deadline)

                    or closed.get('submission_attempted') is not False

                    or self.position_reads != ['fetch_positions:scoped', 'fetch_positions:global']):

                raise UnsupportedCloseReplay('protective Create closure differs from its deadline or preflight')

            facts = self.events[0]['close_invocation']['caller_facts']

            base = facts['symbol'].split('/')[0]

            self._verify_active_reservation(frame.f_locals.get('reservation'), 'create_order:trend close ' + base)

            self._verify_retained_intent()

            start, views = self._begin(_PROTECTIVE_CREATE_STOP, function, args, kwargs)

            if self.protective_create_execution:

                end = self.events[self.cursor]

                packet = end['protective_dispatch']

                if (self.approval_verified or packet['sdk_attempted'] is not (not self.create_expiry)

                        or not _same(packet['deadline_monotonic'], deadline)):

                    raise UnsupportedCloseReplay('protective Create lost its recorded approval decision')

                self.create_sample = packet['sample_monotonic']

                try:

                    approved = before_native()

                except FuturesOrderDeadlineExpired as error:

                    if (not self.create_expiry or type(error) is not FuturesOrderDeadlineExpired

                            or not _same(error._protective_dispatch_sample, (packet['sample_monotonic'], deadline))

                            or frame.f_locals.get('submission_attempted') is not False):

                        raise UnsupportedCloseReplay('actual local Create approval expiry differs from its receipt') from error

                    self._finish(start, views, error)

                    self.expiry_error = error

                    self.approval_verified = True

                    raise

                finally:

                    self.create_sample = None

                if self.create_expiry or not _same(approved, (packet['sample_monotonic'], deadline)) or frame.f_locals.get('submission_attempted') is not True:

                    raise UnsupportedCloseReplay('actual protective approval differs from its recorded dispatch')

                value = self._external(start, views)

                self.approval_verified = True

                return value

            if self.cursor != len(self.events):

                raise UnsupportedCloseReplay('protective Create differs from its bound request')

        except Exception as error:

            if self.expiry_error is error:

                raise

            detail = str(error) if type(error) is UnsupportedCloseReplay else 'protective Create request could not be verified'

            raise _Abort(detail) from error

        raise self.reached



    def _verify_local_undo(self):

        from bot_utils.trade_state import _CLAIM_EXTRA_FIELDS

        from core.database import read_futrend_physical_claim_snapshot_db

        from trading.futrend_close_policy import _physical_claim_mirror

        from trading.futures_physical_close_pending import FIELD



        try:

            self.verify_order_guard(0)

            self.require_isolated_state()

            state = self.host.state

            report, = self.physical_pairs['state.physical_reporting']['leaf_records']

            _, undo = self.physical_pairs['policy.close_inner']['leaf_records']

            base = self.events[0]['close_invocation']['caller_facts']['symbol'].split('/')[0]

            if (self.expiry_error is None or self.report_revision is None

                    or state._persisted_rev - self.report_revision != (

                        undo['record']['facts']['revision'] - report['record']['facts']['revision'])):

                raise UnsupportedCloseReplay('isolated Create expiry lost its original State undo revision')

            self._verify_durable_state_snapshot(state, state._db_file, self.report_revision, undo)

            after = undo['record']['facts']['snapshot'][base]

            if not _same(state.get(base), after):

                raise UnsupportedCloseReplay('isolated Create expiry RAM differs from its State undo')

            _physical_claim_mirror(self.host, base, after)

            extra = {key: after[key] for key in _CLAIM_EXTRA_FIELDS if key in after}

            claim = read_futrend_physical_claim_snapshot_db(

                runtime_scope=after[FIELD]['scope'], symbol=base, expected_row=after, expected_claim_extra=extra,

            )

            if type(claim) is not dict or not _same(claim.get('carrier'), after[FIELD]):

                raise UnsupportedCloseReplay('isolated Create expiry claim differs from its State undo')

            self.verified_physical_writes['locally_unsent_undo'] = undo['record_id']

        except Exception as error:

            detail = str(error) if type(error) is UnsupportedCloseReplay else 'isolated Create expiry State undo could not be verified'

            raise _Abort(detail) from error



    def _write_physical_state(self, role, function, args, kwargs, graph_role):

        from bot_utils.trade_state import TradeState

        from trading.futrend_close_policy import _physical_claim_mirror

        try:

            self.require_isolated_state()

            state = self.host.state

            pair = self.physical_pairs.get(role)

            if (self.stop_role == 'host._close_inner' or pair is None or role in self.verified_physical_writes

                    or type(function) is not MethodType or function.__self__ is not state

                    or function.__func__ is not TradeState.update_many):

                raise UnsupportedCloseReplay('unsupported isolated physical State write')

            leaf, = pair['leaf_records']

            if leaf['record']['kind'] != 'state_file_write_ack':

                raise UnsupportedCloseReplay('physical State write lacks its original State write receipt')

            start, views = self._begin(role, function, args, kwargs, graph_role=graph_role)

            if start['record_id'] != pair['request']['record_id']:

                raise UnsupportedCloseReplay('physical State write differs from its bound State request')

            location, revision = state._db_file, state._persisted_rev

            before = self._read_isolated_state(location)

            base, expected_row = args[0], kwargs['expected_row']

            if type(before) is not dict or not _same(before.get(base), expected_row):

                raise UnsupportedCloseReplay('isolated disk State differs from the original physical preimage')

            try:

                _physical_claim_mirror(self.host, base, expected_row)

            except ValueError as error:

                raise UnsupportedCloseReplay('isolated SQLite claim differs from the original physical preimage') from error

            if role == 'state.physical_reporting':

                if self.initial_revision is None:

                    raise UnsupportedCloseReplay('physical reporting lost its prior initialized State')

                cid_leaf = self.physical_pairs['policy.close_inner']['leaf_records'][0]

                initial_leaf, = self.physical_pairs['state.physical_initialize']['leaf_records']

                cid_revision = cid_leaf['record']['facts']['revision']

                init_revision = initial_leaf['record']['facts']['revision']

                if revision - self.initial_revision != cid_revision - init_revision:

                    raise UnsupportedCloseReplay('isolated CID State revision differs from its original advance')

                self._verify_durable_state_snapshot(state, location, self.initial_revision, cid_leaf)

            if role == 'state.physical_checkpoint':

                if (not self.protective_create_execution or not self.approval_verified

                        or len(self.position_reads) != 4 or revision != self.report_revision):

                    raise UnsupportedCloseReplay('isolated physical checkpoint lacks its original execution and residual')

                reporting_leaf, = self.physical_pairs['state.physical_reporting']['leaf_records']

                report_revision = reporting_leaf['record']['facts']['revision']

            value = function(*args, **kwargs)

            if value is not True:

                raise UnsupportedCloseReplay('isolated physical State write did not report success')

            self._finish(start, views, value)

            self._verify_durable_state_snapshot(state, location, revision, leaf)

            if role == 'state.physical_initialize':

                self.initial_revision = state._persisted_rev

            elif role == 'state.physical_reporting':

                if state._persisted_rev - revision != leaf['record']['facts']['revision'] - cid_revision:

                    raise UnsupportedCloseReplay('isolated reporting State revision differs from its original advance')

                self.verified_physical_writes['policy.close_inner'] = cid_leaf['record_id']

                self.report_revision = state._persisted_rev

            else:

                if state._persisted_rev - revision != leaf['record']['facts']['revision'] - report_revision:

                    raise UnsupportedCloseReplay('isolated checkpoint revision differs from its original advance')

                _physical_claim_mirror(self.host, base, self._read_isolated_state(location)[base])

            self.verified_physical_writes[role] = leaf['record_id']

            return value

        except Exception as error:

            detail = str(error) if type(error) is UnsupportedCloseReplay else 'physical State write could not be verified'

            raise _Abort(detail) from error





class _MonitorClosePrefix(_Session):
    protective_monitor_replay = True

    def __init__(self, graph, host, io, events, bridge_id, child=None, *, fair_expiry=False):
        super().__init__(graph, host, io, events, monitor_row=True)
        self.outer = self.outer | _FAIR_PRICE_OUTER
        self.bridge_id = bridge_id
        self.child = child
        self.locked_close_verified = False
        self.reached = _MonitorCloseReached()
        self.dispatch = None
        self.fair_expiry = fair_expiry
        self.verified_expiry_record_ids = None

    def invoke(self, role, function, args, kwargs, *, external=False, graph_role='call'):
        if role != 'host.monitor_close':
            return super().invoke(role, function, args, kwargs, external=external, graph_role=graph_role)
        try:
            start, views = self._begin(role, function, args, kwargs, graph_role=graph_role)
            full = self.child is not None and self.child.protective_create_execution
            if start['record_id'] != self.bridge_id or (not full and self.cursor != len(self.events)):
                raise UnsupportedCloseReplay('monitor did not reach the bound protective Close request')
        except Exception as error:
            raise _Abort('actual protective Close request differs from its receipt') from error
        if self.child is not None:
            from trading.original_close_capture import _CLOSE
            child = self.child
            token = _CLOSE.set(child)
            child.started.set()
            try:
                child._check()
                child.require_isolated_state()
                if full:
                    cash_wakeup = getattr(self.host, '_futrend_cash_wakeup_event', None)
                    reconcile = getattr(self.host, '_reconcile_thread', None)
                    if (type(cash_wakeup) is not threading.Event or cash_wakeup.is_set()
                            or reconcile is not None and (type(reconcile) is not threading.Thread or reconcile.is_alive())):
                        raise _Abort('physical checkpoint requires an isolated cash wakeup and inactive worker')
                value = function(*args, **kwargs)
            except _Abort as stop:
                if (stop is not child.reached or child.cursor != len(child.events)
                        or not child.stack or child.stack[-1] is not child.events[-1]):
                    raise
                if child.stop_role in (_PROTECTIVE_INTENT_STOP, _PROTECTIVE_CREATE_STOP):
                    child.verify_order_guard(0)
                self.locked_close_verified = True
            else:
                if (not full or child.cursor != len(child.events) or child.stack
                        or not child.approval_verified
                        or ('locally_unsent_undo' if child.create_expiry else 'state.physical_checkpoint')

                            not in child.verified_physical_writes

                        or getattr(self.host, '_futrend_cash_wakeup_event', None) is not cash_wakeup

                        or cash_wakeup.is_set() is child.create_expiry):
                    raise _Abort('protective close did not complete its bound graph and checkpoint')
                child.verify_order_guard(0)
                self.locked_close_verified = True
            finally:
                _CLOSE.reset(token)
                child.finished.set()
            if full:
                self._finish(start, views, value)
                return value
        raise self.reached

    def fair_dispatch_clock(self):
        self._check()
        if self.dispatch is None or not self.stack or self.stack[-1]['request']['service'] != 'exchange.fetch_mexc_fair_price':
            raise _Abort('Fair-Price clock requested outside its bound dispatch')
        return self.dispatch['sample_monotonic']

    def invoke_fair_price_dispatch(self, function, args, kwargs, before_native):
        try:
            import ccxt
            from bot_utils.funding_schedule import _native_receiver
            from config.exchange_config import safe_fetch_mexc_liquidation_mark
            from config.native_tls_policy import _PinnedSession
            from types import FunctionType

            exchange = self.host.ex
            receiver, local, _ = _native_receiver(exchange)
            if (type(receiver) is not ccxt.mexc or local is None or type(function) is not MethodType
                    or function.__self__ is not receiver or function.__func__ is not ccxt.mexc.fetch2
                    or receiver is exchange._base or type(receiver.session) is not _PinnedSession
                    or receiver.session is exchange._base.session or receiver.session.trust_env is not False
                    or receiver.apiKey or receiver.secret):
                raise UnsupportedCloseReplay('Fair-Price replay requires its isolated credential-free MEXC clone')
            reader = safe_fetch_mexc_liquidation_mark
            if (type(before_native) is not FunctionType or before_native.__globals__ is not reader.__globals__
                    or before_native.__code__.co_name != 'bound_timeout'
                    or not any(code is before_native.__code__ for code in reader.__code__.co_consts)):
                raise UnsupportedCloseReplay('Fair-Price replay requires the original timeout callback')
            start, views = self._begin('exchange.fetch_mexc_fair_price', function, args, kwargs)
            end = self.events[self.cursor]
            packet = end['fair_dispatch']
            if self.fair_expiry:
                return self._run_fair_timeout(start, views, end, packet, receiver, before_native)
            self.dispatch = packet
            try:
                actual = before_native()
            finally:
                self.dispatch = None
            expected = (packet['sample_monotonic'], packet['deadline_monotonic'],
                        packet['original_timeout'], packet['effective_timeout'])
            if (not _same(actual, expected) or not _same(receiver.timeout, packet['effective_timeout'])):
                raise UnsupportedCloseReplay('actual Fair-Price timeout differs from its receipt')
            return self._external(start, views)
        except Exception as error:
            if (self.fair_expiry and type(error) is TimeoutError
                    and self.verified_expiry_record_ids is not None):
                raise
            detail = str(error) if type(error) is UnsupportedCloseReplay else 'Fair-Price dispatch could not be bound'
            raise _Abort(detail) from error

    def _run_fair_timeout(self, start, views, end, packet, receiver, before_native):
        if self.verified_expiry_record_ids is not None or packet['effective_timeout'] is not None:
            raise UnsupportedCloseReplay('Fair-Price timeout lost its local native expiry decision')
        self.dispatch = packet
        try:
            before_native()
        except TimeoutError as error:
            expected = (packet['sample_monotonic'], packet['deadline_monotonic'],
                        packet['original_timeout'], None)
            if (type(error) is not TimeoutError or not _same(error._fair_dispatch_sample, expected)
                    or not _same(receiver.timeout, packet['original_timeout'])):
                raise UnsupportedCloseReplay('actual local Fair-Price expiry differs from its receipt') from error
            self._finish(start, views, error)
            self.verified_expiry_record_ids = [start['record_id'], end['record_id']]
            raise
        finally:
            self.dispatch = None
        raise UnsupportedCloseReplay('actual native Fair-Price callback did not expire')


def replay_original_monitor_fair_expiry(raw, *, trusted_host_factory, max_seconds=30.):

    """Execute only the witnessed local Fair-Price expiry without a Close-Child."""

    if (type(raw) is not bytes or not callable(trusted_host_factory)

            or type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30):

        raise UnsupportedCloseReplay('bounded Fair-Price expiry requires its native wire and isolated host')

    return _replay_original_close_graph(

        raw, trusted_host_factory, time.monotonic() + max_seconds, monitor_row=True, fair_expiry=True,

    )





def replay_original_monitor_close_request(raw, *, trusted_host_factory, max_seconds=30., through_close_lock=False):
    """Execute the original monitor on one isolated host through its Close request or lock."""
    if (not callable(trusted_host_factory) or type(max_seconds) not in (int, float)
            or not 0 < max_seconds <= 30 or type(through_close_lock) is not bool):
        raise UnsupportedCloseReplay('bounded protective monitor replay requires an isolated host factory')
    return _replay_original_close_graph(
        raw, trusted_host_factory, time.monotonic() + max_seconds,
        monitor_row=True, protective_monitor=True, through_close_lock=through_close_lock,
    )


def replay_original_monitor_physical_prepare(raw, *, trusted_host_factory, max_seconds=30.,

                                             through_intent=False, through_create_request=False,

                                             through_checkpoint=False):

    """Execute the protective Close through State, intent, or its offline Create request."""

    if (not callable(trusted_host_factory) or type(max_seconds) not in (int, float)

            or not 0 < max_seconds <= 30 or type(through_intent) is not bool

            or type(through_create_request) is not bool or type(through_checkpoint) is not bool):

        raise UnsupportedCloseReplay('bounded physical Close preparation requires an isolated host factory')

    return _replay_original_close_graph(

        raw, trusted_host_factory, time.monotonic() + max_seconds, monitor_row=True,

        protective_monitor=True, through_close_lock=True, physical_prepare=True,

        physical_intent=through_intent or through_create_request or through_checkpoint,

        physical_create=through_create_request or through_checkpoint, physical_full=through_checkpoint,

    )





def replay_original_monitor_create_expiry(raw, *, trusted_host_factory, max_seconds=30.):

    """Run the joined original Close through local Create expiry and its native State undo."""

    if (type(raw) is not bytes or not callable(trusted_host_factory)

            or type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30):

        raise UnsupportedCloseReplay('bounded protective Create expiry requires its joined wire and isolated host')

    return _replay_original_close_graph(

        raw, trusted_host_factory, time.monotonic() + max_seconds, monitor_row=True,

        protective_monitor=True, through_close_lock=True, physical_prepare=True, physical_intent=True,

        physical_create=True, physical_full=True, create_expiry=True,

    )





def replay_original_close_graph(graph, *, trusted_host_factory, max_seconds=30.,
                                allow_funding_transport_errors=False, _family=None, _monitor_row=False):
    """Use a caller-owned, separately isolated contextmanager yielding a host.

    The factory is trusted code, not a path or callable supplied by an artifact.
    It must isolate SQLite, claims, state, locks and notification/config inputs.
    No production CLI invokes this narrow integration API.

    The research-only opt-in supports one text-blind TransportError leaf under
    a direct native fetch_realized_funding call and the same exchange receiver.
    Wrapper/clone ownership and other error classifiers remain unsupported.
    Recovery uses its separate schema6 wrapper and grants no startup continuity.
    A replayed None does not certify terminal trade accounting.
    """
    if (not callable(trusted_host_factory) or type(max_seconds) not in (int, float) or not 0 < max_seconds <= 30
            or type(allow_funding_transport_errors) is not bool
            or (_monitor_row and (_family is not None or allow_funding_transport_errors))):
        raise UnsupportedCloseReplay('invalid explicit close replay harness or deadline')
    return _replay_original_close_graph(
        graph, trusted_host_factory, time.monotonic() + max_seconds,
        allow_funding_transport_errors=allow_funding_transport_errors, _family=_family, monitor_row=_monitor_row,
    )


def _validate_protective_create_budgets(events, graph, *, after_create=()):

    from trading.original_close_graph_contract import document_parts, document_plain_value

    from trading.original_service_dto import validate_service_response_packet



    services = (_PROTECTIVE_INTENT_STOP, _PROTECTIVE_POSITION_READ)

    calls = [event for event in events if event['phase'] == 'request' and event['request']['service'] in services]

    if [event['request']['service'] for event in calls] != [*services, *services, services[0]]:

        raise UnsupportedCloseReplay('protective Create lacks its two private reads and three budget calls')

    pairs = {pair['request']['record_id']: pair for pair in graph['pairs']}

    base = graph['root']['request']['close_invocation']['caller_facts']['symbol'].split('/')[0]

    reservations = calls[::2]

    endpoints = ['fetch_positions:scoped', 'fetch_positions:global', 'create_order:trend close ' + base]

    if after_create:

        tail_roles = (*services, 'exchange.fetch_order')

        tail = [event for event in after_create

                if event['phase'] == 'request' and event['request']['service'] in tail_roles]

        if [event['request']['service'] for event in tail] != ['exchange.fetch_order', *services, *services]:

            raise UnsupportedCloseReplay('protective checkpoint lacks its order and two residual reads')

        reservations.extend(tail[1::2])

        endpoints.extend(('fetch_positions:scoped', 'fetch_positions:global'))

    ids = set()

    for start, endpoint in zip(reservations, endpoints, strict=True):

        before = start['document_before']

        _, args, kwargs, _ = document_parts(before)

        options = document_plain_value(before, kwargs)

        if (document_plain_value(before, args) != [endpoint] or options.get('critical') is not True

                or options.get('return_reservation') is not True):

            raise UnsupportedCloseReplay('protective Create budget differs from its native endpoint')

        after = pairs[start['record_id']]['completion']['document_after']

        value = document_plain_value(after, document_parts(after, after=True)[3])

        reservation = validate_service_response_packet(_PROTECTIVE_INTENT_STOP, value, options)

        if (reservation['allowed'] is not True or reservation['row_id'] is None

                or reservation['ledger_endpoint'] != endpoint or reservation['row_id'] in ids):

            raise UnsupportedCloseReplay('protective Create lacks its separate original reservations')

        ids.add(reservation['row_id'])





def _replay_original_close_graph(graph, trusted_host_factory, deadline, *,
                                 allow_funding_transport_errors=False, _family=None, monitor_row=False,
                                 protective_monitor=False, through_close_lock=False, physical_prepare=False,

                                 physical_intent=False, physical_create=False, physical_full=False,

                                 fair_expiry=False, create_expiry=False):
    _monitor_row = monitor_row
    monitor_close_id = None
    child_graph = None
    child_events = []
    _preflight = _close_preflight if _family is None else _recovery_preflight
    imported=type(graph)is bytes
    try:
        if protective_monitor:
            if not imported or not monitor_row:
                raise UnsupportedCloseReplay('protective monitor replay requires the original joined wire')
            joined = _import_original_monitor_row_close_join(graph, deadline, create_expiry=create_expiry)

            prepared = _prepare_protective_close_tape(joined, deadline, create_expiry=create_expiry)
            graph, monitor_close_id = prepared['parent'], prepared['monitor_close_record_id']
            if through_close_lock:
                child_graph = prepared['child']
                _, _, child_events = _validate(child_graph, deadline, joined_close=True, create_expiry=create_expiry)
                stop_role = _PROTECTIVE_PREPARE_STOP if physical_prepare else 'host._close_inner'
                edge = next(index for index, event in enumerate(child_events)
                            if event['request']['service'] == stop_role and event['phase'] == 'request')
                if physical_prepare:
                    initializers = [pair for pair in child_graph['pairs']
                                    if pair['request']['request']['service'] == 'state.physical_initialize']
                    if (len(initializers) != 1 or len(initializers[0]['leaf_records']) != 1
                            or initializers[0]['request'] not in child_events[:edge]
                            or initializers[0]['leaf_records'][0]['record']['kind'] != 'state_file_write_ack'):
                        raise UnsupportedCloseReplay('physical preparation requires its original State initialization receipt')
                if physical_intent:

                    from trading.original_close_graph_contract import document_parts, document_plain_value

                    policy, = (pair for pair in child_graph['pairs']

                               if pair['request']['request']['service'] == 'policy.close_inner')

                    report, = (pair for pair in child_graph['pairs']

                               if pair['request']['request']['service'] == 'state.physical_reporting')

                    if (len(policy['leaf_records']) != (2 if create_expiry else 1)

                            or len(report['leaf_records']) != 1

                            or any(pair['leaf_records'][0]['record']['kind'] != 'state_file_write_ack'

                                   for pair in (policy, report))):

                        raise UnsupportedCloseReplay('physical intent requires its original CID and reporting receipts')

                    receipt_chain = [pair['leaf_records'][0]['record']

                                     for pair in (initializers[0], policy, report)]

                    if len({record['writer_id'] for record in receipt_chain}) != 1:

                        raise UnsupportedCloseReplay('physical intent State receipts have different original writers')

                    first, middle, last = (record['facts']['revision'] for record in receipt_chain)

                    if not first < middle < last:

                        raise UnsupportedCloseReplay('physical intent State receipt revisions do not increase')

                    edge = child_events.index(report['completion']) + 1

                    stop = child_events[edge]

                    before = stop['document_before']

                    _, args, options, _ = document_parts(before)

                    if (stop['phase'] != 'request' or stop['request']['service'] != _PROTECTIVE_INTENT_STOP

                            or stop['parent_request_sha256'] != policy['request']['request']['sha256']

                            or document_plain_value(before, args) != ['fetch_positions:scoped']

                            or document_plain_value(before, options) != {'critical': True, 'return_reservation': True}):

                        raise UnsupportedCloseReplay('physical intent lacks its original scoped private preflight boundary')

                    if physical_create:

                        order, = (pair for pair in child_graph['pairs']

                                  if pair['request']['request']['service'] == _PROTECTIVE_CREATE_STOP)

                        create_edge = child_events.index(order['request'])

                        _validate_protective_create_budgets(

                            child_events[edge:create_edge], child_graph,

                            after_create=child_events[create_edge + 1:] if physical_full and not create_expiry else (),

                        )

                        edge = create_edge

                if physical_full and not create_expiry:

                    checkpoint, = (pair for pair in child_graph['pairs']

                                   if pair['request']['request']['service'] == 'state.physical_checkpoint')

                    receipt, = checkpoint['leaf_records']

                    record = receipt['record']

                    child_leaf_count = sum(len(pair['leaf_records']) for pair in child_graph['pairs'])

                    if (child_leaf_count != 4 or record['kind'] != 'state_file_write_ack'

                            or record['writer_id'] != receipt_chain[-1]['writer_id']

                            or record['facts']['revision'] <= receipt_chain[-1]['facts']['revision']):

                        raise UnsupportedCloseReplay('physical checkpoint lacks its same-writer original receipt')

                elif not physical_full:

                    child_events = child_events[:edge + 1]
        elif imported:
            graph=_import_original_graph(graph,deadline,family=_family,
                allow_funding_transport_errors=allow_funding_transport_errors, monitor_row=_monitor_row,
                fair_expiry=fair_expiry)
        _preflight(graph, deadline)
        graph = deepcopy(graph)
        funding_plan = None if _monitor_row else {}
        root, final, events = _validate(graph, deadline,
            allow_funding_transport_errors=allow_funding_transport_errors,
            funding_plan=funding_plan, family=_family, monitor_row=_monitor_row,

            joined_close=monitor_close_id is not None, fair_expiry=fair_expiry)

        if monitor_close_id is not None and not physical_full:

            edge = next(index for index, event in enumerate(events) if event['record_id'] == monitor_close_id)

            events = events[:edge + 1]
    except UnsupportedCloseReplay:
        raise
    except Exception as error:
        raise UnsupportedCloseReplay('original close graph failed closed validation') from error
    from tools.futrend_caller_replay import _IO, _Stop
    from trading.original_close_graph_contract import EXCHANGE_SERVICES
    outer = _MONITOR_ROW_OUTER if _monitor_row else _OUTER if _family is None else _OUTER | _RECOVERY_OUTER
    if monitor_close_id is not None or fair_expiry:

        outer = outer | _FAIR_PRICE_OUTER

    context = {'kind': ('derived_original_monitor_fair_expiry_replay_v1' if fair_expiry else 'derived_original_monitor_create_expiry_replay_v1' if create_expiry else

        'derived_original_monitor_physical_checkpoint_replay_v1' if physical_full else

        'derived_original_monitor_physical_create_request_replay_v1' if physical_create else

        'derived_original_monitor_physical_intent_replay_v1' if physical_intent else

        'derived_original_monitor_physical_prepare_replay_v1' if physical_prepare else

        'derived_original_monitor_close_lock_replay_v1' if child_graph is not None else

        'derived_original_monitor_close_request_replay_v1' if monitor_close_id is not None else

        'derived_original_monitor_row_replay_v1' if _monitor_row else
        'derived_original_close_graph_replay_v1' if _family is None else 'derived_original_recovery_graph_replay_v1'), 'root_event_sha256': digest(root),
               'invocation_sha256': root['invocation_sha256']}
    if child_graph is not None:
        context['close_root_event_sha256'] = digest(child_events[0])
    if allow_funding_transport_errors:
        context['funding_transport_error_policy'] = _FUNDING_POLICY
    decision = {'event_id': 'derived.close.' + digest(context)[:32], 'process_id': root['process_id'],
                'state_generation': None, **context}
    io = _IO(decision, deadline, digest(context))
    result, mappings = {}, []
    child_started, child_finished = threading.Event(), threading.Event()

    def failure():
        error = result.get('error')
        return (str(error) if type(error) in (UnsupportedCloseReplay, _Abort)
                else 'isolated native close execution is unsupported')

    def execute():
        from trading.original_close_capture import _CLOSE
        try:
            with trusted_host_factory(deepcopy(graph) if _monitor_row else graph) as host:
                if fair_expiry:
                    session = _MonitorClosePrefix(graph, host, io, events, None, fair_expiry=True)
                elif monitor_close_id is None:
                    session = _Session(graph, host, io, events, funding_plan, family=_family,
                                       monitor_row=_monitor_row)
                else:
                    child = None if child_graph is None else _ProtectiveCloseLock(

                        child_graph, host, io, child_events, child_started, child_finished, full=physical_full,

                        create_expiry=create_expiry,

                    )

                    session = _MonitorClosePrefix(graph, host, io, events, monitor_close_id, child)
                token = _CLOSE.set(session)
                try:
                    from trading.original_close_graph_contract import document_parts
                    facts = root['close_invocation']['caller_facts']
                    nodes, arguments, _keywords, _value = document_parts(root['document_before'])
                    recorded_row = nodes[arguments['document']]['items'][2 if _monitor_row else 3]
                    # Facts are canonical JSON; recreate the original operand's
                    # dictionary order, sequence types and shared aliases from
                    # its already validated document graph instead.
                    input_pool = {}
                    def operand(token):
                        if type(token) is not dict:
                            return token
                        if set(token) != {'document'}:
                            raise UnsupportedCloseReplay('native root row is not a plain input document')
                        identity = token['document']
                        if identity not in input_pool:
                            node = nodes[identity]
                            if node['type'] == 'dict':
                                value = {key: operand(child) for key, child in node['items']}
                            elif node['type'] in ('tuple', 'list'):
                                value = [operand(child) for child in node['items']]
                                if node['type'] == 'tuple':
                                    value = tuple(value)
                            else:
                                raise UnsupportedCloseReplay('native root row has an unsupported input document')
                            input_pool[identity] = value
                        return input_pool[identity]
                    row = operand(recorded_row)
                    if _monitor_row:
                        from core.trend_futures_bot import TrendFuturesBot
                        value = session.invoke(
                            'host.monitor_row', TrendFuturesBot._monitor_heal_position,
                            (host, facts['symbol'].split('/')[0], row), {}, graph_role='root',
                        )
                        result['verified_isolated_state_write_record_ids'] = list(session.verified_monitor_writes)
                    elif _family is None:
                        value = host._close_position(facts['symbol'].split('/')[0], row, facts['reason'])
                    else:
                        value = host._handle_exit_recovery_gate(facts['symbol'].split('/')[0], row)
                    if physical_full:

                        if not session.locked_close_verified:

                            raise UnsupportedCloseReplay('monitor did not complete its protective Close')

                        writes = child.verified_physical_writes

                        result.update(monitor_close_request_verified=True, locked_close_request_verified=True,

                                      child_internal_calls=child.internal_calls,

                                      verified_isolated_physical_write_record_id=writes['state.physical_initialize'],

                                      verified_isolated_intent_write_record_ids=[

                                          writes['policy.close_inner'], writes['state.physical_reporting'],

                                      ],

                                      )

                        if create_expiry:

                            result['verified_isolated_undo_write_record_id'] = writes['locally_unsent_undo']

                        else:

                            result['verified_isolated_checkpoint_write_record_id'] = writes['state.physical_checkpoint']

                    elif monitor_close_id is not None:

                        raise UnsupportedCloseReplay('monitor returned before its verified Close request')

                    if session.cursor != len(events) or session.stack:
                        raise UnsupportedCloseReplay('actual close did not consume its declared graph')
                    if fair_expiry:
                        if value is not False or session.verified_expiry_record_ids is None:
                            raise UnsupportedCloseReplay('monitor did not finish its bound local Fair-Price expiry')
                        result['verified_fair_timeout_record_ids'] = session.verified_expiry_record_ids
                    result.update(return_value=value, internal_calls=session.internal_calls)
                    if _family is not None:
                        if session.pending_recovery_reads:
                            raise UnsupportedCloseReplay('native recovery left an unacknowledged existing-trade read')
                        result['consumed_native_accounting_read_record_ids'] = list(session.completed_recovery_reads)
                    if allow_funding_transport_errors:
                        result.update(funding_transport_errors_replayed=session.funding_errors_replayed,
                            funding_transport_error_policy=_FUNDING_POLICY, research_only=True)
                except _MonitorCloseReached as stop:
                    if (monitor_close_id is None or stop is not session.reached or session.cursor != len(events)
                            or not session.stack or session.stack[-1]['record_id'] != monitor_close_id):
                        raise UnsupportedCloseReplay('isolated monitor did not reach its bound Close request') from stop
                    result.update(monitor_close_request_verified=True, internal_calls=session.internal_calls)

                    if child is not None and session.locked_close_verified is True:

                        result.update(locked_close_request_verified=True,

                                      child_internal_calls=child.internal_calls)

                        if child.verified_physical_writes:

                            result['verified_isolated_physical_write_record_id'] = child.verified_physical_writes[

                                'state.physical_initialize']

                            if physical_intent:

                                result['verified_isolated_intent_write_record_ids'] = [

                                    child.verified_physical_writes[role]

                                    for role in ('policy.close_inner', 'state.physical_reporting')

                                ]
                finally:
                    _CLOSE.reset(token)
        except BaseException as error:
            result['error'] = error
        finally:
            try:
                io.requests.put({'done': True}, timeout=io.remaining())
            except BaseException:
                pass
    worker = threading.Thread(target=execute, name='isolated-original-close-replay', daemon=True)
    worker.start()
    consumed = {event['record_id'] for event in events}

    external = [pair for pair in graph['pairs'] if pair['request']['record_id'] in consumed

                and pair['request']['request']['service'] in outer | EXCHANGE_SERVICES

                and not (fair_expiry and pair['request']['request']['service'] == 'exchange.fetch_mexc_fair_price')]
    external.sort(key=lambda pair: pair['request']['request']['ordinal'])
    schedule = [(pair, _monitor_row) for pair in external]
    if child_graph is not None:
        completed_requests = {event['request_event_id'] for event in child_events if event['phase'] == 'completion'}
        child_outer = _OUTER | EXCHANGE_SERVICES | _PROTECTIVE_CLOSE_CLOCKS
        if physical_create:
            child_outer = child_outer | {_PROTECTIVE_INTENT_STOP}
        if create_expiry:
            child_outer = (child_outer - {_PROTECTIVE_CREATE_STOP}) | {'service.record_api_error'}
        child_external = [pair for pair in child_graph['pairs'] if pair['request']['record_id'] in completed_requests
                          and pair['request']['request']['service'] in child_outer]
        child_external.sort(key=lambda pair: pair['request']['request']['ordinal'])
        if physical_full:

            bridge = next(event for event in events if event['record_id'] == monitor_close_id)

            ordinal = bridge['request']['ordinal']

            cut = sum(pair['request']['request']['ordinal'] < ordinal for pair in external)

            schedule[cut:cut] = [(pair, physical_create) for pair in child_external]

        else:

            schedule.extend((pair, physical_create) for pair in child_external)
    try:
        for pair, monitor_transport in schedule:
            pending = io.requests.get(timeout=io.remaining())
            if pending.get('done'):
                raise UnsupportedCloseReplay(failure()) from result.get('error')
            start, end = pair['request'], pair['completion']
            service = start['request']['service']
            transport = _monitor_transport_role(service) if monitor_transport else service
            if (pending['service'] != transport
                    or not _same(pending['args'], [start['document_before']])
                    or pending['kwargs'] != {'native_request_sha256': start['request']['sha256']}):
                raise UnsupportedCloseReplay('derived close I/O differs from its native external request')
            mappings.append({'native_request_event_id': start['record_id'],
                'native_request_sha256': start['request']['sha256'], 'native_completion_event_id': end['record_id'],
                'derived_request_id': pending['request_id'], 'derived_request_sha256': pending['sha256'],
                'service': service})
            io.continuation_sha256 = digest({'previous': io.continuation_sha256, 'native_completion': digest(end)})
            io.responses.put(deepcopy(end['document_after']), timeout=io.remaining())
        if io.requests.get(timeout=io.remaining()) != {'done': True}:
            raise UnsupportedCloseReplay('actual close requested an unrecorded external leaf')
        worker.join(timeout=io.remaining())
        if worker.is_alive() or 'error' in result:
            raise UnsupportedCloseReplay(failure())
        if monitor_close_id is not None and result.get('monitor_close_request_verified') is not True:
            raise UnsupportedCloseReplay('isolated monitor did not reach its bound Close request')
        if child_graph is not None and result.get('locked_close_request_verified') is not True:
            raise UnsupportedCloseReplay('isolated protective close did not reach its bound locked inner call')
        if fair_expiry and 'verified_fair_timeout_record_ids' not in result:

            raise UnsupportedCloseReplay('isolated monitor did not replay its Fair-Price expiry')

        if physical_prepare and 'verified_isolated_physical_write_record_id' not in result:
            raise UnsupportedCloseReplay('isolated physical preparation did not verify a durable State write')
    except (Empty, TimeoutError) as error:
        raise UnsupportedCloseReplay('isolated close did not reach its next recorded boundary') from error
    finally:
        io.stopped.set()
        if worker.is_alive():
            try:
                io.responses.put_nowait(_Stop())
            except Exception:
                pass
            if child_started.is_set():
                # A broker stop can interrupt the tape while native acquisition
                # is still running. Wait for native unwinding before returning.
                child_finished.wait()
            worker.join(timeout=.25)
    persistence_ids = [leaf['record_id'] for pair in graph['pairs']

                       if pair['completion']['record_id'] in consumed for leaf in pair['leaf_records']]

    if physical_full:

        tape_ids = [entry['record_id'] for entry in prepared['event_tape']]

        persistence_ids.extend((result['verified_isolated_physical_write_record_id'],

                                *result['verified_isolated_intent_write_record_ids'],

                                result['verified_isolated_undo_write_record_id' if create_expiry

                                       else 'verified_isolated_checkpoint_write_record_id']))

    else:

        tape_ids = [event['record_id'] for event in (*events, *child_events)]

    return {'state': ('REPLAYED_MONITOR_FAIR_EXPIRY' if fair_expiry else

                      'REPLAYED_MONITOR_PHYSICAL_CREATE_EXPIRY' if create_expiry else

                      'REPLAYED_MONITOR_PHYSICAL_CHECKPOINT' if physical_full else

                      'REPLAYED_MONITOR_PHYSICAL_CREATE_REQUEST' if physical_create else

                      'REPLAYED_MONITOR_PHYSICAL_INTENT' if physical_intent else

                      'REPLAYED_MONITOR_PHYSICAL_PREPARE' if physical_prepare else

                      'REPLAYED_MONITOR_CLOSE_LOCK' if child_graph is not None else

                      'REPLAYED_MONITOR_CLOSE_REQUEST' if monitor_close_id is not None else 'REPLAYED'),
        **result, **({'transport_original_witnesses_verified':True} if imported else {}),
        'mapped_requests': mappings,
        'native_execution_replay_verified': monitor_close_id is None or physical_full,
        'request_count': len(mappings), 'consumed_native_record_ids': tape_ids,
        'validated_persistence_record_ids': persistence_ids,
        'domain_mapping': context, 'trusted_isolated_factory_required': True,
        'full_private_io_coverage_verified': False, 'source_authority_verified': False,
        'account_truth_verified': False, 'original_first_ack_verified': False,
        'retained_namespace_completeness_verified': False, 'promotion_eligible': False}
