"""Closed original port observations; neither execution nor ACK authority.

Native state and explicit entry ports are supported. Runtime ownership, pairing,
loaded-target continuity and durable storage are separate caller obligations.
"""
from __future__ import annotations

import json
import math
import re

from trading.futrend_io_contract import build_request
from trading.original_persistence_receipts import (
    CLOCK_KIND, MAX_FACT_BYTES, OperationContext, ReceiptQueue, canonical, digest,
)
from trading.original_runtime_capture import _loaded_manifest

_BASE = re.compile(r'[A-Z0-9]{1,24}\Z')
_FIELDS = set('''schema_version kind phase record_id request_event_id producer_id process_id
    scope invocation_id invocation_sha256 parent_request_sha256 order_domain request
    target_loaded target_loaded_sha256 observation outcome leaf_records leaf_capture_failures
    full_private_io_coverage_verified source_authority_verified account_truth_verified
    original_first_ack_verified'''.split())
_FALSE_FIELDS = ('full_private_io_coverage_verified', 'source_authority_verified',
                 'account_truth_verified', 'original_first_ack_verified')
_ERRORS = {'RuntimeError', 'ValueError', 'TransportError', 'KeyboardInterrupt', 'SystemExit'}
STATE_PORTS = frozenset({'service.promote_position_generation', 'state.add'})
MONITOR_KIND = 'original_futrend_monitor_port_event_v1'
ENTRY_FEATURE_KIND = 'original_entry_feature_port_event_v1'
ENTRY_FEATURE_SERVICE = 'service.emit_expectancy_candidate'
PARTIAL_EFFECT_KIND = 'original_partial_effect_port_event_v1'
ENTRY_FEATURE_NAMES = frozenset(('score', 'spread_bps', 'funding_rate_pct', 'trend_votes', 'realized_vol'))
PORT_EVENT_KINDS = frozenset({'original_private_port_event_v1', 'original_service_port_event_v2',
                              'original_retry_port_event_v1', 'original_fetch_port_event_v1',
                              ENTRY_FEATURE_KIND, PARTIAL_EFFECT_KIND, MONITOR_KIND})


def _freeze(value):
    # Strict JSON before the existing 2 MiB canonical byte bound: do not allow
    # json.dumps to coerce native tuples, integer keys or custom mappings.
    stack = [(value, 0, ())]
    count = string_characters = 0
    while stack:
        item, depth, ancestors = stack.pop()
        count += 1
        if count > 200000 or depth > 64:
            raise ValueError('private port JSON node/depth budget exceeded')
        kind = type(item)
        if kind in (dict, list):
            if id(item) in ancestors or len(item) > 200000 - count:
                raise ValueError('private port JSON cycle/node budget exceeded')
            parents = (*ancestors, id(item))
            if kind is dict:
                for key in item:
                    if type(key) is not str:
                        raise ValueError('private port JSON keys must be strings')
                    string_characters += len(key)
                    if string_characters > MAX_FACT_BYTES:
                        raise ValueError('private port JSON string character budget exceeded')
                stack.extend((child, depth + 1, parents) for child in item.values())
            else:
                stack.extend((child, depth + 1, parents) for child in item)
        elif kind is str:
            # Every serialized occurrence counts, including repeated aliases.
            # UTF-8 JSON bytes cannot be fewer than these character lengths;
            # this lower bound avoids oversized serializer allocations without
            # rejecting any value admitted by the final canonical byte check.
            string_characters += len(item)
            if string_characters > MAX_FACT_BYTES:
                raise ValueError('private port JSON string character budget exceeded')
        elif item is None or kind in (bool, int):
            pass
        elif kind is not float or not math.isfinite(item):
            raise ValueError('private port operands must be finite plain JSON')
    try:
        return json.loads(canonical(value))
    except (TypeError, OverflowError, RecursionError, UnicodeError) as error:
        raise ValueError('invalid private port JSON') from error


def _hex(value, length):
    return (type(value) is str and len(value) == length
            and all(char in '0123456789abcdef' for char in value))


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != fields:
        raise ValueError('invalid private port ' + label)


def _generation(rows):
    for row in rows:
        value = row.get('entry_id')
        if value is not None:
            if (type(value) is not str or not 0 < len(value) <= 256 or value != value.strip()
                    or any(ord(char) < 32 or ord(char) == 127 for char in value)):
                raise ValueError('invalid private port generation')
            return value
    return None


def validate_entry_feature_operands(args, kwargs, scope):
    """Only the actual FUTREND pre-entry emitter's original plain operands."""
    keys = {'bot', 'entry_id', 'symbol', 'mode', 'direction', 'features', 'venue_symbol', 'quality_decision'}
    _shape(kwargs, keys, 'entry feature operands')
    if (args != [] or scope['bot'] != 'FUTREND' or scope['market_type'] != 'swap'
            or kwargs['bot'] != 'FUTREND' or kwargs['mode'] != scope['mode']
            or kwargs['mode'] not in ('SIM', 'LIVE') or kwargs['direction'] != 'LONG'
            or type(kwargs['symbol']) is not str or not _BASE.fullmatch(kwargs['symbol'])
            or kwargs['venue_symbol'] != kwargs['symbol'] + '/USDT:USDT'):
        raise ValueError('invalid original entry feature scope')
    generation = _generation([kwargs])
    if generation is None:
        raise ValueError('original entry features require their real generation')
    _shape(kwargs['features'], ENTRY_FEATURE_NAMES, 'entry feature vector')
    for value in kwargs['features'].values():
        if value is not None and type(value) not in (int, float):
            raise ValueError('original entry features must retain finite numbers or unknown')
        if value is not None:
            try:
                finite = math.isfinite(value)
            except (OverflowError, ValueError):
                finite = False
            if not finite:
                raise ValueError('nonfinite original entry feature')
    if type(kwargs['quality_decision']) is not dict or len(canonical(kwargs['quality_decision'])) > 8192:
        raise ValueError('unsupported original entry feature quality metadata')
    return generation


def validate_entry_predecision(value):
    """A measured interval before the native emitter, never a fill timestamp."""
    _shape(value, {'schema_version', 'kind', 'state', 'decision_lower_ms', 'decision_upper_ms',
        'monotonic_before_ns', 'monotonic_after_ns', 'clock_bound_kind',
        'clock_loaded', 'clock_loaded_sha256'}, 'entry predecision')
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != 'native_entry_feature_predecision_v1'
            or value['state'] not in ('known', 'unknown')):
        raise ValueError('invalid original entry predecision version')
    before, after = value['monotonic_before_ns'], value['monotonic_after_ns']
    if not ((before is None and after is None) or
            (type(before) is int and type(after) is int and 0 <= before <= after)):
        raise ValueError('invalid original predecision monotonic interval')
    loaded, fingerprint = value['clock_loaded'], value['clock_loaded_sha256']
    if loaded is None:
        if fingerprint is not None:
            raise ValueError('unbound original predecision clock digest')
    elif (loaded.get('binding_kind') != 'function' or loaded.get('callable_role') != {
            'module': 'core.clock', 'qualname': 'availability_time_interval_ms'}
            or _loaded_manifest(loaded) != fingerprint):
        raise ValueError('original predecision requires its native clock target')
    lower, upper = value['decision_lower_ms'], value['decision_upper_ms']
    if value['state'] == 'known':
        if (type(lower) is not int or type(upper) is not int or not 0 < lower <= upper < 2**63
                or before is None or loaded is None or value['clock_bound_kind'] != 'exchange_rtt_interval_v1'):
            raise ValueError('invalid measured original predecision interval')
    elif lower is not None or upper is not None or value['clock_bound_kind'] is not None:
        raise ValueError('unknown original predecision must stay unavailable')
    return value


def _encoded_operands(service, args, kwargs):
    if type(args) is not list or type(kwargs) is not dict:
        raise ValueError('invalid private port encoded operands')
    if service == 'service.promote_position_generation':
        if (len(args) != 4 or args[0] != {'reference': 'state'} or type(args[0]) is not dict
                or set(kwargs) - {'finalize_entry', 'create_if_absent'}
                or any(type(value) is not bool for value in kwargs.values())):
            raise ValueError('invalid original promotion operands')
        base, row, expected = args[1:]
        if type(row) is not dict or type(expected) is not dict:
            raise ValueError('original promotion rows must be plain JSON objects')
        generation = _generation((expected, row))
    elif service == 'state.add':
        if len(args) != 2 or kwargs:
            raise ValueError('invalid original state-add operands')
        base, row = args
        if type(row) is not dict:
            raise ValueError('original state-add row must be a plain JSON object')
        generation = _generation((row,))
    else:
        raise ValueError('unsupported original private port')
    if type(base) is not str or not _BASE.fullmatch(base):
        raise ValueError('invalid original private port base')
    return generation


def encode_port_operands(owner, service, args, kwargs):
    """Deep-freeze the original operands; only the actual owner's state is a ref."""
    if service in MONITOR_SERVICES:
        return encode_monitor_operands(owner, service, args, kwargs)
    if service not in STATE_PORTS:
        from trading.original_entry_port_contract import encode_entry_port_operands
        return encode_entry_port_operands(owner, service, args, kwargs)
    if type(args) not in (tuple, list) or type(kwargs) is not dict:
        raise ValueError('invalid native private port arguments')
    values = list(args)
    if service == 'service.promote_position_generation':
        try:
            owned_state = owner.state
        except Exception as error:
            raise ValueError('private promotion needs its actual state owner') from error
        if len(values) != 4 or values[0] is not owned_state:
            raise ValueError('private promotion cannot borrow another state reference')
        values[0] = {'reference': 'state'}
    encoded = _freeze({'args': values, 'kwargs': kwargs})
    generation = _encoded_operands(service, encoded['args'], encoded['kwargs'])
    return encoded['args'], encoded['kwargs'], generation


def encode_port_response(service, value, *, kwargs):
    """Encode a known native return without changing the original object."""
    if service in MONITOR_SERVICES:
        packet = {'type': 'value', 'value': _freeze(value)}
        validate_monitor_response(service, packet)
        return packet
    from trading.original_retry_port_contract import RETRY_SERVICES, encode_retry_response
    if service in RETRY_SERVICES:
        return encode_retry_response(value)
    if service in STATE_PORTS:
        if value is None or type(value) is bool:
            return {'type': 'value', 'value': value}
        raise ValueError('private state port must retain bool or None')
    if service in {'service.evaluate_entry_admission', 'service.portfolio_limits_from_config',
                   'service.try_consume_api_call'}:
        from trading.original_service_dto import encode_service_response
        packet = encode_service_response(service, value)
    else:
        packet = {'type': 'value', 'value': value}
    _validate_entry_response(service, _freeze(packet), kwargs)
    return packet


def _validate_entry_response(service, packet, kwargs):
    if service in {'service.evaluate_entry_admission', 'service.portfolio_limits_from_config',
                   'service.try_consume_api_call'}:
        from trading.original_service_dto import validate_service_response_packet
        validate_service_response_packet(service, packet, kwargs=kwargs)
        return
    _shape(packet, {'type', 'value'}, 'entry return')
    if packet['type'] != 'value':
        raise ValueError('invalid native entry-port value packet')
    value = packet['value']
    if service == 'service.safe_fetch_balance_usdt':
        if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value < 0):
            raise ValueError('native free balance must be nonnegative finite or unknown')
    elif service == 'service.record_api_error':
        if value is not None:
            raise ValueError('native API error bookkeeping must return None')
    elif service in {'service.entry_recovery_allows_live_open', 'service.is_claimed_by_other',
                     'service.is_blacklisted', 'service.claim_symbol_for_entry'}:
        if type(value) is not bool:
            raise ValueError('native entry guard must return bool')
    else:
        raise ValueError('unsupported native entry response service')


def validate_port_event(value):
    """Validate one bounded event, without inventing pairing or persistence proof."""
    if type(value) is dict and value.get('kind')=='original_futrend_monitor_row_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_monitor_row_graph_event
        return validate_monitor_row_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_startup_graph_event_v1':
        from trading.original_startup_capture import validate_startup_graph_event
        return validate_startup_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_open_funding_graph_event_v1':
        from trading.original_open_funding_graph_contract import validate_open_funding_graph_event
        return validate_open_funding_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_native_closed_cash_maintenance_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_native_closed_cash_graph_event
        return validate_native_closed_cash_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_closed_cash_maintenance_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_closed_cash_graph_event
        return validate_closed_cash_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_current_cash_stream_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_current_cash_stream_graph_event
        return validate_current_cash_stream_graph_event(value)
    if type(value) is dict and value.get('kind')=='original_futrend_cash_maintenance_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_cash_graph_event
        return validate_cash_graph_event(value)
    if type(value) is dict and value.get('kind') in (
            'original_futrend_physical_partial_graph_event_v1',
            'original_futrend_physical_partial_recovery_graph_event_v1',
            'original_futrend_physical_offline_graph_event_v1'):
        from trading.original_recovery_graph_contract import validate_physical_graph_event
        return validate_physical_graph_event(value)
    if type(value) is dict and value.get('kind') == 'original_recovery_graph_event_v1':
        from trading.original_recovery_graph_contract import validate_recovery_graph_event
        return validate_recovery_graph_event(value)
    if type(value) is dict and value.get('kind') == 'original_close_graph_event_v1':
        from trading.original_close_graph_contract import validate_close_graph_event
        return validate_close_graph_event(value)
    value = _freeze(value)
    retry = (type(value) is dict and type(value.get('schema_version')) is int
             and value['schema_version'] == 3 and value.get('kind') == 'original_retry_port_event_v1')
    fetch = (type(value) is dict and type(value.get('schema_version')) is int
             and value['schema_version'] == 4 and value.get('kind') == 'original_fetch_port_event_v1')
    monitor = (type(value) is dict and type(value.get('schema_version')) is int
               and value['schema_version'] == 9 and value.get('kind') == MONITOR_KIND)
    feature = (type(value) is dict and type(value.get('schema_version')) is int
               and value['schema_version'] == 7 and value.get('kind') == ENTRY_FEATURE_KIND)
    partial = (type(value) is dict and type(value.get('schema_version')) is int
               and value['schema_version'] == 8 and value.get('kind') == PARTIAL_EFFECT_KIND)
    extra = ({'retry', 'retry_attempt_records', 'retry_attempt_count'} if retry else
             {'fetch_invocation', 'fetch_records'} if fetch else {'predecision'} if feature else
             {'partial_invocation'} if partial else {'monitor_invocation'} if monitor else set())
    _shape(value, _FIELDS | extra, 'event shape')
    entry = (type(value['schema_version']) is int and value['schema_version'] == 2
             and value['kind'] == 'original_service_port_event_v2')
    if (type(value['schema_version']) is not int
            or not (retry or fetch or entry or feature or partial or monitor or (value['schema_version'] == 1 and value['kind'] == 'original_private_port_event_v1'))
            or value['phase'] not in ('request', 'completion')
            or value['order_domain'] != 'per_native_invocation_port_ordinal_v1'
            or any(value[name] is not False for name in _FALSE_FIELDS)):
        raise ValueError('invalid private port event contract')
    for name in ('record_id', 'request_event_id', 'producer_id', 'process_id', 'invocation_id'):
        if not _hex(value[name], 32):
            raise ValueError('invalid private port event identity')
    for name in ('invocation_sha256', 'target_loaded_sha256'):
        if not _hex(value[name], 64):
            raise ValueError('invalid private port event digest')
    parent = value['parent_request_sha256']
    if parent is not None and not _hex(parent, 64):
        raise ValueError('invalid private port parent digest')
    try:
        if retry and type(value['retry']) is dict and value['retry'].get('role') == 'operation':
            from trading.original_retry_callback_identity import validate_callback_manifest
            loaded_sha256 = digest(validate_callback_manifest(value['target_loaded']))
        else:
            loaded_sha256 = _loaded_manifest(value['target_loaded'])
    except (TypeError, KeyError) as error:
        raise ValueError('invalid private port loaded manifest') from error
    if loaded_sha256 != value['target_loaded_sha256']:
        raise ValueError('private port loaded target digest mismatch')
    if type(value['scope']) is not dict:
        raise ValueError('invalid private port scope')
    try:
        context = OperationContext('validation', 'validation', '0' * 64, '0' * 64,
                                   value['scope'], None, ReceiptQueue(max_items=1))
    except (TypeError, KeyError) as error:
        raise ValueError('invalid private port scope fields') from error
    if dict(context.scope) != value['scope']:
        raise ValueError('invalid private port scope normalization')
    if (entry or retry or fetch or feature or partial) and (value['scope']['bot'] != 'FUTREND' or value['scope']['market_type'] != 'swap'):
        raise ValueError('native entry ports require the explicit FUTREND swap scope')
    request = value['request']
    if type(request) is not dict:
        raise ValueError('invalid private port request')
    if monitor:
        binding = value['monitor_invocation']
        generation = validate_monitor_operands(request.get('service'), request.get('args'), request.get('kwargs'), binding)
        if (value['scope']['bot'] != 'FUTREND' or value['scope']['mode'] != 'LIVE'
                or binding['scope'] != value['scope'] or binding['invocation_id'] != value['invocation_id']
                or binding['capture_process_id'] != value['process_id']
                or digest(binding) != value['invocation_sha256']):
            raise ValueError('monitor event leaves original invocation')
        validate_monitor_target(request['service'], value['target_loaded'])
        root = request['service'] in ('host.monitor_killswitch', 'host.monitor_funding')
        if root:
            if (parent is not None or request.get('ordinal') != 1
                    or binding['caller_loaded_sha256'] != value['target_loaded_sha256']):
                raise ValueError('monitor root is not its actual original target')
        elif parent is None:
            raise ValueError('monitor port lacks original root parent')
    elif partial:
        from trading.original_partial_effect_contract import (validate_partial_effect_operands,
            validate_partial_effect_target, validate_partial_effect_invocation)
        generation = validate_partial_effect_operands(request.get('service'), request.get('args'), request.get('kwargs'))
        validate_partial_effect_target(request['service'], value['target_loaded'])
        validate_partial_effect_invocation(value['partial_invocation'], value)
    elif feature:
        generation = validate_entry_feature_operands(request.get('args'), request.get('kwargs'), value['scope'])
        validate_entry_predecision(value['predecision'])
        if (request.get('service') != ENTRY_FEATURE_SERVICE or value['target_loaded']['binding_kind'] != 'function'
                or value['target_loaded']['callable_role'] != {'module': 'trading.expectancy_telemetry', 'qualname': 'emit_expectancy_candidate'}):
            raise ValueError('original entry feature target differs from its native emitter')
    elif fetch:
        from trading.original_fetch_port_contract import validate_fetch_operands
        binding = value['fetch_invocation']
        fields = {'invocation_id', 'parent_invocation_id', 'parent_invocation_sha256',
            'caller_kind', 'caller_facts', 'caller_loaded_sha256', 'scope', 'symbols',
            'capture_process_id', 'binding_kind', 'roster_mode'}
        _shape(binding, fields, 'fetch invocation')
        if (binding['invocation_id'] != value['invocation_id']
                or binding['capture_process_id'] != value['process_id']
                or binding['scope'] != value['scope']
                or binding['binding_kind'] != 'native_persistence_invocation_v2'
                or binding['roster_mode'] != 'actual_operands'
                or digest(binding) != value['invocation_sha256']
                or not _hex(binding['caller_loaded_sha256'], 64)):
            raise ValueError('original fetch invocation binding differs')
        pid, psha = binding['parent_invocation_id'], binding['parent_invocation_sha256']
        if not ((pid is None and psha is None) or (_hex(pid, 32) and _hex(psha, 64))):
            raise ValueError('invalid original fetch parent invocation')
        generation = validate_fetch_operands(request.get('service'), request.get('args'),
                                              request.get('kwargs'), binding)
        service = request['service']
        function_roles = {
            'host.fetch_closes': ('trading.futrend_flow_helpers', 'fetch_futrend_closes'),
            'service.try_consume_api_call': ('bot_utils.api_budget', 'try_consume_api_call'),
            'service.record_api_error': ('bot_utils.api_budget', 'record_api_error'),
            'service.now_ms': ('core.clock', 'now_ms'),
        }
        if service in function_roles:
            module, name = function_roles[service]
            if (value['target_loaded']['binding_kind'] != 'function'
                    or value['target_loaded']['callable_role'] != {'module': module, 'qualname': name}):
                raise ValueError('original fetch function target role differs')
        elif value['target_loaded']['binding_kind'] != 'bound_method':
            raise ValueError('original fetch leaf needs its original owner-bound method')
        if request.get('service') == 'host.fetch_closes':
            if (parent is not None or request.get('ordinal') != 1
                    or binding['caller_loaded_sha256'] != value['target_loaded_sha256']
                    or value['target_loaded']['callable_role'] != {
                        'module': 'trading.futrend_flow_helpers', 'qualname': 'fetch_futrend_closes'}):
                raise ValueError('original fetch root differs from canonical helper')
        elif parent is None:
            raise ValueError('original fetch leaf needs its native parent')
    elif retry:
        from trading.original_retry_port_contract import validate_retry_operands, retry_context
        generation = validate_retry_operands(request.get('service'), request.get('args'),
                                              request.get('kwargs'), value['retry'])
        if value['retry']['role'] == 'operation' and parent is None:
            raise ValueError('native callback requires its original retry parent')
        if (value['retry']['role'] == 'boundary'
                and value['target_loaded']['callable_role'] != {
                    'module': 'bot_utils.network_retry', 'qualname': 'with_network_retry'}):
            raise ValueError('native retry target role differs')
    elif entry:
        from trading.original_entry_port_contract import validate_entry_port_operands
        generation = validate_entry_port_operands(request.get('service'), request.get('args'), request.get('kwargs'))
        if (request['service'] == 'service.claim_symbol_for_entry'
                and request['kwargs']['mode'] != value['scope']['mode']):
            raise ValueError('native entry claim mode contradicts its event scope')
    else:
        generation = _encoded_operands(request.get('service'), request.get('args'), request.get('kwargs'))
    ordinal = request.get('ordinal')
    if type(ordinal) is not int or not 1 <= ordinal <= 5000:
        raise ValueError('invalid private port ordinal')
    expected = build_request(service=request['service'], args=request['args'], kwargs=request['kwargs'],
        decision_event_id=value['invocation_id'], ordinal=ordinal,
        decision_sha256=value['invocation_sha256'],
        context_sha256=(retry_context(value['invocation_sha256'], parent,
            value['target_loaded_sha256'], value['retry']) if retry else
            digest({'invocation_sha256': value['invocation_sha256'],
            'parent_request_sha256': parent, 'target_loaded_sha256': value['target_loaded_sha256'],
            **({'predecision_sha256': digest(value['predecision'])} if feature else {})})),
        continuation_sha256=value['invocation_sha256'], process_id=value['process_id'],
        state_generation=generation)
    if canonical(request) != canonical(expected):
        raise ValueError('private port request differs from its frozen event binding')
    observation = value['observation']
    _shape(observation, {'monotonic_ns', 'upper_ms', 'clock_bound_kind'}, 'observation')
    monotonic, upper = observation['monotonic_ns'], observation['upper_ms']
    if monotonic is not None and (type(monotonic) is not int or monotonic < 0):
        raise ValueError('invalid private port monotonic observation')
    if upper is None:
        if observation['clock_bound_kind'] is not None:
            raise ValueError('private port has no observed clock bound')
    elif (type(upper) is not int or not 0 < upper < 2**63 or monotonic is None
            or observation['clock_bound_kind'] != CLOCK_KIND):
        raise ValueError('invalid private port availability observation')
    leaves = value['leaf_records']
    failures = value['leaf_capture_failures']
    if type(failures) is not int or not 0 <= failures <= 5000:
        raise ValueError('invalid private port leaf capture-failure count')
    if type(leaves) is not list or len(leaves) > 5000:
        raise ValueError('private port leaf-record budget exceeded')
    identities = set()
    for leaf in leaves:
        _shape(leaf, {'record_id', 'record_sha256', 'queued'}, 'leaf record')
        if (not _hex(leaf['record_id'], 32) or not _hex(leaf['record_sha256'], 64)
                or type(leaf['queued']) is not bool or leaf['record_id'] in identities):
            raise ValueError('invalid or duplicate private port leaf record')
        identities.add(leaf['record_id'])
    if value['phase'] == 'request':
        if (value['record_id'] != value['request_event_id'] or value['outcome'] is not None
                or leaves or failures != 0):
            raise ValueError('private request event cannot assert a completion')
    else:
        if value['record_id'] == value['request_event_id']:
            raise ValueError('private completion needs its separate immutable record identity')
        outcome = value['outcome']
        _shape(outcome, {'status', 'response'}, 'completion')
        response = outcome['response']
        if retry or (fetch and outcome['status'] != 'returned'):
            from trading.original_retry_port_contract import validate_retry_outcome
            validate_retry_outcome(outcome)
        elif outcome['status'] == 'returned':
            if monitor:
                validate_monitor_response(request['service'], response)
            elif partial:
                _shape(response, {'type', 'value'}, 'native partial effect return')
                if response['type'] != 'value' or (response['value'] is not None and type(response['value']) is not bool):
                    raise ValueError('original partial effect must retain boolean or None')
            elif feature:
                _shape(response, {'type', 'value'}, 'native feature return')
                if response['type'] != 'value' or type(response['value']) is not bool:
                    raise ValueError('original feature emitter must retain its native boolean return')
            elif fetch:
                from trading.original_fetch_port_contract import validate_fetch_response
                validate_fetch_response(request['service'], response)
            elif entry:
                _validate_entry_response(request['service'], response, request['kwargs'])
            else:
                _shape(response, {'type', 'value'}, 'native return')
                if response['type'] != 'value' or (response['value'] is not None
                                                   and type(response['value']) is not bool):
                    raise ValueError('private state port must retain bool or None')
        elif outcome['status'] == 'raised':
            _shape(response, {'type', 'error'}, 'native error')
            if (response['type'] != 'error' or type(response['error']) is not str
                    or response['error'] not in _ERRORS):
                raise ValueError('unsupported private state-port error family')
        elif outcome['status'] not in ('unsupported_return', 'unsupported_error') or response is not None:
            raise ValueError('invalid private state-port outcome')
    if retry:
        from trading.original_retry_port_contract import validate_attempt_records
        validate_attempt_records(value)
    if fetch:
        from trading.original_fetch_port_contract import validate_fetch_records
        validate_fetch_records(value)
    return value


# These are observations of existing calls, never new business services.
MONITOR_SERVICES = frozenset((
    'host.monitor_killswitch', 'host.monitor_funding',
    'service.persist_monitor_funding_schedule', 'service.wake_monitor_cash_maintenance',
    'source.monitor_risk_day', 'host.monitor_killswitch_price', 'config.monitor_get',
    'service.monitor_opened_today', 'service.monitor_pause_today', 'source.monitor_btc_change',
    'safe_mode.monitor_is_active', 'safe_mode.monitor_trigger',
    'state.monitor_get_all', 'host.monitor_emergency_close'))


def validate_monitor_facts(kind, facts):
    _shape(facts, {'trades', 'now_wall', 'now_monotonic', 'previous_killswitch_monotonic'}, 'monitor facts')
    if len(canonical(facts)) > 64 * 1024:
        raise ValueError('bounded monitor header byte budget exceeded')
    trades = facts['trades']
    if (type(trades) is not dict or len(trades) > 32
            or any(type(base) is not str or not _BASE.fullmatch(base)
                   or type(row) is not dict for base, row in trades.items())):
        raise ValueError('bounded original monitor portfolio required')
    for key in ('now_wall', 'now_monotonic'):
        value = facts[key]
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError('original monitor clock sample required')
    previous = facts['previous_killswitch_monotonic']
    if previous is not None and (type(previous) not in (int, float) or not math.isfinite(previous)):
        raise ValueError('original monitor retry/cadence sample required')
    if (kind == 'private_monitor_killswitch' and previous is not None
            and facts['now_monotonic'] - previous < 60.0):
        raise ValueError('monitor killswitch was not due')
    if kind == 'private_monitor_funding' and not trades:
        raise ValueError('monitor funding requires original nonempty trades')


def validate_monitor_operands(service, args, kwargs, invocation):
    fields = {'invocation_id', 'parent_invocation_id', 'parent_invocation_sha256', 'caller_kind',
        'caller_facts', 'caller_loaded_sha256', 'scope', 'symbols', 'capture_process_id',
        'binding_kind', 'roster_mode'}
    _shape(invocation, fields, 'monitor invocation')
    kind, facts = invocation['caller_kind'], invocation['caller_facts']
    if (kind not in ('private_monitor_killswitch', 'private_monitor_funding')
            or invocation['binding_kind'] != 'native_persistence_invocation_v2'
            or invocation['roster_mode'] != 'actual_operands'
            or not _hex(invocation['invocation_id'], 32)
            or not _hex(invocation['capture_process_id'], 32)
            or not _hex(invocation['caller_loaded_sha256'], 64)):
        raise ValueError('original adaptive monitor invocation required')
    if invocation['parent_invocation_id'] is not None or invocation['parent_invocation_sha256'] is not None:
        raise ValueError('monitor must originate at its actual thread root')
    validate_monitor_facts(kind, facts)
    if invocation['symbols'] != sorted(base+'/USDT:USDT' for base in facts['trades']):
        raise ValueError('monitor roster differs from original operands')
    if service not in MONITOR_SERVICES or type(args) is not list or type(kwargs) is not dict:
        raise ValueError('unsupported monitor service operands')
    if service in ('host.monitor_killswitch', 'host.monitor_funding'):
        expected = ([facts['trades']] if service == 'host.monitor_killswitch'
                    else [facts['trades'], facts['now_wall']])
        expected_kind = 'private_monitor_killswitch' if service == 'host.monitor_killswitch' else 'private_monitor_funding'
        if kind != expected_kind or kwargs or canonical(args) != canonical(expected):
            raise ValueError('monitor root operands differ from original loop')
    elif service == 'service.persist_monitor_funding_schedule':
        if (kind != 'private_monitor_funding' or len(args) != 4 or kwargs
                or args[0] != {'reference': 'state'} or type(args[1]) is not str
                or args[1] not in facts['trades'] or canonical(args[2]) != canonical(facts['trades'][args[1]])
                or type(args[3]) not in (int,float) or not math.isfinite(args[3])):
            raise ValueError('monitor schedule is not its actual generation CAS')
        return _generation((args[2],))
    elif service in ('service.wake_monitor_cash_maintenance', 'source.monitor_risk_day'):
        if (args != [{'reference': 'host'}] or kwargs
                or (service.startswith('service.wake') and kind != 'private_monitor_funding')
                or (service.startswith('source.monitor') and kind != 'private_monitor_killswitch')):
            raise ValueError('monitor original host reference differs')
    elif kind != 'private_monitor_killswitch':
        raise ValueError('killswitch input cannot borrow funding invocation')
    elif service == 'host.monitor_killswitch_price':
        if (kwargs or len(args) != 3 or type(args[0]) is not str or args[0] not in facts['trades']
                or canonical(args[1]) != canonical(facts['trades'][args[0]])
                or type(args[2]) not in (int,float) or not math.isfinite(args[2])):
            raise ValueError('monitor price subject differs')
        return _generation((args[1],))
    elif service == 'config.monitor_get':
        if (kwargs or len(args) != 2 or type(args[0]) is not str or args[0] not in
                ('LEVERAGE','MAX_DAILY_LOSS','MAX_DAILY_LOSS_HARD_MULT','FUT_FLATTEN_BTC_CRASH_PCT')):
            raise ValueError('monitor config leaves closed safety keyset')
    elif service in ('safe_mode.monitor_is_active','state.monitor_get_all'):
        if args or kwargs:
            raise ValueError('monitor zero-argument state read differs')
    elif service == 'service.monitor_opened_today':
        if kwargs or len(args) != 1:
            raise ValueError('monitor calendar operand differs')
    elif service == 'service.monitor_pause_today':
        if (len(args) != 2 or args[0] != 'FUTREND' or kwargs != {'mode_is_sim': False}
                or type(args[1]) is not str or not 0 < len(args[1]) <= 1024):
            raise ValueError('monitor daily pause leaves scope')
    elif service == 'source.monitor_btc_change':
        if args != [{'reference': 'exchange'}] or kwargs != {'hours':4,'closed_only':True}:
            raise ValueError('monitor BTC request differs')
    elif service == 'safe_mode.monitor_trigger':
        if kwargs or len(args) != 1 or type(args[0]) is not str or not 0 < len(args[0]) <= 1024:
            raise ValueError('monitor safe-mode reason exceeds bound')
    elif service == 'host.monitor_emergency_close':
        if (args or set(kwargs) != {'reason'} or type(kwargs['reason']) is not str
                or not 0 < len(kwargs['reason']) <= 1024):
            raise ValueError('monitor flatten request differs')
    return None


def encode_monitor_operands(owner, service, args, kwargs):
    from trading.original_persistence_receipts import _RUNTIME
    invocation = _RUNTIME.get()
    if invocation is None or invocation.recorder.owner is not owner:
        raise ValueError('monitor original owner required')
    values = list(args)
    if service == 'service.persist_monitor_funding_schedule':
        if not values or values[0] is not owner.state:
            raise ValueError('monitor CAS cannot borrow another State')
        values[0] = {'reference':'state'}
    elif service in ('service.wake_monitor_cash_maintenance','source.monitor_risk_day'):
        if len(values) != 1 or values[0] is not owner:
            raise ValueError('monitor host operand differs')
        values[0] = {'reference':'host'}
    elif service == 'source.monitor_btc_change':
        if not values or values[0] is not owner.ex:
            raise ValueError('monitor BTC exchange differs')
        values[0] = {'reference':'exchange'}
    frozen = _freeze(dict(args=values,kwargs=kwargs))
    generation = validate_monitor_operands(service,frozen['args'],frozen['kwargs'],json.loads(invocation.payload))
    return frozen['args'],frozen['kwargs'],generation


def validate_monitor_target(service, manifest):
    roles = {
        'host.monitor_killswitch':('core.futures_bot_exits','FuturesExitsMixin._check_killswitch'),
        'host.monitor_funding':('core.futures_bot_exits','FuturesExitsMixin._maybe_persist_funding_for_all'),
        'service.persist_monitor_funding_schedule':('core.futures_bot_exits','_persist_futures_funding_schedule'),
        'service.wake_monitor_cash_maintenance':('trading.futrend_close_policy','wake_futrend_cash_maintenance'),
        'source.monitor_risk_day':('trading.futrend_risk_day_v4','read_actual_futrend_risk_day'),
        'host.monitor_killswitch_price':('core.futures_bot_exits','FuturesExitsMixin._killswitch_price'),
        'service.monitor_opened_today':('core.database','opened_today_local'),
        'service.monitor_pause_today':('core.database','pause_bot_today'),
        'source.monitor_btc_change':('trading.market_filters','get_btc_change'),
        'config.monitor_get':('core.futures_bot','FuturesBot.C'),
        'safe_mode.monitor_is_active':('bot_utils.circuit_breaker','SafeMode.is_active'),
        'safe_mode.monitor_trigger':('bot_utils.circuit_breaker','SafeMode.trigger'),
        'state.monitor_get_all':('bot_utils.trade_state','TradeState.get_all'),
        'host.monitor_emergency_close':('core.futures_bot','FuturesBot._emergency_close_all')}
    module,name=roles[service]
    if manifest['callable_role'] != {'module':module,'qualname':name}:
        raise ValueError('monitor target is not its original role')


def validate_monitor_response(service, packet):
    _shape(packet,{'type','value'},'monitor return')
    if packet['type'] != 'value':
        raise ValueError('original monitor return packet required')
    value=packet['value']
    if service in ('host.monitor_killswitch','service.persist_monitor_funding_schedule',
                   'safe_mode.monitor_is_active','service.monitor_opened_today'):
        if type(value) is not bool:raise ValueError('original monitor Boolean return required')
    elif service in ('host.monitor_funding','service.wake_monitor_cash_maintenance',
                    'safe_mode.monitor_trigger'):
        if value is not None:raise ValueError('original monitor void return required')
    elif service == 'host.monitor_emergency_close':
        # The original helper returns this summary even for an empty State.
        # This is a capture capacity limit, never a cap on actual flattening.
        _shape(value,{'closed_count','failed_count','failed'},'monitor emergency summary')
        if (type(value['closed_count']) is not int or not 0<=value['closed_count']<=32
                or type(value['failed_count']) is not int or not 0<=value['failed_count']<=32
                or value['closed_count']+value['failed_count']>32
                or type(value['failed']) is not list or len(value['failed'])!=value['failed_count']
                or any(type(detail) is not str or not 0<len(detail)<=512
                    or not detail.isprintable() for detail in value['failed'])):
            raise ValueError('bounded original monitor emergency summary required')
    elif service == 'source.monitor_risk_day':
        if type(value) is not dict or type(value.get('qualified')) is not bool:
            raise ValueError('original risk DAY result required')
        if not value['qualified'] and value.get('total_profit') is not None:
            raise ValueError('unqualified monitor risk remains unknown')
    elif service == 'state.monitor_get_all':
        if type(value) is not dict or len(value)>32:
            raise ValueError('bounded monitor post-flatten State required')
    elif service in ('host.monitor_killswitch_price','source.monitor_btc_change'):
        if type(value) not in (int,float) or not math.isfinite(value):
            raise ValueError('finite original monitor market value required')
    elif service == 'service.monitor_pause_today':
        if value is not None and type(value) is not bool:
            raise ValueError('original daily pause return differs')
    _freeze(packet)
    return packet
