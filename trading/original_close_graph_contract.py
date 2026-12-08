"""Closed native Close graph grammar; no execution or authority grants.

Documents retain pool identities rather than replacing mutations with return
packets. Missing observations are local graph loss, never a capture-day veto.
"""
from __future__ import annotations

import re
import math

from trading.futrend_io_contract import build_request
from trading.original_document_graph import validate_document_snapshot
from trading.original_persistence_receipts import CLOCK_KIND, canonical, digest, _token
from trading.original_runtime_capture import _loaded_manifest

CLOSE_GRAPH_SCHEMA = 5
CLOSE_GRAPH_KIND = 'original_close_graph_event_v1'
ROOT_SERVICE = 'host.close_position'
SERVICE_ATTRIBUTES = frozenset('''
TELEGRAM_CHAT_ID TELEGRAM_TOKEN _defer_offline_accounting_retry _defer_verified_flat_close
_futures_full_exit_clear_fields _has_futures_partial_exit_intent _offline_accounting_retry_due
_recover_or_submit_futures_full_exit _resolve_fill_price _verify_full_exit_coverage
allocate_private_funding_remaining cleanup_accounted_close_state close_lock exit_cooldown_fields
fetch_or_estimate_funding fetch_realized_funding finite_float_or_none freeze_funding_close_time
futures_contract_size_or_none is_no_position_error live_close_funding_evidence log_event log_struct
math_calc_unrealized_pnl math_price_move_pct order_id_text_or_none pending_close_values
position_contract_size remove_futures_state remove_with_restore_fields replay_exit_cooldown
safe_amount_to_precision safe_float safe_proportional_fee safe_remaining_funding
same_position_generation save_trade_db send_telegram sim_fragment_funding taker_fee_rate
update_many_if_current utc_time_str validated_close_accounting_mode_or_none verify_position_closed
resolve_position_cash_fragment read_position_cash_bookings frozen_position_cash_fragment
try_consume_api_call record_api_error _find_order_by_client_id
'''.split())
EXCHANGE_SERVICES = frozenset('exchange.' + name for name in '''
market amount_to_precision create_order fetch_order fetch_positions fetch_funding_history
fetch_funding_payments fetch_funding_rate fetch_funding_interval fetch_open_orders fetch_orders fetch_closed_orders fetch_canceled_orders
fetch_my_trades fetch_ticker contractPrivateGetOrderExternalSymbolExternalOid
request_position_funding request_position_activity request_protective_positions
mexc_close_position_mode mexc_close_market_order
'''.split())
MEXC_CLOSE_SERVICES = frozenset({'exchange.mexc_close_position_mode', 'exchange.mexc_close_market_order'})
PHYSICAL_STATE_SERVICES = frozenset({
    'state.physical_initialize', 'state.physical_reporting',
    'state.physical_observation', 'state.physical_checkpoint', 'state.physical_zero_terminal'})
PROTECTIVE_ORDER_CLOCKS = frozenset({

    'clock.protective_before_submit', 'clock.protective_preflight_failed',

    'clock.protective_before_budget', 'clock.protective_budget_failed', 'clock.protective_budget_denied',

    'clock.protective_resolve_failed', 'clock.protective_method_resolved',

})

PROTECTIVE_CLOSE_CLOCKS = PROTECTIVE_ORDER_CLOCKS | {'clock.protective_close_monotonic'}

CLOSE_GRAPH_SERVICES = frozenset({*PHYSICAL_STATE_SERVICES, ROOT_SERVICE, 'host._close_inner', 'policy.close_inner',
    'host.C', 'host._log_error', 'host._maybe_blacklist_bad_symbol', 'state.get',
    'context.factory', 'context.enter', 'context.exit', 'resolve.host.state', 'resolve.host.ex',
    'source.uuid4', 'source.public_funding_interval_response',
    'source.bitget_public_funding_rate_response',
    'clock.availability_time_interval_ms', 'clock.monotonic_ns', *PROTECTIVE_CLOSE_CLOCKS,

    *EXCHANGE_SERVICES,
    *('service.' + name for name in SERVICE_ATTRIBUTES),
    *('resolve.service.' + name for name in SERVICE_ATTRIBUTES)})
CONTEXT_ROLES = frozenset({'core.symbol_locks.close_lock',
    'bot_utils.trade_state.registry_order_guard',
    'bot_utils.trade_state.TradeState.registry_order_guard'})
ERROR_TAGS = frozenset('''RuntimeError ValueError TypeError KeyError AttributeError
TransportError TimeoutError ConnectionError RetryForbiddenError RateLimitExceeded
DDoSProtection NetworkError RequestTimeout ExchangeError InvalidOrder InsufficientFunds
KeyboardInterrupt SystemExit'''.split())
FALSE_FIELDS = ('full_private_io_coverage_verified', 'source_authority_verified',
                'account_truth_verified', 'original_first_ack_verified')
FIELDS = set('''schema_version kind phase record_id request_event_id producer_id process_id
scope invocation_id invocation_sha256 parent_request_sha256 order_domain request target_loaded
target_loaded_sha256 observation outcome leaf_records leaf_capture_failures
full_private_io_coverage_verified source_authority_verified account_truth_verified original_first_ack_verified
close_invocation graph_role context document_before document_before_sha256 document_after
document_after_sha256 close_records graph_capture_failures receiver'''.split())
MAX_GRAPH_RECORDS = 10000
_SYMBOL = re.compile(r'[A-Z0-9]{1,24}/USDT:USDT\Z')
_NOTIFICATION_TEXT_SLOTS = {'service.log_event': 0, 'service.send_telegram': 2,
                            'host._log_error': 0}


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('invalid original close ' + label)


def _hex(value, size):
    return (type(value) is str and len(value) == size
            and all(char in '0123456789abcdef' for char in value))


def _same(a, b):
    return canonical(a) == canonical(b)


def _scope(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(value) is dict and 'scope_version' in value:
        (_native_type, _native_len, _native_any, _native_zip, _native_error,
         _native_getattr, _native_str, _native_bool, _native_entries,
         _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
        for _native_name, _native_value in _native_entries:
            if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                    or _native_builtin_namespace.get(_native_name) is not _native_value):
                raise _native_error('actual credential caller scalar dispatch changed')
        _gateway, _gateway_code, _gateway_globals, _gateway_cells = _CREDENTIAL_SOURCE_LIFECYCLE
        if (_native_type(_gateway) is not _native_function_type or _gateway.__code__ is not _gateway_code
                or _gateway.__globals__ is not _gateway_globals or _gateway.__defaults__ is not None
                or _gateway.__kwdefaults__ is not None or _gateway.__closure__ is None
                or _native_len(_gateway.__closure__) != _native_len(_gateway_cells)
                or _native_any(cell.cell_contents is not expected for cell, expected in _native_zip(_gateway.__closure__, _gateway_cells))):
            raise _native_error('owned credential lifecycle gateway changed')
        _credential_functions = _gateway()
        validate_credential_capture_scope = _credential_functions['validate_credential_capture_scope']
        validate_credential_capture_scope(value)
        return
    _shape(value, ('bot', 'mode', 'venue', 'market_type', 'account_scope'), 'scope')
    if (value['bot'] != 'FUTREND' or value['mode'] not in ('SIM', 'LIVE')
            or value['market_type'] != 'swap'):
        raise ValueError('original close requires the actual FUTREND swap scope')
    _token(value['venue'])
    _token(value['account_scope'], nullable=True)
    if value['venue'] != value['venue'].lower():
        raise ValueError('original close venue must be canonical')


def _invocation(value, event, *, family=None):
    caller_kind = 'private_close' if family is None else family['caller_kind']
    fields = set('''invocation_id parent_invocation_id parent_invocation_sha256 caller_kind
caller_facts caller_loaded_sha256 scope symbols capture_process_id binding_kind'''.split())
    adaptive = value.get('binding_kind') == 'native_persistence_invocation_v2' if type(value) is dict else False
    _shape(value, fields | ({'roster_mode'} if adaptive else set()), 'invocation')
    if (value['binding_kind'] not in ('native_persistence_invocation_v1', 'native_persistence_invocation_v2')
            or adaptive and value['roster_mode'] != 'actual_operands'
            or value['invocation_id'] != event['invocation_id']
            or value['capture_process_id'] != event['process_id']
            or not _same(value['scope'], event['scope'])
            or value['caller_kind'] != caller_kind
            or not _hex(value['caller_loaded_sha256'], 64)
            or digest(value) != event['invocation_sha256']):
        raise ValueError('original close invocation binding differs')
    parent, parent_sha = value['parent_invocation_id'], value['parent_invocation_sha256']
    if not ((parent is None and parent_sha is None) or (_hex(parent, 32) and _hex(parent_sha, 64))):
        raise ValueError('invalid original close parent invocation')
    facts = value['caller_facts']
    _shape(facts, ('symbol', 'row', 'reason') if family is None else family['facts'], 'caller facts')
    if family is not None and family.get('startup_layout') is True:
        if (value['symbols'] != [] or not adaptive
                or facts['telemetry_phase'] not in ('startup','reconcile')):
            raise ValueError('original startup invocation phase or caller roster differs')
        return
    if family is not None and family.get('closed_cash_layout') is True:
        _closed_cash_invocation_facts(facts,event,native=family.get('native_closed_layout') is True)
    elif (type(facts['symbol']) is not str or not _SYMBOL.fullmatch(facts['symbol'])
            or type(facts['row']) is not dict or facts['row'].get('position_type') not in ('LONG', 'SHORT')
            or family is None and (type(facts['reason']) is not str or not 1 <= len(facts['reason']) <= 1024)):
        raise ValueError('invalid original close caller operands')
    symbols = value['symbols']
    if (type(symbols) is not list or not 1 <= len(symbols) <= 32
            or any(type(symbol) is not str or not _SYMBOL.fullmatch(symbol) for symbol in symbols)
            or len(set(symbols)) != len(symbols) or facts['symbol'] not in symbols
            or adaptive and symbols != [facts['symbol']]):
        raise ValueError('original close symbol roster differs')


def _python(value):
    _shape(value, ('implementation', 'cache_tag', 'version', 'implementation_version'), 'python identity')
    for name in ('implementation', 'cache_tag'):
        text = value[name]
        if name == 'cache_tag' and text is None:
            continue
        if type(text) is not str or not 1 <= len(text) <= 128:
            raise ValueError('invalid context Python identity')
    for name in ('version', 'implementation_version'):
        parts = value[name]
        if (type(parts) is not list or len(parts) != 5
                or any(type(parts[i]) is not int or not 0 <= parts[i] <= 100000 for i in (0, 1, 2, 4))
                or parts[3] not in ('alpha', 'beta', 'candidate', 'final')):
            raise ValueError('invalid context Python version')


def validate_context_factory_manifest(value):
    """Validate the dedicated closed closure metadata, never generic unwrapping."""
    _shape(value, ('schema_version', 'kind', 'role', 'binding_kind', 'python', 'helper',
        'generator', 'closure', 'global_dependencies_verified', 'owner_state_verified',
        'source_authority_verified'), 'context factory manifest')
    if (type(value['schema_version']) is not int or value['schema_version'] != 1
            or value['kind'] != 'native_generator_context_factory_v1'
            or type(value['role']) is not str or value['role'] not in CONTEXT_ROLES
            or value['binding_kind'] != ('bound_method' if value['role'].endswith('TradeState.registry_order_guard') else 'function')
            or value['closure'] != ['native_generator_function']
            or any(value[key] is not False for key in ('global_dependencies_verified',
                'owner_state_verified', 'source_authority_verified'))):
        raise ValueError('invalid closed context factory manifest')
    _python(value['python'])
    for key in ('helper', 'generator'):
        _shape(value[key], ('code_sha256', 'defaults_sha256', 'kwdefaults_sha256'), 'context code digests')
        if any(not _hex(item, 64) for item in value[key].values()):
            raise ValueError('invalid context loaded code digest')
    return value


def _context(value, role):
    if role in ('root', 'call'):
        if value is not None:
            raise ValueError('ordinary original call has no context link')
        return
    _shape(value, ('context_id', 'role', 'factory_request_sha256', 'enter_request_sha256'), 'context link')
    if (not _hex(value['context_id'], 32) or type(value['role']) is not str
            or value['role'] not in CONTEXT_ROLES):
        raise ValueError('invalid original context identity')
    for name in ('factory_request_sha256', 'enter_request_sha256'):
        if value[name] is not None and not _hex(value[name], 64):
            raise ValueError('invalid original context link digest')
    factory, enter = value['factory_request_sha256'], value['enter_request_sha256']
    if (role == 'context_factory' and (factory is not None or enter is not None)
            or role == 'context_enter' and (factory is None or enter is not None)
            or role == 'context_exit' and (factory is None or enter is None)):
        raise ValueError('original context phase links differ')


def document_parts(snapshot, *, after=False):
    """Inspect the validated wrapper, retaining only graph tokens, never natives."""
    nodes = {node['id']: node for node in snapshot['documents']}
    root = snapshot['root']
    if type(root) is not dict or set(root) != {'document'}:
        raise ValueError('original close document wrapper must be a tuple')
    node = nodes[root['document']]
    if node['type'] != 'tuple' or len(node['items']) != (3 if after else 2):
        raise ValueError('invalid original close args/result wrapper')
    args, kwargs = node['items'][:2]
    for token, expected in ((args, 'tuple'), (kwargs, 'dict')):
        if (type(token) is not dict or set(token) != {'document'}
                or nodes[token['document']]['type'] != expected):
            raise ValueError('original close needs original tuple args and dictionary kwargs')
    return nodes, args, kwargs, (node['items'][2] if after else None)


def close_event_uses_mark_deadline(event):

    """Identify the deadline operand in a validated close-family event."""

    if event['request']['service'] not in (ROOT_SERVICE, 'host._close_inner', 'policy.close_inner'):

        return False

    nodes, _, kwargs, _ = document_parts(event['document_before'])

    return any(name == 'protective_mark_deadline' for name, _ in nodes[kwargs['document']]['items'])





def protective_deadline(event):
    before = event['document_before']
    _, _, kwargs, _ = document_parts(before)
    return document_plain_value(before, kwargs).get('protective_mark_deadline')


def validate_protective_close_clock_parent(root, event, parent=None):
    if event['request']['service'] not in PROTECTIVE_ORDER_CLOCKS:
        if (event['parent_request_sha256'] != root['request']['sha256']
                or root['request']['service'] != ROOT_SERVICE or not close_event_uses_mark_deadline(root)):
            raise ValueError('protective clock requires its direct deadline-bound Close root')
        return
    if (parent is None or parent['request']['service'] != 'policy.close_inner'
            or event['parent_request_sha256'] != parent['request']['sha256']
            or not close_event_uses_mark_deadline(root)
            or type(protective_deadline(parent)) is not float
            or protective_deadline(parent) != protective_deadline(root)):
        raise ValueError('protective order clock requires the exact deadline-bound inner Close')


def validate_protective_order_budget(root, event, parent):
    before = event['document_before']
    _, args, kwargs, _ = document_parts(before)
    options = document_plain_value(before, kwargs)
    operands = document_plain_value(before, args)
    deadline = protective_deadline(root)
    base = root['close_invocation']['caller_facts']['symbol'].split('/')[0]
    endpoint = 'create_order:trend close ' + base
    if 'deadline_monotonic' not in options and not (type(deadline) is float and operands == [endpoint]):
        return
    if (parent is None or parent['request']['service'] != 'policy.close_inner'
            or type(deadline) is not float or type(options.get('deadline_monotonic')) is not float
            or options['deadline_monotonic'] != deadline or type(protective_deadline(parent)) is not float
            or protective_deadline(parent) != deadline or options.get('critical') is not True
            or options.get('return_reservation') is not True or len(options) != 3
            or operands != [endpoint]):
        raise ValueError('protective order reservation differs from its actual Close operands')
    if event['phase'] == 'completion' and event['outcome']['status'] == 'returned':
        from trading.original_service_dto import validate_service_response_packet
        after = event['document_after']
        value = document_parts(after, after=True)[3]
        packet = validate_service_response_packet(

            'service.try_consume_api_call', document_plain_value(after, value), options)

        if packet['ledger_endpoint'] != endpoint:

            raise ValueError('protective order reservation has a different SQL ledger endpoint')


def validate_protective_dispatch_root(root, event):
    before = root['document_before']
    _, _, kwargs, _ = document_parts(before)
    deadline = document_plain_value(before, kwargs).get('protective_mark_deadline')
    facts = root['close_invocation']['caller_facts']
    order_before = event['document_before']
    _, order_args, _, _ = document_parts(order_before)
    order = document_plain_value(order_before, order_args)
    position_side = facts['row'].get('position_type')
    if (root['request']['service'] != ROOT_SERVICE
            or deadline != event['protective_dispatch']['deadline_monotonic']
            or position_side not in ('LONG','SHORT')
            or len(order) != 4 or order[:3] != [
                facts['symbol'], 'market', 'sell' if position_side == 'LONG' else 'buy']
            or type(order[3]) not in (int, float) or not math.isfinite(order[3]) or order[3] <= 0):
        raise ValueError('protective SDK dispatch differs from its actual Close deadline or order operands')


def document_plain_value(snapshot, token):
    """Project a plain subtree for fixed operands, never resolve native refs."""
    nodes = {node['id']: node for node in snapshot['documents']}
    cache = {}

    def value(item):
        if type(item) is not dict:
            return item
        if set(item) != {'document'}:
            raise ValueError('native reference is not a plain Close operand')
        did = item['document']
        if did not in cache:
            node = nodes[did]
            if node['type'] in ('dict', 'trade_recovery_order'):
                cache[did] = {key: value(child) for key, child in node['items']}
            else:
                # Caller facts are original JSON projections; tuple/list type
                # stays separately bound by the document identity manifest.
                cache[did] = [value(child) for child in node['items']]
        return cache[did]

    # A compact alias graph can expand a large string once per occurrence.
    # Apply the existing occurrence/node/character preflight before any caller
    # serializes the projected plain subtree, rather than only its graph form.
    from trading.original_service_port_contract import _freeze
    return _freeze(value(token))


def validate_public_funding_interval_response(value):
    """Only public response consistency, never a transport or payment ACK."""
    _shape(value, ('sha256', 'byte_count', 'row_count', 'matching_symbol_rows', 'consistency_only'),
        'public funding response DTO')
    if (not _hex(value['sha256'], 64) or type(value['byte_count']) is not int
            or not 1 <= value['byte_count'] <= 65536 or type(value['row_count']) is not int
            or not 1 <= value['row_count'] <= 1024 or type(value['matching_symbol_rows']) is not int
            or value['matching_symbol_rows'] != 1 or value['consistency_only'] is not True):
        raise ValueError('invalid bounded public funding response DTO')
    return value


def validate_public_funding_interval_link(previous_request, previous_completion, source_request):
    """The optional source read consumes the immediately preceding SDK result."""
    if (previous_request['request']['service'] != 'exchange.fetch_funding_interval'
            or previous_request['phase'] != 'request' or previous_completion['phase'] != 'completion'
            or previous_completion['request_event_id'] != previous_request['record_id']
            or previous_completion['outcome'] != {'status': 'returned', 'error_tag': None}
            or source_request['request']['service'] != 'source.public_funding_interval_response'
            or source_request['request']['ordinal'] != previous_request['request']['ordinal'] + 1):
        raise ValueError('public funding response has no immediate successful SDK predecessor')
    for key in ('scope', 'invocation_id', 'invocation_sha256', 'process_id', 'producer_id',
                'parent_request_sha256'):
        if not _same(source_request[key], previous_request[key]):
            raise ValueError('public funding response predecessor scope or parent differs')
    nodes, args, kwargs, _ = document_parts(source_request['document_before'])
    operands = nodes[args['document']]['items']
    if len(operands) != 3 or nodes[kwargs['document']]['items']:
        raise ValueError('public funding response requires exactly three source operands')
    if not _same(operands[0], previous_request['receiver']):
        raise ValueError('public funding response has another SDK receiver')
    _, _, _, result = document_parts(previous_completion['document_after'], after=True)
    payload = document_plain_value(previous_completion['document_after'], result)
    info = payload.get('info') if type(payload) is dict else None
    if (type(info) is not dict or info.get('symbol') != operands[1]
            or not _same(document_plain_value(source_request['document_before'], operands[2]), info)):
        raise ValueError('public funding response differs from the actual selected SDK info')
    return source_request


def validate_bitget_public_funding_rate_link(previous_request, previous_completion, source_request):
    """The optional source read consumes the immediately preceding SDK result."""
    if (previous_request['request']['service'] != 'exchange.fetch_funding_rate'
            or previous_request['phase'] != 'request' or previous_completion['phase'] != 'completion'
            or previous_completion['request_event_id'] != previous_request['record_id']
            or previous_completion['outcome'] != {'status': 'returned', 'error_tag': None}
            or source_request['request']['service'] != 'source.bitget_public_funding_rate_response'
            or source_request['request']['ordinal'] != previous_request['request']['ordinal'] + 1):
        raise ValueError('public funding response has no immediate successful SDK predecessor')
    for key in ('scope', 'invocation_id', 'invocation_sha256', 'process_id', 'producer_id',
                'parent_request_sha256'):
        if not _same(source_request[key], previous_request[key]):
            raise ValueError('public funding response predecessor scope or parent differs')
    nodes, args, kwargs, _ = document_parts(source_request['document_before'])
    operands = nodes[args['document']]['items']
    if len(operands) != 3 or nodes[kwargs['document']]['items']:
        raise ValueError('public funding response requires exactly three source operands')
    if not _same(operands[0], previous_request['receiver']):
        raise ValueError('public funding response has another SDK receiver')
    _, _, _, result = document_parts(previous_completion['document_after'], after=True)
    payload = document_plain_value(previous_completion['document_after'], result)
    info = payload.get('info') if type(payload) is dict else None
    if (type(info) is not dict or info.get('symbol') != operands[1]
            or not _same(document_plain_value(source_request['document_before'], operands[2]), info)):
        raise ValueError('public funding response differs from the actual selected SDK info')
    manifest=previous_request['target_loaded']
    role=manifest['callable_role']
    if manifest['binding_kind']!='bound_method' or (role['module'],role['qualname'])!=('ccxt.bitget','bitget.fetch_funding_rate'):
        raise ValueError('Bitget public source predecessor is not the original Bitget rate role')
    return source_request

def validate_bitget_public_funding_rate_response(value):
    # Six-key history remains pure-contract-readable. New native reads also
    # freeze admission audit metadata; absence must not be filled from replay.
    fields = ('sha256','byte_count','row_count','matching_symbol_rows','consistency_only','single_rpc')
    if type(value) is dict and 'admission' in value:
        fields = (*fields, 'admission')
    _shape(value, fields, 'Bitget public rate response DTO')
    validate_public_funding_interval_response({k:value[k] for k in
        ('sha256','byte_count','row_count','matching_symbol_rows','consistency_only')})
    if value['row_count'] != 1:
        raise ValueError('Bitget response must be one exact selected native row')
    proof=value['single_rpc']
    _shape(proof,('fetch2_calls','http_calls','http_returns','request_sha256','rate_return_sha256',
                  'response_document_sha256','native_roles_sha256','http_response_sha256'),'Bitget single-RPC projection')
    if any(type(proof[k])is not int or proof[k]!=1 for k in ('fetch2_calls','http_calls','http_returns')):
        raise ValueError('exactly one observed native Bitget rate RPC required')
    if any(not _hex(proof[k],64) for k in ('request_sha256','rate_return_sha256','response_document_sha256','native_roles_sha256','http_response_sha256')):
        raise ValueError('Bitget native RPC subject digest required')
    if proof['http_response_sha256']!=value['sha256']:
        raise ValueError('native HTTP body differs from raw consistency projection')
    if 'admission' in value:
        admission = value['admission']
        _shape(admission, ('endpoint','ledger_endpoint','row_id','durable_row_observed'),
               'recorded Bitget rate admission audit data')
        for key in ('endpoint','ledger_endpoint'):
            text = admission[key]
            if key == 'ledger_endpoint' and text is None:
                continue
            if (type(text) is not str or len(text)>256
                    or any(ord(char)<32 or ord(char)==127 for char in text)):
                raise ValueError('bounded recorded Bitget admission endpoint required')
        row_id = admission['row_id']
        if row_id is not None and (type(row_id) is not int or not 0<row_id<2**63):
            raise ValueError('recorded Bitget admission row reference differs')
        if admission['durable_row_observed'] is not False:
            raise ValueError('recorded admission data cannot assert a durable budget grant')
    return value


def validate_bitget_public_funding_rate_completion(previous_request,previous_completion,source_request,source_completion):
    validate_bitget_public_funding_rate_link(previous_request,previous_completion,source_request)
    _,_,_,result=document_parts(source_completion['document_after'],after=True)
    dto=validate_bitget_public_funding_rate_response(document_plain_value(source_completion['document_after'],result))
    _,_,_,rate_result=document_parts(previous_completion['document_after'],after=True)
    rate=document_plain_value(previous_completion['document_after'],rate_result)
    if dto['single_rpc']['rate_return_sha256']!=digest(rate):
        raise ValueError('Bitget source proof belongs to another native SDK return')
    expected=dict(path='v2/mix/market/current-fund-rate',api=['public','mix'],method='GET',
                  params=dict(symbol=rate['info']['symbol'],productType='USDT-FUTURES'))
    if dto['single_rpc']['request_sha256']!=digest(expected):
        raise ValueError('Bitget source proof belongs to another public request')
    return source_completion


def _position_request(service, snapshot, args, kwargs):
    """Only the existing read-only native routes with retry disabled."""
    values = document_plain_value(snapshot, args)
    options = document_plain_value(snapshot, kwargs)
    if (type(values) is not list or len(values) != 4
            or values[1] != ['contract', 'private'] or values[2] != 'GET'
            or options != {'config': {'cost': 2}}
            or type(options['config']['cost']) is not int or type(values[3]) is not dict):
        raise ValueError('invalid original position cash request envelope')
    path, _, _, params = values
    if service == 'exchange.request_protective_positions':
        if (path != 'position/open_positions' or set(params) != {'maxRetriesOnFailure'}
                or type(params['maxRetriesOnFailure']) is not int or params['maxRetriesOnFailure'] != 0):
            raise ValueError('protective native positions require the exact unfiltered retry-free route')
        return
    paged = {'symbol', 'start_time', 'end_time', 'page_num', 'page_size'}
    schemas = ({'position/funding_records': paged | {'position_id', 'position_type'}}
        if service == 'exchange.request_position_funding' else {
            'order/list/order_deals/v3': paged,
            'order/get/{order_id}': {'order_id'},
            'position/open_positions': {'symbol', 'positionId'},
            'position/list/history_positions': paged | {'position_type'}})
    if type(path) is not str or path not in schemas or set(params) != schemas[path] | {'maxRetriesOnFailure'}:
        raise ValueError('unsupported original position cash endpoint or params')
    if type(params['maxRetriesOnFailure']) is not int or params['maxRetriesOnFailure'] != 0:
        raise ValueError('original position cash forbids SDK retries')
    for name in ('position_id', 'positionId'):
        if name in params and (type(params[name]) is not str
                or not re.fullmatch(r'[1-9][0-9]{0,18}', params[name])
                or int(params[name]) >= 2**63):
            raise ValueError('invalid original position cash PID')
    if 'order_id' in params and (type(params['order_id']) is not str
            or not 1 <= len(params['order_id']) <= 256
            or any(not 33 <= ord(char) <= 126 for char in params['order_id'])):
        raise ValueError('invalid original position cash order ID')
    if 'symbol' in params and (type(params['symbol']) is not str
            or not re.fullmatch(r'[A-Z0-9]{1,24}_USDT', params['symbol'])):
        raise ValueError('invalid original position cash native symbol')
    if 'position_type' in params and (type(params['position_type']) is not int
            or params['position_type'] not in ((1, 2) if service.endswith('funding') else (1,))):
        raise ValueError('invalid original position cash side')
    if 'start_time' in params and (any(type(params[name]) is not int
            or not 0 < params[name] < 2**63 for name in ('start_time', 'end_time'))
            or params['start_time'] > params['end_time']):
        raise ValueError('invalid original position cash request time range')
    for name, maximum in (('page_num', 50), ('page_size', 100)):
        if name in params and (type(params[name]) is not int or not 1 <= params[name] <= maximum):
            raise ValueError('invalid original position cash pagination')


def _position_helper(service, snapshot, operands, args, kwargs, generation):
    from trading.original_position_identity import normalize_entry_position_identity
    options = document_plain_value(snapshot, kwargs)
    if service == 'service.read_position_cash_bookings':
        values = document_plain_value(snapshot, args)
        if options or len(values) != 3 or values[1] != generation:
            raise ValueError('invalid original position bookings read operands')
        symbol, entry_id, identity = values
        if type(symbol) is not str or not re.fullmatch(r'[A-Z0-9]{1,24}', symbol):
            raise ValueError('invalid original position bookings symbol')
        normalize_entry_position_identity(identity, entry_id=entry_id, symbol=symbol + '/USDT:USDT')
        return
    keys = {'bot_name', 'symbol', 'sell_time', 'closed_amount', 'contract_size', 'exchange_order_id'}
    frozen = service == 'service.frozen_position_cash_fragment'
    if not frozen:
        keys.add('row')
    if (set(options) not in (keys, keys | {'is_partial'}) or len(operands) != 1
            or options['bot_name'] != 'FUTREND'
            or type(options['symbol']) is not str or not re.fullmatch(r'[A-Z0-9]{1,24}', options['symbol'])
            or type(options.get('is_partial', False)) is not bool
            or type(options['sell_time']) is not str or len(options['sell_time']) != 19
            or type(options['exchange_order_id']) is not str or not 1 <= len(options['exchange_order_id']) <= 256):
        raise ValueError('invalid original position cash helper operands')
    for name in ('closed_amount', 'contract_size'):
        if type(options[name]) not in (int, float) or not math.isfinite(options[name]) or options[name] <= 0:
            raise ValueError('invalid original position cash helper quantities')
    if frozen:
        row = document_plain_value(snapshot, operands[0])
    else:
        if type(operands[0]) is not dict or operands[0].get('kind') != 'exchange':
            raise ValueError('original position cash helper requires its exchange')
        row = options['row']
    if type(row) is not dict or row.get('entry_id') != generation:
        raise ValueError('original position cash helper generation differs')
    normalize_entry_position_identity(row.get('entry_position_identity_v1'), entry_id=generation,
        symbol=options['symbol'] + '/USDT:USDT', contract_size=options['contract_size'])


def _notification_view(service, snapshot, nodes, operands):
    slot = _NOTIFICATION_TEXT_SLOTS.get(service)
    if slot is None:
        return None
    if len(operands) <= slot:
        raise ValueError('original close notification text slot is missing')
    token = operands[slot]
    if (type(token) is not dict or set(token) != {'document'}
            or nodes[token['document']]['type'] != 'dict'):
        raise ValueError('original close notification text requires its digest-size view')
    view = document_plain_value(snapshot, token)
    _shape(view, ('native_text_sha256', 'native_text_bytes'), 'notification digest-size view')
    if (not _hex(view['native_text_sha256'], 64)
            or type(view['native_text_bytes']) is not int
            or not 0 <= view['native_text_bytes'] <= 1024 * 1024):
        raise ValueError('invalid original close notification digest-size view')
    if service == 'service.send_telegram':
        if any(type(item) is not dict or item.get('kind') != 'secret' for item in operands[:2]):
            raise ValueError('original close Telegram credentials require opaque secret references')
    return token, view


def build_close_graph_request(*, service, before, invocation_sha256, parent_request_sha256,
                              target_loaded_sha256, decision_event_id, ordinal,
                              process_id, state_generation, receiver=None):
    before_sha = digest(before)
    return build_request(service=service, args=[before['root']], kwargs={},
        decision_event_id=decision_event_id, ordinal=ordinal, decision_sha256=invocation_sha256,
        context_sha256=digest({'invocation_sha256': invocation_sha256,
            'parent_request_sha256': parent_request_sha256,
            'target_loaded_sha256': target_loaded_sha256, 'document_before_sha256': before_sha,
            'receiver': receiver}),
        continuation_sha256=invocation_sha256, process_id=process_id, state_generation=state_generation)


def _ledger(values, current, label):
    if type(values) is not list or len(values) > MAX_GRAPH_RECORDS:
        raise ValueError('original close ' + label + ' limit')
    seen = set(current)
    for item in values:
        _shape(item, ('record_id', 'record_sha256', 'queued'), label)
        if (not _hex(item['record_id'], 32) or not _hex(item['record_sha256'], 64)
                or type(item['queued']) is not bool or item['record_id'] in seen):
            raise ValueError('invalid or duplicate original close ' + label)
        seen.add(item['record_id'])
    return seen


def validate_close_graph_event(value, *, _family=None):
    """Return deep-fresh bounded wire facts, without native imports or mutation."""
    from trading.original_service_port_contract import _freeze
    value = _freeze(value)
    extra_fields = {'protective_dispatch', 'fair_dispatch'} & value.keys() if type(value) is dict else set()
    _shape(value, FIELDS | extra_fields, 'event shape')
    schema = CLOSE_GRAPH_SCHEMA if _family is None else _family['schema']
    event_kind = CLOSE_GRAPH_KIND if _family is None else _family['kind']
    root_service = ROOT_SERVICE if _family is None else _family['root']
    services = CLOSE_GRAPH_SERVICES if _family is None else _family['services']
    if (type(value['schema_version']) is not int or value['schema_version'] != schema
            or value['kind'] != event_kind or value['phase'] not in ('request', 'completion')
            or value['order_domain'] != 'per_native_invocation_port_ordinal_v1'
            or any(value[name] is not False for name in FALSE_FIELDS)):
        raise ValueError('invalid original close event contract')
    for name in ('record_id', 'request_event_id', 'producer_id', 'process_id', 'invocation_id'):
        if not _hex(value[name], 32):
            raise ValueError('invalid original close event identity')
    for name in ('invocation_sha256', 'target_loaded_sha256', 'document_before_sha256'):
        if not _hex(value[name], 64):
            raise ValueError('invalid original close event digest')
    if value['parent_request_sha256'] is not None and not _hex(value['parent_request_sha256'], 64):
        raise ValueError('invalid original close parent request')
    _scope(value['scope'])
    _invocation(value['close_invocation'], value, family=_family)
    role = value['graph_role']
    if role not in ('root', 'call', 'context_factory', 'context_enter', 'context_exit'):
        raise ValueError('unsupported original close graph role')
    _context(value['context'], role)
    manifest = value['target_loaded']
    if (type(manifest) is dict and type(manifest.get('kind')) is str
            and manifest['kind'] == 'native_mexc_external_order_entry_binding_v1'):
        physical_profiles = {
            'physical_partial': (7, 'original_futrend_physical_partial_graph_event_v1', 'partial_tp'),
            'physical_partial_recovery': (8, 'original_futrend_physical_partial_recovery_graph_event_v1', 'partial_recovery'),
            'physical_offline': (9, 'original_futrend_physical_offline_graph_event_v1', 'offline'),
            'monitor_row': (17, 'original_futrend_monitor_row_graph_event_v1', 'monitor_row')}
        family_name = None if _family is None else _family.get('name')
        physical_profile = physical_profiles.get(family_name) if type(family_name) is str else None
        if (physical_profile is None or type(_family.get('schema')) is not int
                or (_family['schema'], _family.get('kind'), _family.get('physical_layout')) != physical_profile
                or value['request'].get('service') != 'exchange.contractPrivateGetOrderExternalSymbolExternalOid'):
            raise ValueError('MEXC generated identity is outside its exact physical role')
        _shape(manifest, ('schema_version', 'kind', 'binding_kind', 'callable_role', 'python',
            'route', 'entry_source_sha256', 'entry_init_sha256', 'entry_get_sha256', 'closure',
            'global_dependencies_verified', 'owner_state_verified', 'source_authority_verified',
            'code_location_bound'), 'MEXC external-order Entry manifest')
        actual_role = manifest['callable_role']
        if (type(manifest['schema_version']) is not int or manifest['schema_version'] != 1
                or type(manifest['binding_kind']) is not str or manifest['binding_kind'] != 'bound_method'
                or type(manifest['closure']) is not str or manifest['closure'] != 'original_single_entry_descriptor'
                or type(actual_role) is not dict or set(actual_role) != {'module', 'qualname'}
                or any(type(actual_role[name]) is not str for name in ('module', 'qualname'))
                or actual_role != {'module': 'ccxt.base.types', 'qualname': 'Entry.__init__.<locals>.unbound_method'}
                or any(manifest[name] is not False for name in ('global_dependencies_verified',
                    'owner_state_verified', 'source_authority_verified', 'code_location_bound'))):
            raise ValueError('invalid MEXC external-order Entry identity')
        route = manifest['route']
        if (type(route) is not list or len(route) != 4 or type(route[0]) is not str
                or type(route[1]) is not list or len(route[1]) != 2
                or any(type(item) is not str for item in route[1]) or type(route[2]) is not str
                or type(route[3]) is not dict or set(route[3]) != {'cost'}
                or type(route[3]['cost']) is not int
                or route != ['order/external/{symbol}/{external_oid}', ['contract', 'private'], 'GET', {'cost': 2}]):
            raise ValueError('invalid MEXC external-order Entry route')
        for name in ('entry_source_sha256', 'entry_init_sha256', 'entry_get_sha256'):
            if not _hex(manifest[name], 64):
                raise ValueError('invalid MEXC Entry source profile')
        _python(manifest['python'])
        loaded_sha = digest(manifest)
    elif (value['request'].get('service') in PROTECTIVE_CLOSE_CLOCKS

          or value['request'].get('service') == 'clock.mexc_fair_price_final_monotonic'):

        fair_clock = value['request']['service'] == 'clock.mexc_fair_price_final_monotonic'

        _shape(manifest, ('schema_version', 'kind', 'binding_kind', 'callable_role',

                         'python', 'source_authority_verified'), 'native protective Close clock manifest')

        if ((not fair_clock and _family is not None)

                or (fair_clock and (_family is None or _family['name'] != 'monitor_row'))

                or value['scope']['mode'] != 'LIVE' or value['scope']['venue'] != 'mexc'

                or type(manifest['schema_version']) is not int or manifest['schema_version'] != 1

                or manifest['kind'] != 'native_protective_close_clock_source_v1'

                or manifest['binding_kind'] != 'function'

                or manifest['callable_role'] != {'module': 'time', 'qualname': 'monotonic'}

                or manifest['source_authority_verified'] is not False):

            raise ValueError('invalid native protective Close clock identity')

        _python(manifest['python'])

        loaded_sha = digest(manifest)

    elif value['request'].get('service') == 'clock.monotonic_ns':
        _shape(manifest, ('schema_version', 'kind', 'binding_kind', 'callable_role',
                         'python', 'source_authority_verified'), 'native position clock manifest')
        if (type(manifest['schema_version']) is not int or manifest['schema_version'] != 1
                or manifest['kind'] != 'native_position_cash_clock_source_v1'
                or manifest['binding_kind'] != 'function'
                or manifest['callable_role'] != {'module': 'time', 'qualname': 'monotonic_ns'}
                or manifest['source_authority_verified'] is not False):
            raise ValueError('invalid native position clock identity')
        _python(manifest['python'])
        loaded_sha = digest(manifest)
    elif (_family is not None and value['request'].get('service') == 'source.time_time'):
        _shape(manifest, ('schema_version', 'kind', 'binding_kind', 'callable_role',
                         'python', 'source_authority_verified'), 'native recovery clock manifest')
        if (type(manifest['schema_version']) is not int or manifest['schema_version'] != 1
                or manifest['kind'] != 'native_recovery_clock_source_v1'
                or manifest['binding_kind'] != 'function'
                or manifest['callable_role'] != {'module': 'time', 'qualname': 'time'}
                or manifest['source_authority_verified'] is not False):
            raise ValueError('invalid native recovery clock identity')
        _python(manifest['python'])
        loaded_sha = digest(manifest)
    else:
        loaded_sha = (digest(validate_context_factory_manifest(manifest)) if role == 'context_factory'
                      else _loaded_manifest(manifest))
    if loaded_sha != value['target_loaded_sha256']:
        raise ValueError('original close loaded target digest mismatch')
    receiver = value['receiver']
    if receiver is not None:
        validate_document_snapshot(dict(schema=1, root=receiver, documents=[], native_refs=[receiver]))
        if receiver['kind'] not in ('host', 'state', 'exchange', 'services', 'context'):
            raise ValueError('unsupported original close method receiver kind')
    if ((manifest['binding_kind'] == 'bound_method') != (receiver is not None)):
        raise ValueError('original close receiver differs from its actual method binding')
    if role == 'context_factory' and manifest['role'] != value['context']['role']:
        raise ValueError('original context factory role differs from its binding')
    request = value['request']
    if (type(request) is not dict or type(request.get('service')) is not str
            or request['service'] not in services):
        raise ValueError('unsupported original close service')
    service = request['service']
    if ((role == 'root') != (service == root_service)
            or role.startswith('context_') and service != 'context.' + role.split('_')[1]
            or role == 'call' and service.startswith('context.')):
        raise ValueError('original close graph role differs from service')
    if type(request.get('ordinal')) is not int or not 1 <= request['ordinal'] <= MAX_GRAPH_RECORDS:
        raise ValueError('invalid original close request ordinal')
    if role == 'root' and (request['ordinal'] != 1 or value['parent_request_sha256'] is not None
            or value['close_invocation']['caller_loaded_sha256'] != loaded_sha):
        raise ValueError('original close root does not bind its original caller')
    if role != 'root' and value['parent_request_sha256'] is None:
        raise ValueError('original close child requires its original parent')
    if role != 'context_factory':
        actual = manifest['callable_role']
        fixed = {ROOT_SERVICE: ('trading.futrend_close_policy', 'run_futrend_close_position'),
            'policy.close_inner': ('trading.futrend_close_policy', 'run_futrend_close_inner'),
            'host._close_inner': ('core.trend_futures_bot', 'TrendFuturesBot._close_inner'),
            'context.enter': ('contextlib', '_GeneratorContextManager.__enter__'),
            'context.exit': ('contextlib', '_GeneratorContextManager.__exit__'),
            'source.uuid4': ('uuid', 'uuid4'),
            'source.public_funding_interval_response': ('bot_utils.funding_schedule', '_raw_interval_response'),
            'source.bitget_public_funding_rate_response': ('bot_utils.funding_schedule', '_bitget_raw_rate_response'),
            'clock.availability_time_interval_ms': ('core.clock', 'availability_time_interval_ms'),
            'clock.monotonic_ns': ('time', 'monotonic_ns'),
            'service.resolve_position_cash_fragment': ('trading.position_cash_runtime', 'resolve_position_cash_fragment'),
            'service.frozen_position_cash_fragment': ('trading.position_cash_runtime', 'frozen_position_cash_fragment'),
            'service.read_position_cash_bookings': ('core.database', 'read_position_cash_bookings_db'),
            'exchange.request_position_funding': ('ccxt.base.exchange', 'Exchange.request'),
            'exchange.request_position_activity': ('ccxt.base.exchange', 'Exchange.request'),
            **{name: ('bot_utils.trade_state', 'TradeState.update_many')
               for name in PHYSICAL_STATE_SERVICES - {'state.physical_zero_terminal'}},
            'state.physical_zero_terminal': ('bot_utils.trade_state', 'TradeState.clear_futrend_zero_terminal_intent'),
            'exchange.request_protective_positions': ('ccxt.base.exchange', 'Exchange.request'),
            'service.try_consume_api_call': ('bot_utils.api_budget', 'try_consume_api_call'),
            'service.record_api_error': ('bot_utils.api_budget', 'record_api_error'),
            'service._find_order_by_client_id': ('bot_utils.futures_order', '_find_order_by_client_id'),
            'exchange.fetch_funding_interval': ('ccxt.base.exchange', 'Exchange.fetch_funding_interval')}
        fixed.update({name: ('ccxt.base.exchange', 'Exchange.fetch2') for name in MEXC_CLOSE_SERVICES})
        if _family is not None:
            fixed.pop(ROOT_SERVICE, None)
            fixed.update(_family['fixed'])
        if service.startswith('resolve.'):
            fixed[service] = ('trading.original_close_capture', '_native_getattr')
        if service in fixed and (actual['module'], actual['qualname']) != fixed[service]:
            raise ValueError('original close target role differs from its fixed service')
        startup_bound=(_family is not None and service in _family.get('bound_services',()))
        if (service in fixed and not startup_bound and service not in EXCHANGE_SERVICES and service not in PHYSICAL_STATE_SERVICES and service not in ('host._close_inner', 'host._record_offline_close', 'host._retry_pending_partial_accounting') and manifest['binding_kind'] != 'function'
                or (service in ('host._close_inner', 'host._record_offline_close', 'host._retry_pending_partial_accounting') or service in EXCHANGE_SERVICES
                    or service in PHYSICAL_STATE_SERVICES or service in ('host.C', 'host._log_error', 'host._maybe_blacklist_bad_symbol', 'state.get'))
                    and manifest['binding_kind'] != 'bound_method'
                or startup_bound and manifest['binding_kind'] != 'bound_method'):
            raise ValueError('original close target method binding differs from its service')
    before = validate_document_snapshot(value['document_before'])
    if digest(before) != value['document_before_sha256']:
        raise ValueError('original close before document digest differs')
    nodes, args, kwargs, _ = document_parts(before)
    operands = nodes[args['document']]['items']
    keyword_items = nodes[kwargs['document']]['items']
    if (_family is not None and _family.get('startup_layout') is True
            and receiver is not None):
        # Startup method views include their actual bound Self before the
        # supplied business operands, so it is declared before receiver use.
        if not operands or not _same(operands[0], receiver):
            raise ValueError('original startup method Self differs from its receiver')
    if service in MEXC_CLOSE_SERVICES:
        if ('scope_version' not in value['scope'] or value['scope']['venue'] != 'mexc' or value['scope']['mode'] != 'LIVE'
                or receiver is None or receiver['kind'] != 'exchange' or keyword_items):
            raise ValueError('MEXC market close source lacks its private LIVE scope')
        wire = document_plain_value(before, args)
        if service == 'exchange.mexc_close_position_mode':
            if not _same(wire, ['position/position_mode', ['contract', 'private'], 'GET', {'maxRetriesOnFailure': 0}]):
                raise ValueError('MEXC close mode read differs from its fixed private wire route')
        else:
            facts = value['close_invocation']['caller_facts']
            target = facts['symbol'].split(':', 1)[0].replace('/', '_')
            leg = facts['row'].get('position_type')
            action = {'LONG': 4, 'SHORT': 2}.get(leg)
            if len(wire) != 4 or wire[:3] != ['order/create', ['contract', 'private'], 'POST'] or type(wire[3]) is not dict:
                raise ValueError('MEXC close order differs from its fixed private wire route')
            body = wire[3]
            mode = body.get('positionMode')
            vol = body.get('vol')
            cid = body.get('externalOid')
            fields = {'symbol', 'price', 'vol', 'type', 'side', 'openType', 'externalOid', 'positionMode', 'maxRetriesOnFailure'}
            if mode == 2:
                fields.add('reduceOnly')
            if 'leverage' in body:
                fields.add('leverage')
            if (set(body) != fields or type(mode) is not int or mode not in (1, 2)
                    or type(body['type']) is not int or body['type'] != 5
                    or type(body['openType']) is not int or body['openType'] not in (1, 2)
                    or (body['openType'] == 1 or 'leverage' in body)
                        and (type(body.get('leverage')) is not int or body['leverage'] <= 0)
                    or (mode == 2 and body.get('reduceOnly') is not True)
                    or body['symbol'] != target or type(body['side']) is not int or body['side'] != action
                    or type(body['price']) is not int or body['price'] != 0
                    or type(body['maxRetriesOnFailure']) is not int or body['maxRetriesOnFailure'] != 0
                    or type(vol) not in (int, float) or not math.isfinite(vol) or vol <= 0
                    or type(cid) is not str or not 0 < len(cid) <= 256):
                raise ValueError('MEXC close wire leaves its original market, leg or reduce-only contract')
    notification = _notification_view(service, before, nodes, operands)
    if service in ('source.public_funding_interval_response','source.bitget_public_funding_rate_response'):
        if (receiver is not None or keyword_items or len(operands) != 3
                or type(operands[0]) is not dict or operands[0].get('kind') != 'exchange'
                or 'native_ref' not in operands[0] or type(operands[1]) is not str
                or not re.fullmatch(r'[A-Z0-9]{1,64}', operands[1])
                or type(document_plain_value(before, operands[2])) is not dict):
            raise ValueError('invalid original public funding source operands')
    if service == 'exchange.fetch_funding_interval':
        if (receiver is None or receiver['kind'] != 'exchange' or keyword_items
                or len(operands) != 1 or type(operands[0]) is not str
                or not _SYMBOL.fullmatch(operands[0])):
            raise ValueError('original funding interval requires one native swap symbol')
    if service in ('exchange.request_position_funding', 'exchange.request_position_activity', 'exchange.request_protective_positions'):
        if receiver is None or receiver['kind'] != 'exchange':
            raise ValueError('original position cash requires its native exchange receiver')
        _position_request(service, before, args, kwargs)
        if service == 'exchange.request_protective_positions' and (
                value['scope']['mode'] != 'LIVE' or value['scope']['venue'] != 'mexc'):
            raise ValueError('protective native positions require actual MEXC FUTREND LIVE')
    if service in PHYSICAL_STATE_SERVICES:
        if receiver is None or receiver['kind'] != 'state' or value['scope']['mode'] != 'LIVE':
            raise ValueError('physical CAS requires its actual FUTREND LIVE State receiver')
        _physical_state_operands(service, before, args, kwargs, value)
    if (service in PROTECTIVE_CLOSE_CLOCKS or service in ('clock.availability_time_interval_ms', 'clock.monotonic_ns')) and (

            operands or keyword_items):
        raise ValueError('original position cash clock takes no arguments')
    if service in ('service.resolve_position_cash_fragment', 'service.frozen_position_cash_fragment',
            'service.read_position_cash_bookings'):
        _position_helper(service, before, operands, args, kwargs, request.get('state_generation'))
    if service.startswith('resolve.'):
        is_service = service.startswith('resolve.service.')
        is_state = _family is not None and service.startswith('resolve.state.')
        name = service.split('.')[-1]
        if (keyword_items or len(operands) not in ((2,) if is_service else (2, 3))
                or type(operands[0]) is not dict
                or operands[0].get('kind') != ('services' if is_service else 'state' if is_state else 'host')
                or operands[1] != name or len(operands) == 3 and operands[2] is not None):
            raise ValueError('original close resolve event differs from its fixed attribute')
    if service == 'source.uuid4' and (operands or keyword_items):
        raise ValueError('original close UUID source takes no arguments')
    if _family is not None and service == 'source.telegram_credentials':
        expected = ('config.telegram_config', ('TELEGRAM_TOKEN', 'TELEGRAM_CHAT_ID'))
        if keyword_items or len(operands) != 2:
            raise ValueError('invalid recovery secret import operands')
        actual_operands = document_plain_value(before, args)
        if (not _same(actual_operands, expected)
                or type(operands[1]) is not dict or set(operands[1]) != {'document'}
                or nodes[operands[1]['document']]['type'] != 'tuple'):
            raise ValueError('recovery secret import differs from its closed source')
    if _family is not None and service in ('source.now_utc', 'source.time_time') and (operands or keyword_items):
        raise ValueError('recovery clock source takes no arguments')
    generation = request.get('state_generation')
    _token(generation, nullable=True)
    if role=='root' and _family is not None and _family.get('startup_layout') is True:
        facts=value['close_invocation']['caller_facts']
        if (len(operands)!=1 or type(operands[0])is not dict or operands[0].get('kind')!='host'
                or document_plain_value(before,kwargs)!={'telemetry_phase':facts['telemetry_phase']}
                or generation is not None):
            raise ValueError('original startup root differs from its actual wrapper operands')
    elif role=='root' and _family is not None and _family.get('closed_cash_layout') is True:
        _closed_cash_root_operands(before,operands,kwargs,value)
    elif role == 'root' and _family is not None and _family.get('monitor_row_layout') is True:
        facts=value['close_invocation']['caller_facts']
        if (len(operands)!=3 or keyword_items or type(operands[0]) is not dict
                or operands[0].get('kind')!='host' or operands[1]!=facts['symbol'].split('/')[0]
                or not _same(document_plain_value(before,operands[2]),facts['row'])
                or generation!=facts['row'].get('entry_id')):
            raise ValueError('monitor row root differs from its actual source arguments')
    elif role == 'root' and _family is not None and _family.get('physical_layout') is not None:
        _physical_root_operands(_family, before, operands, kwargs, value)
    elif role == 'root':
        invocation = value['close_invocation']
        facts = invocation['caller_facts']
        if keyword_items:
            options = document_plain_value(before, kwargs)
            deadline = options.get('protective_mark_deadline')
            scope = value['scope']
            if (_family is not None or set(options) != {'protective_mark_deadline'}
                    or type(deadline) is not float or not math.isfinite(deadline)
                    or not 0 < deadline < 2**63 / 1_000_000_000
                    or scope['mode'] != 'LIVE' or scope['venue'] != 'mexc'
                    or invocation['parent_invocation_id'] is None
                    or invocation['parent_invocation_sha256'] is None
                    or facts['reason'] != 'Liq protection (unverified entry basis)'
                    or facts['row'].get('entry_price_unverified') is not True):
                raise ValueError('unexpected original close root keyword arguments')
        if (len(operands) != (5 if _family is None else _family['root_arity'])
                or type(operands[0]) is not dict or operands[0].get('kind') != 'host'
                or type(operands[1]) is not dict or operands[1].get('kind') != 'services'
                or operands[2] != facts['symbol'].split('/')[0]
                or _family is None and operands[4] != facts['reason']
                or not _same(document_plain_value(before, operands[3]), facts['row'])
                or generation != facts['row'].get('entry_id')):
            raise ValueError('original close root operands differ from its original invocation facts')
    rebuilt = build_close_graph_request(service=service, before=before,
        invocation_sha256=value['invocation_sha256'], parent_request_sha256=value['parent_request_sha256'],
        target_loaded_sha256=loaded_sha, decision_event_id=value['invocation_id'],
        ordinal=request['ordinal'], process_id=value['process_id'], state_generation=generation,
        receiver=receiver)
    if not _same(rebuilt, request):
        raise ValueError('original close frozen request binding differs')
    observation = value['observation']
    _shape(observation, ('monotonic_ns', 'upper_ms', 'clock_bound_kind'), 'observation')
    mono, upper, kind = (observation[key] for key in ('monotonic_ns', 'upper_ms', 'clock_bound_kind'))
    if mono is not None and (type(mono) is not int or mono < 0):
        raise ValueError('invalid original close monotonic observation')
    if not ((upper is None and kind is None) or
            (type(upper) is int and 0 < upper < 2**63 and kind == CLOCK_KIND and mono is not None)):
        raise ValueError('invalid original close upper-bound observation')
    if 'fair_dispatch' in extra_fields:

        packet = value['fair_dispatch']

        _shape(packet, ('sample_monotonic', 'deadline_monotonic', 'original_timeout', 'effective_timeout'),

               'Fair-Price dispatch')

        sample, deadline, original, effective = (packet[key] for key in (

            'sample_monotonic', 'deadline_monotonic', 'original_timeout', 'effective_timeout'))

        if (_family is None or _family['name'] != 'monitor_row' or value['phase'] != 'completion'

                or service != 'exchange.fetch_mexc_fair_price' or value['scope']['mode'] != 'LIVE'

                or value['scope']['venue'] != 'mexc' or type(sample) is not float

                or not 0 <= sample < 2**63 / 1_000_000_000 or type(deadline) is not float

                or not 0 < deadline < 2**63 / 1_000_000_000 or type(original) not in (int, float)

                or not math.isfinite(original) or original <= 0):

            raise ValueError('invalid native Fair-Price dispatch operands')

        remaining_ms = int((deadline - sample) * 1_000)

        if remaining_ms <= 0:

            if effective is not None or value.get('outcome') != {'status':'raised','error_tag':'TimeoutError'}:

                raise ValueError('expired Fair-Price dispatch must preserve the actual local timeout')

        else:

            expected_timeout = min(original, remaining_ms)

            if type(effective) is not type(expected_timeout) or effective != expected_timeout:

                raise ValueError('Fair-Price dispatch differs from the actual SDK timeout bound')

    if 'protective_dispatch' in extra_fields:

        packet = value['protective_dispatch']

        _shape(packet, ('sample_monotonic', 'deadline_monotonic', 'sdk_attempted'), 'protective dispatch')

        sample, deadline, attempted = (packet[name] for name in (

            'sample_monotonic', 'deadline_monotonic', 'sdk_attempted'))

        options = document_plain_value(before, kwargs)

        params = options.get('params')

        if (_family is not None or value['phase'] != 'completion' or service != 'exchange.create_order'

                or value['scope']['mode'] != 'LIVE' or value['scope']['venue'] != 'mexc'

                or type(params) is not dict or params.get('reduceOnly') is not True

                or type(sample) is not float or not math.isfinite(sample) or sample < 0

                or type(deadline) is not float or not math.isfinite(deadline) or deadline <= 0

                or type(attempted) is not bool or attempted != (sample < deadline)

                or (value.get('outcome') == {'status':'raised','error_tag':'FuturesOrderDeadlineExpired'}) == attempted):

            raise ValueError('invalid native protective SDK dispatch decision')

    for name in ('leaf_capture_failures', 'graph_capture_failures'):
        if type(value[name]) is not int or not 0 <= value[name] <= MAX_GRAPH_RECORDS:
            raise ValueError('invalid original close scoped failure count')
    declared = _ledger(value['close_records'], (value['record_id'], value['request_event_id']), 'graph ledger')
    _ledger(value['leaf_records'], declared, 'leaf ledger')
    if value['phase'] == 'request':
        if (value['record_id'] != value['request_event_id'] or value['outcome'] is not None
                or value['document_after'] is not None or value['document_after_sha256'] is not None
                or value['close_records'] or value['leaf_records']
                or value['graph_capture_failures'] or value['leaf_capture_failures']):
            raise ValueError('original close request cannot contain future effects')
    else:
        if value['record_id'] == value['request_event_id']:
            raise ValueError('original close completion needs its own record identity')
        if role != 'root' and value['close_records']:
            raise ValueError('only the original close root owns its flat event ledger')
        outcome = value['outcome']
        _shape(outcome, ('status', 'error_tag'), 'outcome')
        status, tag = outcome['status'], outcome['error_tag']
        if status not in ('returned', 'raised', 'unsupported_return', 'unsupported_error'):
            raise ValueError('invalid original close native outcome')
        dispatch = value.get('protective_dispatch')
        local_expiry = dispatch is not None and type(dispatch) is dict and dispatch.get('sdk_attempted') is False
        if (status == 'raised' and (type(tag) is not str
                                   or tag not in ERROR_TAGS and not (local_expiry and tag == 'FuturesOrderDeadlineExpired'))
                or status != 'raised' and tag is not None):
            raise ValueError('invalid original close error family')
        if value['document_after'] is None:
            if (value['document_after_sha256'] is not None or not status.startswith('unsupported_')
                    or not (value['graph_capture_failures'] or value['leaf_capture_failures'])):
                raise ValueError('missing original close effects require explicit scoped data loss')
            return value
        after = validate_document_snapshot(value['document_after'])
        if not _hex(value['document_after_sha256'], 64) or digest(after) != value['document_after_sha256']:
            raise ValueError('original close after document digest differs')
        after_nodes, after_args, after_kwargs, result = document_parts(after, after=True)
        if not _same(args, after_args) or not _same(kwargs, after_kwargs):
            raise ValueError('original close in/out argument identities changed')
        if notification is not None:
            after_operands = after_nodes[after_args['document']]['items']
            after_notification = _notification_view(service, after, after_nodes, after_operands)
            if (not _same(notification, after_notification)
                    or service == 'service.send_telegram' and not _same(operands[:2], after_operands[:2])):
                raise ValueError('original close frozen notification argument changed')
        if status == 'raised' and (type(result) is not dict or result.get('kind') != 'exception'):
            raise ValueError('original close raised outcome needs its actual opaque exception')
        if status.startswith('unsupported_') and result is not None:
            raise ValueError('unsupported original close value must remain unavailable')
        if service in PROTECTIVE_CLOSE_CLOCKS and status == 'returned':

            if type(result) is not float or not math.isfinite(result) or result < 0:

                raise ValueError('invalid native protective Close clock sample')

        if service == 'source.uuid4' and status == 'returned':
            view = document_plain_value(after, result)
            _shape(view, ('uuid',), 'UUID view')
            if not _hex(view['uuid'], 32):
                raise ValueError('original Close UUID view must preserve its actual hex')
        if service == 'source.public_funding_interval_response' and status == 'returned':
            validate_public_funding_interval_response(document_plain_value(after, result))
        if service == 'source.bitget_public_funding_rate_response' and status == 'returned':
            validate_bitget_public_funding_rate_response(document_plain_value(after,result))
        if _family is not None and service == 'source.telegram_credentials' and status == 'returned':
            if (type(result) is not dict or set(result) != {'document'}
                    or after_nodes[result['document']]['type'] != 'tuple'):
                raise ValueError('recovery credentials require their opaque tuple view')
            slots = after_nodes[result['document']]['items']
            labels = ('telegram_token', 'telegram_chat_id')
            if len(slots) != len(labels) or any(type(slot) is not dict or slot.get('kind') != 'secret'
                    or slot.get('role') not in (label + ':present', label + ':absent')
                    for slot, label in zip(slots, labels)):
                raise ValueError('recovery credentials must remain position-bound opaque slots')
        if _family is not None and service == 'source.now_utc' and status == 'returned':
            from datetime import datetime, timezone
            view = document_plain_value(after, result)
            _shape(view, ('utc_datetime',), 'native recovery UTC clock view')
            text = view['utc_datetime']
            if type(text) is not str or len(text) > 40:
                raise ValueError('invalid recovery UTC datetime view')
            parsed = datetime.fromisoformat(text)
            if parsed.tzinfo is None or parsed.utcoffset() != timezone.utc.utcoffset(parsed) or parsed.isoformat() != text:
                raise ValueError('recovery clock requires its actual canonical UTC datetime')
        if _family is not None and service == 'source.time_time' and status == 'returned':
            if type(result) is not float or not math.isfinite(result) or result < 0:
                raise ValueError('recovery native epoch clock requires a finite float')
    return value


def validate_close_graph_pair(request, completion, *, _family=None):
    request, completion = (validate_close_graph_event(item, _family=_family) for item in (request, completion))
    variable = {'phase', 'record_id', 'observation', 'outcome', 'document_after',
                'document_after_sha256', 'close_records', 'leaf_records',
                'leaf_capture_failures', 'graph_capture_failures', 'protective_dispatch', 'fair_dispatch'}
    if (request['phase'] != 'request' or completion['phase'] != 'completion'
            or not _same({k: v for k, v in request.items() if k not in variable},
                         {k: v for k, v in completion.items() if k not in variable})):
        raise ValueError('original close completion differs from its exact request')
    before, after = request['observation']['monotonic_ns'], completion['observation']['monotonic_ns']
    if before is not None and after is not None and after < before:
        raise ValueError('original close completion precedes its request')
    dispatch = completion.get('protective_dispatch') or completion.get('fair_dispatch')
    if dispatch is not None and (before is None or after is None or not
            before / 1_000_000_000 <= dispatch['sample_monotonic'] <= after / 1_000_000_000):
        raise ValueError('protective SDK dispatch sample outside its native call interval')
    if (request['request']['service'] == 'clock.mexc_fair_price_final_monotonic'
            and completion['outcome']['status'] == 'returned'):
        checked_at = document_parts(completion['document_after'], after=True)[3]
        if before is None or after is None or not before / 1_000_000_000 <= checked_at <= after / 1_000_000_000:
            raise ValueError('Fair-Price final clock outside its native call interval')
    return request, completion


def _physical_root_operands(family, before, operands, kwargs, event):
    facts = event['close_invocation']['caller_facts']
    if event['scope']['mode'] != 'LIVE':
        raise ValueError('physical roots require actual FUTREND LIVE')
    layout = family['physical_layout']
    nodes = {node['id']: node for node in before['documents']}
    options = nodes[kwargs['document']]['items']
    if not operands or type(operands[0]) is not dict or operands[0].get('kind') != 'host':
        raise ValueError('physical root host is unavailable')
    if layout == 'partial_tp':
        if len(operands) != 11 or [item[0] for item in options] != ['services']:
            raise ValueError('physical partial root arity/keyword differs')
        service = options[0][1]
        if service is not None and (type(service) is not dict or service.get('kind') != 'services'):
            raise ValueError('physical partial services are not native references')
        expected = [facts['symbol'].split('/')[0], facts['row'],
            *(facts[key] for key in ('curr','move_pct','pnl_pct_margin','entry','liq_price','margin','lev','pos_type'))]
        actual = [document_plain_value(before, item) for item in operands[1:]]
    elif layout == 'partial_recovery':
        if (len(operands) != 5 or options or type(operands[1]) is not dict
                or operands[1].get('kind') != 'services'):
            raise ValueError('physical partial recovery root operands differ')
        expected = [facts['symbol'].split('/')[0], facts['row'], facts['curr']]
        actual = [document_plain_value(before, item) for item in operands[2:]]
    elif layout in ('offline','cash_entry','open_funding_entry'):
        if len(operands) != 3 or options:
            raise ValueError('physical offline root operands differ')
        expected = [facts['symbol'].split('/')[0], facts['row']]
        actual = [document_plain_value(before, item) for item in operands[1:]]
    else:
        raise ValueError('unsupported closed physical root layout')
    if not _same(actual, expected) or event['request']['state_generation'] != facts['row'].get('entry_id'):
        raise ValueError('physical root operands differ from actual original invocation')


def _physical_state_operands(service, before, args, kwargs, event):
    from trading.futures_physical_close_pending import (FIELD, REPORT_FIELD,
        initialize_physical_pending, stage_terminal_fragment, validate_reporting_intent,
        _bind_reporting_snapshot, clear_zero_terminal_reporting_intent)
    values, options = document_plain_value(before,args), document_plain_value(before,kwargs)
    if (type(values) is not list or type(options) is not dict
            or type(options.get('expected_row')) is not dict):
        raise ValueError('physical CAS lacks original immutable preimage')
    row=options['expected_row']; facts=event['close_invocation']['caller_facts']
    base=facts['symbol'].split('/')[0]
    if not values or values[0]!=base or row.get('entry_id')!=event['request']['state_generation']:
        raise ValueError('physical CAS symbol/generation differs')
    scope = row.get(FIELD,{}).get('scope')
    if service == 'state.physical_initialize':
        if (len(values)!=2 or set(options)!={'expected_row','require_carrier_absent'}
                or options['require_carrier_absent'] is not True or FIELD in row
                or type(values[1]) is not dict or set(values[1])!={FIELD}):
            raise ValueError('physical initial CAS is not absence-bound')
        carrier=values[1][FIELD]
        if type(carrier) is not dict:
            raise ValueError('initial physical carrier is unavailable')
        scope=carrier.get('scope')
        _physical_scope_matches(scope,event['scope'])
        expected=initialize_physical_pending(row, symbol=base,scope=scope,
            contract_size=carrier.get('contract_size'),bot_name='FUTREND',mode_is_sim=False,runtime_scope=scope)
    else:
        _physical_scope_matches(scope,event['scope'])
        if (set(options)!=({'expected_row','expected_carrier_revision','zero_evidence','runtime_scope'}
                            if service=='state.physical_zero_terminal' else {'expected_row','expected_carrier_revision'})
                or type(options.get('expected_carrier_revision')) is not int
                or options['expected_carrier_revision']!=row.get(FIELD,{}).get('revision')):
            raise ValueError('physical CAS revision/preimage differs')
        if service=='state.physical_zero_terminal':
            if len(values)!=1 or not _same(options['runtime_scope'],scope):
                raise ValueError('zero terminal CAS scope/arity differs')
            clear_zero_terminal_reporting_intent(row,expected_revision=options['expected_carrier_revision'],
                zero_evidence=options['zero_evidence'],bot_name='FUTREND',mode_is_sim=False,symbol=base,runtime_scope=scope)
            return
        if len(values)!=2 or type(values[1]) is not dict:
            raise ValueError('physical CAS patch is unavailable')
        patch=values[1]
        if service=='state.physical_reporting':
            if set(patch)!={REPORT_FIELD} or row.get(REPORT_FIELD) is not None:
                raise ValueError('physical report creation cannot replace retained intent')
            marker=validate_reporting_intent(patch[REPORT_FIELD],row=row)
            _bind_reporting_snapshot({'reporting_snapshot':marker['reporting_snapshot']},row,
                                     origin=marker['basis'],kind=marker['kind'])
            expected=patch
        elif service=='state.physical_observation':
            observed=patch.get('partial_exit_observed_filled')
            if (set(patch)!={'partial_exit_observed_filled'} or type(observed) not in (int,float)
                    or not math.isfinite(observed) or observed<0
                    or type(row.get('partial_exit_observed_filled')) not in (int,float)
                    or observed<row['partial_exit_observed_filled']):
                raise ValueError('physical partial observation regresses or changes another field')
            expected=patch
        elif service=='state.physical_checkpoint':
            carrier=patch.get(FIELD)
            if type(carrier) is not dict or type(carrier.get('fragments')) is not list or not carrier['fragments']:
                raise ValueError('physical checkpoint lacks appended actual fragment')
            execution=carrier['fragments'][-1]
            expected=stage_terminal_fragment(row, expected_revision=options['expected_carrier_revision'],
                execution=execution,observed_remaining_contracts=execution['observed_remaining_contracts'],
                bot_name='FUTREND',mode_is_sim=False,symbol=base,runtime_scope=scope)
            if execution['kind']=='partial':
                expected.update(break_even=True,partial_tp_blocked_min_notional=False,partial_tp_blocked_min_notional_until=0.)
        else:
            raise ValueError('unsupported concrete physical CAS role')
    if not _same(values[1],expected):
        raise ValueError('physical CAS patch differs from canonical actual preimage transition')


def _physical_scope_matches(scope,capture_scope):
    if not _same(scope,{key:capture_scope[key] for key in ('bot','mode','venue','account_scope')}):
        raise ValueError('physical CAS scope differs from its actual native capture owner')


def _closed_cash_invocation_facts(facts,event,*,native=False):
    anchor=facts['anchor']
    if native:
        from core.futrend_native_terminal_v1 import validate_native_terminal_anchor_data
        if (type(facts['symbol']) is not str or not _SYMBOL.fullmatch(facts['symbol'])
                or type(anchor) is not dict or type(anchor.get('anchor_id')) is not int or anchor['anchor_id']<=0):
            raise ValueError('actual native terminal anchor caller facts differ')
        validated=validate_native_terminal_anchor_data({key:value for key,value in anchor.items() if key!='anchor_id'})
        if (validated['symbol']!=facts['symbol'].split('/')[0] or validated['position_type']!='LONG'
                or validated['scope_sha256']!=digest({key:event['scope'][key] for key in ('bot','mode','venue','account_scope')})):
            raise ValueError('actual native terminal anchor scope/symbol differs')
        return
    if (type(facts['symbol']) is not str or not _SYMBOL.fullmatch(facts['symbol'])
            or type(anchor) is not dict or type(anchor.get('anchor_id')) is not int or anchor['anchor_id']<=0
            or anchor.get('symbol')!=facts['symbol'].split('/')[0] or anchor.get('position_type')!='LONG'
            or type(anchor.get('entry_id')) is not str or not anchor['entry_id']
            or anchor.get('scope_sha256')!=digest({key:event['scope'][key] for key in ('bot','mode','venue','account_scope')})
            or not _hex(anchor.get('anchor_payload_sha256'),64) or not _hex(anchor.get('closing_plan_sha256'),64)):
        raise ValueError('actual immutable ClosedAnchor caller facts differ')


def _closed_cash_root_operands(before,operands,kwargs,event):
    nodes={node['id']:node for node in before['documents']}
    facts=event['close_invocation']['caller_facts']
    if (len(operands)!=3 or nodes[kwargs['document']]['items']
            or type(operands[0]) is not dict or operands[0].get('kind')!='host'
            or operands[1]!=facts['symbol'].split('/')[0]
            or not _same(document_plain_value(before,operands[2]),facts['anchor'])
            or event['request']['state_generation']!=facts['anchor']['entry_id']):
        raise ValueError('closed root operands differ from actual original anchor selection')


# Original source-born credential lifecycle. No lazy/reentrant fallback and no
# per-event source reads. Private birth references have the existing Cap/Recorder
# trust boundary; this is not an all-private-state hostile-Python sandbox.
import sys as _credential_sys
from types import FunctionType as _CredentialFunctionType, CodeType as _CredentialCodeType, ModuleType as _CredentialModuleType
from trading.native_training_qualification import _origin as _credential_origin
import builtins as _credential_builtins
_credential_native_entries = (
    ('type',_credential_builtins.type),('len',_credential_builtins.len),
    ('any',_credential_builtins.any),('zip',_credential_builtins.zip),
    ('ValueError',_credential_builtins.ValueError),('getattr',_credential_builtins.getattr),
    ('str',_credential_builtins.str),('bool',_credential_builtins.bool),
    ('vars',_credential_builtins.vars),('tuple',_credential_builtins.tuple),
    ('globals',_credential_builtins.globals),('dict',_credential_builtins.dict),
    ('set',_credential_builtins.set),('object',_credential_builtins.object),
    ('callable',_credential_builtins.callable))
_CREDENTIAL_CALLER_NATIVE = (_credential_builtins.type,_credential_builtins.len,
    _credential_builtins.any,_credential_builtins.zip,_credential_builtins.ValueError,
    _credential_builtins.getattr,_credential_builtins.str,_credential_builtins.bool,
    _credential_native_entries,_credential_builtins.globals(),_credential_builtins.__dict__,
    _CredentialFunctionType)
(_native_type,_native_len,_native_any,_native_zip,_native_error,
 _native_getattr,_native_str,_native_bool,_native_entries,
 _native_caller_namespace,_native_builtin_namespace,_native_function_type) = _CREDENTIAL_CALLER_NATIVE
for _native_name,_native_value in _native_entries:
    if (_native_caller_namespace.get(_native_name,_native_value) is not _native_value
            or _native_builtin_namespace.get(_native_name) is not _native_value):
        raise _native_error('actual credential caller scalar dispatch changed at lifecycle birth')
_credential_source_module = _credential_sys.modules['trading.original_persistence_receipts']
if _native_type(_credential_source_module) is not _CredentialModuleType:
    raise _native_error('original credential lifecycle module type required')
_credential_factory_candidate = _credential_builtins.vars(_credential_source_module).get('_create_credential_scope_lifecycle')
if (_native_type(_credential_source_module.__name__) is not str
        or _credential_source_module.__name__ != 'trading.original_persistence_receipts'
        or _native_type(_credential_source_module.__file__) is not str
        or _native_type(_credential_factory_candidate) is not _CredentialFunctionType
        or _native_type(_credential_factory_candidate.__module__) is not str
        or _native_type(_credential_factory_candidate.__qualname__) is not str
        or _credential_factory_candidate.__module__ != 'trading.original_persistence_receipts'
        or _credential_factory_candidate.__qualname__ != '_create_credential_scope_lifecycle'
        or _credential_factory_candidate.__defaults__ is not None
        or _credential_factory_candidate.__kwdefaults__ is not None
        or _credential_factory_candidate.__closure__ is not None):
    raise _native_error('original credential lifecycle factory metadata required')
_credential_factory, _credential_factory_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if _credential_factory is not _credential_factory_candidate:
    raise _native_error('original credential lifecycle factory alias changed')
_credential_factory_code = _credential_factory.__code__
_credential_factory_globals = _credential_factory.__globals__
_credential_generated_codes = _credential_builtins.tuple(code for code in _credential_factory_code.co_consts
    if _native_type(code) is _CredentialCodeType and code.co_name == 'gateway')
if _native_len(_credential_generated_codes) != 1:
    raise _native_error('original credential lifecycle gateway code required')
_credential_gateway = _credential_factory()
_credential_factory_post, _credential_factory_post_source = _credential_origin(
    'trading.original_persistence_receipts', '_create_credential_scope_lifecycle')
if (_credential_factory_post is not _credential_factory
        or _credential_factory.__code__ is not _credential_factory_code
        or _credential_factory.__globals__ is not _credential_factory_globals
        or _credential_factory.__defaults__ is not None or _credential_factory.__kwdefaults__ is not None
        or _credential_factory.__closure__ is not None
        or _credential_factory_post_source.sha256 != _credential_factory_source.sha256
        or _native_type(_credential_gateway) is not _CredentialFunctionType
        or _credential_gateway.__code__ is not _credential_generated_codes[0]
        or _credential_gateway.__globals__ is not _credential_factory_globals
        or _credential_gateway.__defaults__ is not None or _credential_gateway.__kwdefaults__ is not None
        or _credential_gateway.__closure__ is None):
    raise _native_error('original credential lifecycle factory/gateway changed')
_CREDENTIAL_SOURCE_LIFECYCLE = (_credential_gateway, _credential_gateway.__code__,
    _credential_gateway.__globals__, _credential_builtins.tuple(cell.cell_contents for cell in _credential_gateway.__closure__))
