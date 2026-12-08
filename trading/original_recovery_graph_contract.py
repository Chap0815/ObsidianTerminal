"""Schema 6 recovery graphs, distinct from close and startup-read evidence.

The document/ledger envelope is shared with schema 5. Its historical
close_invocation/close_records field names do not change the recovery domain.
"""
import math



from trading import original_close_graph_contract as _shared

RECOVERY_GRAPH_SCHEMA = 6
RECOVERY_GRAPH_KIND = 'original_recovery_graph_event_v1'
ROOT_SERVICE = 'host.handle_exit_recovery_gate'
FALSE_FIELDS = _shared.FALSE_FIELDS
EXCHANGE_SERVICES = _shared.EXCHANGE_SERVICES
document_parts = _shared.document_parts
document_plain_value = _shared.document_plain_value
build_recovery_graph_request = _shared.build_close_graph_request

# This set is closed. Each event also retains the actual callable manifest,
# receiver, document identities, invocation, generation and parent digest.
RECOVERY_ATTRIBUTES = frozenset('''
_record_offline_close _retry_pending_partial_accounting _heal_futures_entry_price_basis
_durable_contract_size_evidence _offline_accounting_retry_due _defer_offline_accounting_retry
_persist_offline_accounting_replay _estimate_futures_close_fee_usdt
_offline_trade_future_ceiling_ms _aggregate_futures_reduce_trades
_find_futures_external_close_price _futures_close_fee_is_known
_reconcile_hedge_mode_or_none
_find_order_by_client_id _order_client_id_matches _order_from_recovery_trades
_order_request_conflicts extract_or_estimate_futures_fee fetch_open_position
funding_amount_is_plausible normalize_pending_accounting_items strict_order_snapshot_equal
validated_pending_partial_accounting_item record_api_error try_consume_api_call
'''.split())
RECOVERY_GRAPH_SERVICES = frozenset({
    *(_shared.CLOSE_GRAPH_SERVICES - {_shared.ROOT_SERVICE, 'policy.close_inner', 'host._close_inner'}),
    ROOT_SERVICE, 'host._record_offline_close', 'host._retry_pending_partial_accounting',
    'state.update_many', 'state.update', 'state.remove', 'resolve.host.C', 'resolve.state.get',
    'source.now_utc', 'source.time_time', 'source.telegram_credentials',
    *('service.' + name for name in RECOVERY_ATTRIBUTES),
    *('resolve.service.' + name for name in RECOVERY_ATTRIBUTES),
})
FAMILY = {
    'name': 'recovery', 'schema': RECOVERY_GRAPH_SCHEMA, 'kind': RECOVERY_GRAPH_KIND,
    'root': ROOT_SERVICE, 'caller_kind': 'private_exit_recovery',
    'facts': ('symbol', 'row'), 'root_arity': 4, 'services': RECOVERY_GRAPH_SERVICES,
    'fixed': {ROOT_SERVICE: ('trading.futrend_flow_helpers', 'handle_futrend_exit_recovery_gate'),
              'host._record_offline_close': ('core.futures_bot_reconcile', 'FuturesReconcileMixin._record_offline_close'),
              'host._retry_pending_partial_accounting': ('core.futures_bot_exits', 'FuturesExitsMixin._retry_pending_partial_accounting'),
              'source.telegram_credentials': ('trading.original_recovery_capture', '_native_imports')},
}
FAMILY['fixed']['source.now_utc'] = ('core.clock', 'now_utc')
FAMILY['fixed']['source.time_time'] = ('time', 'time')


def validate_recovery_graph_event(value):
    return _shared.validate_close_graph_event(value, _family=FAMILY)


def validate_recovery_graph_pair(request, completion):
    return _shared.validate_close_graph_pair(request, completion, _family=FAMILY)


PHYSICAL_FAMILIES = {
    'physical_partial': dict(name='physical_partial', schema=7,
        kind='original_futrend_physical_partial_graph_event_v1',
        root='host.physical_partial_tp', caller_kind='private_partial_tp',
        facts=('symbol','row','curr','move_pct','pnl_pct_margin','entry','liq_price','margin','lev','pos_type'),
        physical_layout='partial_tp', root_arity=11,
        fixed={'host.physical_partial_tp': ('trading.futures_partial_exit_policy','execute_futures_partial_tp')}),
    'physical_partial_recovery': dict(name='physical_partial_recovery', schema=8,
        kind='original_futrend_physical_partial_recovery_graph_event_v1',
        root='host.physical_partial_recovery', caller_kind='private_partial_recovery',
        facts=('symbol','row','curr'), physical_layout='partial_recovery', root_arity=5,
        fixed={'host.physical_partial_recovery': ('trading.futrend_close_policy','recover_futrend_pending_partial_exit')}),
    'physical_offline': dict(name='physical_offline', schema=9,
        kind='original_futrend_physical_offline_graph_event_v1',
        root='host.physical_offline', caller_kind='private_physical_offline',
        facts=('symbol','row'), physical_layout='offline', root_arity=3,
        fixed={'host.physical_offline': ('trading.futrend_close_policy','reconcile_futrend_physical_offline')}),
}
for _physical_family in PHYSICAL_FAMILIES.values():
    _physical_family['services'] = frozenset({
        *(_shared.CLOSE_GRAPH_SERVICES - {_shared.ROOT_SERVICE}),
        *(RECOVERY_GRAPH_SERVICES - {ROOT_SERVICE}), _physical_family['root']})


def physical_family(name):
    if type(name) is not str or name not in PHYSICAL_FAMILIES:
        raise ValueError('unsupported concrete FUTREND physical graph family')
    return PHYSICAL_FAMILIES[name]


def validate_physical_graph_event(value):
    if type(value) is not dict:
        raise ValueError('physical graph event must be a mapping')
    matches = [family for family in PHYSICAL_FAMILIES.values() if family['kind'] == value.get('kind')]
    if len(matches) != 1:
        raise ValueError('unsupported concrete physical event kind')
    return _shared.validate_close_graph_event(value, _family=matches[0])


def validate_physical_graph_pair(request, completion):
    first = validate_physical_graph_event(request)
    family = next(f for f in PHYSICAL_FAMILIES.values() if f['kind'] == first['kind'])
    return _shared.validate_close_graph_pair(first, completion, _family=family)


CASH_FAMILY=dict(name='cash_worker',schema=10,kind='original_futrend_cash_maintenance_graph_event_v1',
    root='host.advance_cash_entry',caller_kind='private_cash_maintenance',facts=('symbol','row'),root_arity=3,
    physical_layout='cash_entry',fixed={'host.advance_cash_entry':
        ('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')},
    services=frozenset({'host.advance_cash_entry',
        'service.try_consume_api_call','service.record_api_error',
        'exchange.request_position_activity','exchange.request_position_funding',
        'clock.availability_time_interval_ms','clock.monotonic_ns'}))


def cash_family():
    return CASH_FAMILY


def validate_cash_graph_event(value):
    result=_shared.validate_close_graph_event(value,_family=CASH_FAMILY)
    if result['scope']['mode']!='LIVE' or result['close_invocation']['caller_facts']['row'].get('position_type')!='LONG':
        raise ValueError('cash source graph requires actual original FUTREND LIVE LONG scope')
    if result['request']['service'] in ('service.try_consume_api_call','service.record_api_error'):
        _cash_budget_operands(result)
    return result


def validate_cash_graph_pair(request,completion):
    validate_cash_graph_event(request);validate_cash_graph_event(completion)
    return _shared.validate_close_graph_pair(request,completion,_family=CASH_FAMILY)


def _cash_budget_operands(event):
    before=event['document_before']
    _,args,kwargs,_=_shared.document_parts(before)
    values=_shared.document_plain_value(before,args);options=_shared.document_plain_value(before,kwargs)
    if not values or values[0] not in ('position_activity_read','fetch_funding_history'):
        raise ValueError('cash admission/error endpoint differs from original collector')
    service=event['request']['service']
    if service=='service.try_consume_api_call':
        if (len(values)!=1 or options!={'return_reservation':True}
                or options.get('return_reservation') is not True):
            raise ValueError('cash admission requires its actual reservation return mode')
        if event['phase']=='completion' and event['outcome']['status']=='returned':
            from trading.original_service_dto import validate_service_response_packet
            _,_,_,returned=_shared.document_parts(event['document_after'],after=True)
            validate_service_response_packet(service,_shared.document_plain_value(event['document_after'],returned),options)
    else:
        from trading.original_service_dto import validate_service_response_packet
        if len(values)!=2 or options:
            raise ValueError('cash error attribution requires its original endpoint/reservation')
        validate_service_response_packet('service.try_consume_api_call',values[1],{'return_reservation':True})


CLOSED_CASH_FAMILY=dict(name='closed_cash_worker',schema=11,
    kind='original_futrend_closed_cash_maintenance_graph_event_v1',root='host.advance_closed_cash_anchor',
    caller_kind='private_closed_cash_maintenance',facts=('symbol','anchor'),root_arity=3,
    closed_cash_layout=True,fixed={'host.advance_closed_cash_anchor':
        ('trading.futrend_closed_cash_maintenance','_advance_futrend_closed_cash_anchor')},
    services=frozenset((CASH_FAMILY['services']-{'host.advance_cash_entry'})|{'host.advance_closed_cash_anchor'}))


def closed_cash_family():return CLOSED_CASH_FAMILY


def validate_closed_cash_graph_event(value):
    result=_shared.validate_close_graph_event(value,_family=CLOSED_CASH_FAMILY)
    if result['scope']['mode']!='LIVE':raise ValueError('ClosedAnchor graph requires actual FUTREND LIVE')
    if result['request']['service'] in ('service.try_consume_api_call','service.record_api_error'):
        _cash_budget_operands(result)
    return result


def validate_closed_cash_graph_pair(request,completion):
    validate_closed_cash_graph_event(request);validate_closed_cash_graph_event(completion)
    return _shared.validate_close_graph_pair(request,completion,_family=CLOSED_CASH_FAMILY)


# Native terminal anchors have their own actual caller/root and wire profile.
# Legacy Family11 and its budget/History/SQL-ACK contracts remain unchanged.
NATIVE_CLOSED_CASH_FAMILY=dict(name='native_closed_cash_worker', schema=15,
    kind='original_futrend_native_closed_cash_maintenance_graph_event_v1',
    root='host.advance_native_closed_cash_anchor', caller_kind='private_closed_cash_maintenance',
    facts=('symbol','anchor'), root_arity=3, closed_cash_layout=True, native_closed_layout=True,
    fixed={'host.advance_native_closed_cash_anchor':
        ('trading.futrend_native_terminal_late_maintenance','_advance_futrend_native_closed_cash_anchor')},
    services=frozenset(('host.advance_native_closed_cash_anchor','service.try_consume_api_call',
        'service.record_api_error','exchange.request_position_activity','clock.availability_time_interval_ms')))


def native_closed_cash_family():
    return NATIVE_CLOSED_CASH_FAMILY


def validate_native_closed_cash_graph_event(value):
    result=_shared.validate_close_graph_event(value,_family=NATIVE_CLOSED_CASH_FAMILY)
    if result['scope']['mode']!='LIVE' or result['scope']['venue']!='mexc':
        raise ValueError('Native closed graph requires actual FUTREND LIVE MEXC')
    if result['request']['service'] in ('service.try_consume_api_call','service.record_api_error'):
        before=result['document_before']
        _,args,kwargs,_=_shared.document_parts(before)
        values=_shared.document_plain_value(before,args);options=_shared.document_plain_value(before,kwargs)
        # UID raw responses stay in their original dedicated wire witness, not this graph.
        if not values or values[0] not in ('position_activity_read','fetch_funding_history','fetch_account_uid'):
            raise ValueError('native closed admission/error endpoint differs from original stream')
        service=result['request']['service']
        from trading.original_service_dto import validate_service_response_packet
        if service=='service.try_consume_api_call':
            if len(values)!=1 or options!={'return_reservation':True} or options.get('return_reservation') is not True:
                raise ValueError('native closed admission requires original reservation return mode')
            if result['phase']=='completion' and result['outcome']['status']=='returned':
                _,_,_,returned=_shared.document_parts(result['document_after'],after=True)
                validate_service_response_packet(service,_shared.document_plain_value(result['document_after'],returned),options)
        else:
            if len(values)!=2 or options:
                raise ValueError('native closed error attribution requires original endpoint/reservation')
            validate_service_response_packet('service.try_consume_api_call',values[1],{'return_reservation':True})
    return result


def validate_native_closed_cash_graph_pair(request,completion):
    validate_native_closed_cash_graph_event(request);validate_native_closed_cash_graph_event(completion)
    return _shared.validate_close_graph_pair(request,completion,_family=NATIVE_CLOSED_CASH_FAMILY)


# A Source20-capable original batchless call is distinct from legacy Cash10.
# Snapshot/stream provenance is proved only by its later executing port frame.
CURRENT_CASH_STREAM_FAMILY=dict(name='current_cash_stream_worker',schema=16,
    kind='original_futrend_current_cash_stream_graph_event_v1',root='host.advance_current_cash_stream',
    caller_kind='private_cash_maintenance',facts=('symbol','row'),root_arity=3,
    physical_layout='cash_entry',fixed={'host.advance_current_cash_stream':
        ('trading.futrend_cash_maintenance','_advance_futrend_cash_entry')},
    services=frozenset(('host.advance_current_cash_stream','service.try_consume_api_call',
        'service.record_api_error','exchange.request_position_activity','clock.availability_time_interval_ms',
        'clock.monotonic_ns')))


def current_cash_stream_family():
    return CURRENT_CASH_STREAM_FAMILY


def validate_current_cash_stream_graph_event(value):
    result=_shared.validate_close_graph_event(value,_family=CURRENT_CASH_STREAM_FAMILY)
    scope=result['scope'];row=result['close_invocation']['caller_facts']['row']
    from trading.futures_physical_close_pending import FIELD,validate_physical_pending
    if (type(scope.get('scope_version')) is not int or scope['scope_version']!=2
            or scope['mode']!='LIVE' or scope['venue']!='mexc'
            or type(row.get(FIELD)) is not dict or row[FIELD].get('batch') is not None):
        raise ValueError('current stream root requires its original Scope2 batchless LIVE MEXC input')
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name='FUTREND',mode_is_sim=False,
        symbol=result['close_invocation']['caller_facts']['symbol'],
        runtime_scope={key:scope[key] for key in ('bot','mode','venue','account_scope')})
    if carrier['position_type']!='LONG' or carrier['batch'] is not None:
        raise ValueError('current stream root input carrier differs')
    service=result['request']['service']
    if service in ('service.try_consume_api_call','service.record_api_error'):
        before=result['document_before'];_,args,kwargs,_=_shared.document_parts(before)
        values=_shared.document_plain_value(before,args);options=_shared.document_plain_value(before,kwargs)
        if not values or values[0] not in ('position_activity_read','fetch_funding_history','fetch_account_uid'):
            raise ValueError('current stream admission/error endpoint differs')
        from trading.original_service_dto import validate_service_response_packet
        if service=='service.try_consume_api_call':
            if len(values)!=1 or options!={'return_reservation':True} or options.get('return_reservation') is not True:
                raise ValueError('current stream admission requires original reservation return mode')
            if result['phase']=='completion' and result['outcome']['status']=='returned':
                _,_,_,returned=_shared.document_parts(result['document_after'],after=True)
                validate_service_response_packet(service,_shared.document_plain_value(result['document_after'],returned),options)
        else:
            if len(values)!=2 or options:
                raise ValueError('current stream error attribution requires original endpoint/reservation')
            validate_service_response_packet('service.try_consume_api_call',values[1],{'return_reservation':True})
    return result


def validate_current_cash_stream_graph_pair(request,completion):
    validate_current_cash_stream_graph_event(request);validate_current_cash_stream_graph_event(completion)
    return _shared.validate_close_graph_pair(request,completion,_family=CURRENT_CASH_STREAM_FAMILY)


MONITOR_ROW_FAMILY = dict(name='monitor_row', schema=17,
    kind='original_futrend_monitor_row_graph_event_v1', root='host.monitor_row',
    caller_kind='private_monitor_row', facts=('symbol','row'), root_arity=3,
    monitor_row_layout=True, physical_layout='monitor_row',
    fixed={
        'host.monitor_row':('core.trend_futures_bot','TrendFuturesBot._monitor_heal_position'),
        'host.heal_provisional_position':('core.trend_futures_bot','TrendFuturesBot._heal_provisional_position'),
        'host.protect_unpriced_position':('core.futures_bot_exits','_protect_unpriced_futures_position'),
        'host.fetch_exchange_position':('core.trend_futures_bot','TrendFuturesBot._fetch_exchange_position'),
        'host.monitor_close':('core.trend_futures_bot','TrendFuturesBot._close_position'),
        'service.heal_entry_price_basis':('core.futures_bot_reconcile','_heal_futures_entry_price_basis'),
        'service.finite_float_or_none':('core.trend_futures_bot','TrendFuturesBot._finite_float_or_none'),
        'service.futures_contract_size_or_none':('core.trend_futures_bot','TrendFuturesBot._heal_provisional_position.<locals>.<lambda>'),
        'service.fetch_open_position':('bot_utils.futures_order','fetch_open_position'),
        'service.fetch_mexc_liquidation_mark':('config.exchange_config','safe_fetch_mexc_liquidation_mark'),
        'exchange.fetch_mexc_fair_price':('ccxt.base.exchange','Exchange.fetch2'),
        'clock.mexc_fair_price_now_ms':('core.clock','now_ms'),
        'service.update_many_if_current':('bot_utils.trade_state','update_many_if_current'),
        'service.remove_with_restore_fields':('bot_utils.trade_state','remove_with_restore_fields'),
        'service.strict_order_snapshot_equal':('bot_utils.order_utils','strict_order_snapshot_equal'),
        'service.extract_or_estimate_futures_fee':('bot_utils.futures_order','extract_or_estimate_futures_fee'),
        'service.normalize_pending_accounting_items':('bot_utils.trade_state','normalize_pending_accounting_items'),
        'service._order_request_conflicts':('bot_utils.futures_order','_order_request_conflicts'),
        'service._order_client_id_matches':('bot_utils.futures_order','_order_client_id_matches'),
        'service._order_from_recovery_trades':('bot_utils.futures_order','_order_from_recovery_trades'),
        'host.C':('core.futures_bot','FuturesBot.C'),
        'state.get':('bot_utils.trade_state','TradeState.get')},
    bound_services=('host.heal_provisional_position','host.fetch_exchange_position','host.monitor_close',

                     'host.C','state.get','exchange.fetch_mexc_fair_price'),
    services=frozenset((
        'host.monitor_row','host.heal_provisional_position','host.protect_unpriced_position',
        'host.fetch_exchange_position','host.monitor_close','host.C','state.get',
        'resolve.service.finite_float_or_none','service.finite_float_or_none','service.futures_contract_size_or_none',
        'service.heal_entry_price_basis','service.fetch_open_position','service.fetch_mexc_liquidation_mark',
        'exchange.fetch_mexc_fair_price','clock.monotonic_ns','clock.mexc_fair_price_now_ms',

        'clock.mexc_fair_price_final_monotonic',
        'service.update_many_if_current','service.remove_with_restore_fields',
        'service.strict_order_snapshot_equal','service.extract_or_estimate_futures_fee',
        'service.normalize_pending_accounting_items','service._order_request_conflicts',
        'service._order_client_id_matches','service._order_from_recovery_trades',
        'service._find_order_by_client_id','service.try_consume_api_call','service.record_api_error',
        'resolve.host.ex','resolve.host.state','context.factory','context.enter','context.exit',
        'exchange.fetch_positions','exchange.fetch_order','exchange.fetch_my_trades','exchange.fetch_orders',
        'exchange.fetch_open_orders','exchange.fetch_closed_orders','exchange.fetch_canceled_orders',
        'exchange.contractPrivateGetOrderExternalSymbolExternalOid')))


def monitor_row_family():
    return MONITOR_ROW_FAMILY


def validate_monitor_row_graph_event(value):
    result = _shared.validate_close_graph_event(value, _family=MONITOR_ROW_FAMILY)
    inv = result['close_invocation']; facts = inv['caller_facts']; row = facts['row']
    if (result['scope']['mode'] != 'LIVE' or inv['parent_invocation_id'] is not None
            or inv['parent_invocation_sha256'] is not None
            or not (row.get('provisional') is True or row.get('entry_price_unverified') is True)
            or result['request']['state_generation'] != row.get('entry_id')):
        raise ValueError('monitor row must originate at its own actual provisional monitor turn')
    service = result['request']['service']; before = result['document_before']
    nodes, args, kwargs, _ = _shared.document_parts(before)
    operands = nodes[args['document']]['items']
    options = _shared.document_plain_value(before, kwargs)
    base = facts['symbol'].split('/')[0]
    # Decode only DATA subtrees: original Host/Exchange/State/context
    # descriptors intentionally cannot pass the shared plain-value codec.
    if service in ('host.monitor_row','host.protect_unpriced_position','service.heal_entry_price_basis'):
        if (len(operands) != 3 or type(operands[0]) is not dict
                or set(operands[0]) != {'native_ref','kind','role'} or operands[0]['kind'] != 'host'
                or operands[1] != base
                or not _shared._same(_shared.document_plain_value(before,operands[2]),row) or options):
            raise ValueError('monitor row original host/base/generation operands differ')
    elif service == 'host.heal_provisional_position':
        values = _shared.document_plain_value(before,args)
        if len(values) != 2 or values[0] != base or not _shared._same(values[1],row) or options:
            raise ValueError('monitor healer does not bind its actual row')
    elif service == 'host.fetch_exchange_position':
        values = _shared.document_plain_value(before,args)
        if values != [facts['symbol'],'LONG'] or options:
            raise ValueError('provisional position lookup differs from original LONG request')
    elif service == 'service.fetch_open_position':
        if (len(operands) != 2 or type(operands[0]) is not dict
                or set(operands[0]) != {'native_ref','kind','role'} or operands[0]['kind'] != 'exchange'
                or operands[1] != facts['symbol'] or options not in (
                    {'expected_position_side':row['position_type'],'_api_endpoint_prefix':'entry_basis_positions_','_api_critical':True},
                    {'expected_position_side':row['position_type'],'_api_endpoint_prefix':'unpriced_liquidation_','_api_critical':True})
                or options.get('_api_critical') is not True):
            raise ValueError('monitor position lookup loses its original side or critical budget')
    elif service == 'service.fetch_mexc_liquidation_mark':
        if (result['scope']['venue'] != 'mexc' or 'scope_version' not in result['scope']
                or row.get('entry_price_unverified') is not True or len(operands) != 2
                or type(operands[0]) is not dict or set(operands[0]) != {'native_ref','kind','role'}
                or operands[0]['kind'] != 'exchange' or operands[1] != facts['symbol'] or options):
            raise ValueError('monitor Fair-Price read requires the actual unpriced MEXC subject')
    elif service == 'exchange.fetch_mexc_fair_price':
        values = _shared.document_plain_value(before,args)
        receiver = result['receiver']
        if (result['scope']['venue'] != 'mexc' or 'scope_version' not in result['scope']
                or row.get('entry_price_unverified') is not True
                or receiver is None or receiver['kind'] != 'exchange'
                or values != ['fair_price/{symbol}', ['contract','public'], 'GET',
                              {'symbol':base+'_USDT','maxRetriesOnFailure':0}]
                or type(values[3]['maxRetriesOnFailure']) is not int
                or options != {'config':{'cost':2}} or type(options['config']['cost']) is not int):
            raise ValueError('monitor Fair-Price SDK call differs from the actual public route')
    elif service in ('clock.monotonic_ns','clock.mexc_fair_price_now_ms','clock.mexc_fair_price_final_monotonic'):
        if operands or options:
            raise ValueError('monitor Fair-Price clocks take no operands')
    elif service == 'service.try_consume_api_call' and operands == ['unpriced_liquidation_fair_price']:
        deadline = options.get('deadline_monotonic')
        if (set(options) != {'critical','return_reservation','deadline_monotonic'}
                or options['critical'] is not True or options['return_reservation'] is not True
                or type(deadline) is not float or not math.isfinite(deadline) or deadline <= 0):
            raise ValueError('monitor Fair-Price budget requires the actual critical reservation deadline')
    elif service == 'service.extract_or_estimate_futures_fee':
        if (len(operands)!=4 or type(operands[0]) is not dict
                or set(operands[0])!={'native_ref','kind','role'} or operands[0]['kind']!='exchange'
                or operands[2]!=facts['symbol']):
            raise ValueError('monitor fee lookup loses its original exchange/subject')
        # The remaining order/price/fee operands are DATA, never owner refs.
        for token in operands[1:]:_shared.document_plain_value(before,token)
    elif service == 'host.C':
        values = _shared.document_plain_value(before,args)
        if values != ['LIQ_SAFETY_PCT',25.0] or options:
            raise ValueError('unpriced monitor config leaves its original safety key')
    elif service == 'service._find_order_by_client_id':
        if (len(operands)!=3 or type(operands[0]) is not dict
                or set(operands[0])!={'native_ref','kind','role'} or operands[0]['kind']!='exchange'
                or operands[1]!=facts['symbol'] or type(operands[2]) is not str or not 0<len(operands[2])<=256
                or options!={'expected_side':'buy' if row['position_type']=='LONG' else 'sell',
                    'expected_position_side':row['position_type'].lower(),'expected_reduce_only':False,
                    'exchange_id':result['scope']['venue']} or options.get('expected_reduce_only') is not False):
            raise ValueError('monitor CID lookup leaves its original entry subject')
    elif service == 'exchange.fetch_positions':
        values = _shared.document_plain_value(before,args)
        if values not in ([],[[facts['symbol']]]) or options:
            raise ValueError('monitor position fetch leaves scoped/global original shape')
    elif service == 'exchange.contractPrivateGetOrderExternalSymbolExternalOid':
        values = _shared.document_plain_value(before,args)
        if (len(values)!=1 or type(values[0]) is not dict or set(values[0])!={'symbol','external_oid'}
                or values[0]['symbol']!=base+'_USDT' or type(values[0]['external_oid']) is not str
                or not 0<len(values[0]['external_oid'])<=256 or options):
            raise ValueError('monitor external-order READ operands differ')
    elif service == 'service.futures_contract_size_or_none':
        if (len(operands)!=2 or type(operands[0]) is not dict
                or set(operands[0])!={'native_ref','kind','role'} or operands[0]['kind']!='exchange'
                or operands[1]!=facts['symbol'] or options):
            raise ValueError('monitor zero contract-size fallback lost its original exchange/subject')
    elif service == 'service.finite_float_or_none':
        values=_shared.document_plain_value(before,args)
        if len(values)!=1 or options:
            raise ValueError('monitor finite-float helper leaves its original unary DATA shape')
    elif service == 'state.get':
        values = _shared.document_plain_value(before,args)
        if values != [base] or options:
            raise ValueError('monitor State read leaves its actual subject')
    elif service in ('service.update_many_if_current','service.remove_with_restore_fields'):
        validate_monitor_heal_cas_request(result)
    elif service == 'host.monitor_close':
        values = _shared.document_plain_value(before,args)
        if (len(values) != 3 or values[0] != base or not _shared._same(values[1],row)
                or values[2] != 'Liq protection (unverified entry basis)'
                or row.get('entry_price_unverified') is not True):
            raise ValueError('monitor close is not the actual unpriced protective branch')
        if options:
            deadline = options.get('protective_mark_deadline')
            if (result['scope']['venue'] != 'mexc' or 'scope_version' not in result['scope']
                    or set(options) != {'protective_mark_deadline'} or type(deadline) is not float
                    or not math.isfinite(deadline) or not 0 < deadline < 2**63 / 1_000_000_000):
                raise ValueError('monitor close requires its native MEXC Fair-Price deadline')
    elif service.startswith('context.'):
        if result['context']['role'] != 'core.symbol_locks.close_lock':
            raise ValueError('monitor row cannot borrow an unrelated context')
        if service == 'context.factory':
            values = _shared.document_plain_value(before,args)
            if values != [base] or options != {'timeout':0.0,'bot_name':'FUTREND'}:
                raise ValueError('entry-basis lock request differs')
        else:
            expected_arity=1 if service=='context.enter' else 4
            if (len(operands)!=expected_arity or options or type(operands[0]) is not dict
                    or set(operands[0])!={'native_ref','kind','role'} or operands[0]['kind']!='context'):
                raise ValueError('monitor lock protocol requires its original context reference')
            if service=='context.exit':
                for token,kind in zip(operands[1:],('exception_type','exception','traceback')):
                    if token is not None and (type(token) is not dict
                            or set(token)!={'native_ref','kind','role'} or token['kind']!=kind):
                        raise ValueError('monitor lock exit lost its original exception reference')
    elif service in ('resolve.host.ex','resolve.host.state','resolve.service.finite_float_or_none'):
        # Shared validation binds the exact native owner kind/name and arity
        # (services: no default). Never decode that native owner as DATA.
        pass
    else:
        # All remaining service operands were and remain plain DATA. The
        # actual bound Self is a separate, validated receiver descriptor.
        _shared.document_plain_value(before,args)
    if result['phase']=='completion' and result['outcome']['status']=='returned':
        _,_,_,returned=_shared.document_parts(result['document_after'],after=True)
        if service == 'service.fetch_mexc_liquidation_mark' and returned is not None:
            after = result['document_after']
            values = _shared.document_plain_value(after,returned)
            if (type(returned) is not dict
                    or next(node['type'] for node in after['documents'] if node['id'] == returned['document']) != 'tuple'
                    or type(values) is not list or len(values) != 2
                    or any(type(item) is not float or not math.isfinite(item) or item <= 0 for item in values)):
                raise ValueError('monitor Fair-Price result must contain the real mark and deadline')
        elif service == 'clock.mexc_fair_price_final_monotonic':

            if type(returned) is not float or not math.isfinite(returned) or returned < 0:

                raise ValueError('monitor Fair-Price final clock must be native monotonic seconds')

        elif service == 'clock.mexc_fair_price_now_ms':
            if type(returned) is not float or not math.isfinite(returned) or returned <= 0:
                raise ValueError('monitor Fair-Price epoch sample must be positive milliseconds')
        elif service == 'clock.monotonic_ns':
            if type(returned) is not int or returned <= 0:
                raise ValueError('monitor Fair-Price monotonic sample must be native nanoseconds')
        elif service=='resolve.service.finite_float_or_none':
            if (type(returned) is not dict or set(returned)!={'native_ref','kind','role'}
                    or returned['kind']!='callable'):
                raise ValueError('monitor finite-float getter lost its native callable reference')
        elif service=='service.futures_contract_size_or_none':
            value=_shared.document_plain_value(result['document_after'],returned)
            if type(value) is not float or value!=0.0:
                raise ValueError('original provisional contract-size lambda must return its exact zero DATA')
        elif service=='service.finite_float_or_none':
            value=_shared.document_plain_value(result['document_after'],returned)
            if value is not None and type(value) is not float:
                raise ValueError('monitor finite-float helper returned nonnative DATA')
        if service in ('host.monitor_row','host.heal_provisional_position',
                'host.protect_unpriced_position','service.heal_entry_price_basis',
                'service.update_many_if_current','service.remove_with_restore_fields'):
            if type(_shared.document_plain_value(result['document_after'],returned)) is not bool:
                raise ValueError('monitor row must retain its original Boolean result')
    return result


def validate_monitor_heal_cas_request(event):
    """Closed original State mutations, not accounting/physical authority."""
    if (type(event) is not dict or event.get('kind') != MONITOR_ROW_FAMILY['kind']
            or event.get('phase') not in ('request','completion')):
        raise ValueError('actual monitor row State request required')
    before=event['document_before']; nodes,args,kwargs,_=_shared.document_parts(before)
    operands=nodes[args['document']]['items']
    options=_shared.document_plain_value(before,kwargs); facts=event['close_invocation']['caller_facts']
    row=facts['row']; base=facts['symbol'].split('/')[0]; service=event['request']['service']
    if (len(operands)<3 or type(operands[0]) is not dict
            or set(operands[0])!={'native_ref','kind','role'} or operands[0]['kind']!='state'
            or operands[1]!=base):
        raise ValueError('monitor heal cannot borrow another State/subject')
    if service=='service.remove_with_restore_fields':
        if (len(operands)!=3 or _shared.document_plain_value(before,operands[2])!={}
                or options!={'expected_row':row}):
            raise ValueError('monitor stale removal loses its expected generation')
        return row
    # Keep earlier recorded requests readable. New basis-heal captures require
    # the exact guard at the original runtime callsite.
    exact_basis = (row.get('entry_price_unverified') is True
        and set(options)=={'require_unchanged_row'} and options['require_unchanged_row'] is True)
    if service!='service.update_many_if_current' or len(operands)!=4 or (options and not exact_basis):
        raise ValueError('monitor State write is outside original generation CAS')
    fields=_shared.document_plain_value(before,operands[2])
    expected=_shared.document_plain_value(before,operands[3])
    if type(fields) is not dict or not _shared._same(expected,row):
        raise ValueError('monitor healing changed its original expected snapshot')
    provisional={'buy','highest','last_price','amount','original_amount','invested_usdt',
        'entry_contract_size','provisional','liquidation_price','initial_liq_distance'}
    basis={'buy','highest','last_price','invested_usdt','original_amount','entry_contract_size',
        'amount','futures_entry_observed_amount','entry_price_unverified','provisional','initial_entry_fee','fees_paid'}
    pending={'accounting_pending_profit_usdt','accounting_pending_profit_pct',
        'accounting_pending_fees_usdt','accounting_pending_mfe_pct','accounting_pending_mae_pct',
        'accounting_pending_giveback_pct'}
    closes={'entry_basis_pending_closes','accounting_pending_partials','partial_profit_realized',
        'funding_booked_on_partials','funding_booked_on_partials_known'}
    expected_keys=(basis | (pending if row.get('accounting_pending') is True else set())
        | (closes if row.get('entry_basis_pending_closes') else set())
        if row.get('entry_price_unverified') is True else provisional)
    if (set(fields)!=expected_keys or fields.get('provisional') is not False
            or 'entry_price_unverified' in fields and fields['entry_price_unverified'] is not False
            or any(fields.get(key) is not None for key in pending & expected_keys)):
        raise ValueError('monitor heal fields leave the original closed State transition')
    return row


def validate_monitor_row_graph_pair(request,completion):
    validate_monitor_row_graph_event(request);validate_monitor_row_graph_event(completion)
    return _shared.validate_close_graph_pair(request,completion,_family=MONITOR_ROW_FAMILY)
