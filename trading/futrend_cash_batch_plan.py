"""UNINTEGRATED B-only candidate: immutable DATA, never source/commit authority.

No production imports or execution performed. Proposed V4 delta, not the V3 ABI.
The native collector currently uses 10 pages * 50 records and an 8 MiB shared
response budget. These limits do not enable its optional larger controls.
"""
from copy import deepcopy
from datetime import datetime
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
import json
import math
import re

POLICY = 'private_position_cash_batch_event_v3'
MAX_FRAGMENTS = 128
MAX_PAYMENTS = 500
MAX_PLAN_BYTES = 8 * 1024 * 1024
MAX_HEADER_BYTES = 16 * 1024
MAX_FRAGMENT_BYTES = 16 * 1024
MAX_PAYMENT_BYTES = 2048
POLICY_LIMITS = dict(max_fragments=128, max_payments=500, max_bytes=8 * 1024 * 1024,
    max_requests=128, max_seconds=60, collector_max_pages=10, collector_page_size=50,
    settlement_batch_bound_ms=15000, minimum_close_observation_age_ms=30000)
POLICY_FUNCTIONS = (
    ('trading.futrend_cash_policy', 'capture_futrend_cash_policy_descriptor'),
    ('trading.futrend_cash_plan_builder', 'build_futrend_cash_batch_plan'),
    ('trading.futrend_cash_sources', 'collect_futrend_cash_sources'),
    ('trading.position_activity', 'collect_position_activity'),
    ('trading.position_funding', 'collect_position_funding'),
    ('trading.futrend_cash_batch_plan', 'bind_activity_fragment_executions'),
    ('trading.futrend_cash_batch_plan', 'validate_plan'),
    ('trading.futrend_cash_trade_operands', 'build_futrend_fragment_trade_arguments'),
    ('trading.futures_math', 'calc_unrealized_pnl'),
    ('trading.futures_math', 'price_move_pct'),
    ('trading.fee_math', 'safe_proportional_fee'),
    ('core.database', 'normalize_futrend_trade_arguments'),
    ('trading.futrend_cash_sources', '_validated_cash_source_subject'),
    ('trading.futrend_closed_cash_maintenance', 'build_futrend_closed_cash_plan'))
POLICY_FUNCTIONS_V2 = (POLICY_FUNCTIONS[:3]
    + (('trading.position_activity_v2', 'collect_position_activity_v2'),)
    + POLICY_FUNCTIONS[4:])
POLICY_LIMITS_V3 = dict(POLICY_LIMITS,max_payments=None,max_bytes=None,collector_max_pages=None,
    turn_max_bytes=8*1024*1024,native_workbatch_max_items=500)
POLICY_FUNCTIONS_V3 = (POLICY_FUNCTIONS_V2[:2]
    + (('trading.futrend_cash_sources','collect_futrend_cash_sources_stream'),
       ('trading.futrend_cash_sources','collect_futrend_cash_sources'),
       ('trading.position_activity_v2','collect_position_activity_v2'),
       ('trading.position_funding','read_position_funding_stream_page'),
       ('core.futrend_funding_source_stage_v1','start_or_resume_actual_source_stage_db'),
       ('core.futrend_funding_source_stage_v1','read_actual_source_stage_cursor_db'),
       ('core.futrend_funding_source_stage_v1','append_actual_source_page_db'),
       ('core.futrend_funding_source_stage_v1','finish_actual_source_stage_db'),
       ('core.futrend_funding_source_stage_v1','close_actual_source_stage'),
       ('core.futrend_funding_source_stage_v1','validate_actual_funding_sequence_db'),
       ('core.futrend_funding_source_stage_v1','validate_current_actual_funding_sequence_db'),
       ('core.futrend_allocation_sql_v3','ActualLegacySequenceNodeHashData.__init__'),
       ('core.futrend_allocation_sql_v3','ActualLegacySequenceNodeHashData.update'),
       ('core.futrend_allocation_sql_v3','ActualLegacySequenceNodeHashData.finish'),
       ('core.futrend_allocation_dag_sql_v1','read_prefix_sequence_event_handle_db'))
    + POLICY_FUNCTIONS_V2[5:])
FIELD = 'futures_physical_close_pending_v1'
HEADER_FIELDS = frozenset(('schema', 'policy_id', 'scope', 'entry_id', 'symbol',
    'position_id', 'position_type', 'buy_time', 'entry_identity_sha256',
    'physical_revision', 'base_carrier_revision', 'physical_set_sha256', 'source_policy_sha256',
    'source_windows', 'activity_facts_sha256', 'funding_facts_sha256',
    'initial_bookings_sha256', 'initial_events_sha256', 'original_contracts',
    'remaining_contracts', 'contract_size', 'fragment_count', 'payment_count',
    'collector_max_pages', 'collector_page_size', 'collector_max_bytes'))
WINDOW_FIELDS = frozenset(('activity_since_ms', 'activity_until_ms',
    'funding_since_ms', 'funding_until_ms', 'observation_lower_ms', 'observation_upper_ms'))
FRAGMENT_FIELDS = frozenset(('consumer_id', 'kind', 'client_id', 'order_id',
    'requested_contracts', 'cumulative_filled_contracts', 'closed_contracts', 'observed_remaining_contracts', 'reporting_snapshot', 'reporting_origin', 'native_fill_ms', 'execution_interval_ms', 'execution_price',
    'execution_fee_usdt', 'execution_evidence_sha256', 'accounting_basis',
    'funding_cost_decimal', 'economic_day', 'trade_operands', 'committed_at_plan_start'))
BASIS_FIELDS = frozenset(('entry_price', 'original_contracts', 'pre_fragment_contracts',
    'pre_fragment_margin', 'leverage', 'initial_entry_fee', 'entry_fee_operand', 'fees_paid', 'funding_paid',
    'funding_booked_on_partials', 'funding_booked_on_partials_known',
    'entry_funding_window_unverified', 'contract_size', 'position_identity_sha256'))
REPORT_ROW_FIELDS = frozenset(('rsi_15m', 'rsi_1h', 'rsi_4h', 'change_pct', 'btc_trend', 'fear_greed',
    'entry_quality_score', 'entry_quality_label', 'entry_quality_reasons', 'max_profit_pct', 'min_profit_pct'))
REPORT_FIELDS = REPORT_ROW_FIELDS | frozenset(('reason', 'trigger_move_pct', 'liquidation_price', 'partial_sold'))
RECOVERY_REPORT_REASONS = {'partial': 'Partial Take-Profit [recovery]',
    'full': 'Trend recovery (original reason unknown)'}
TRADE_FIELDS = ('bot_name', 'symbol', 'buy_price', 'sell_price', 'buy_time', 'sell_time',
    'profit_pct', 'profit_usdt', 'invested_usdt', 'reason', 'rsi_15m', 'rsi_1h',
    'rsi_4h', 'change_pct', 'hour_of_day', 'day_of_week', 'is_win', 'is_partial',
    'btc_trend', 'fear_greed', 'is_futures', 'position_type', 'leverage',
    'liquidation_price', 'funding_paid', 'funding_evidence_json', 'fees_usdt',
    'mfe_pct', 'mae_pct', 'giveback_pct', 'is_sim', 'mode_source',
    'entry_quality_score', 'entry_quality_label', 'entry_quality_reasons',
    'entry_id', 'exchange_order_id')
# Funding evidence must be materialized from the real prefix AFTER earlier commits.
OPERAND_FIELDS = frozenset(TRADE_FIELDS) - {'funding_evidence_json'}
PAYMENT_FIELDS = frozenset(('event_id', 'settle_time_ms', 'signed_cost_decimal',
    'native_payment_sha256', 'disposition', 'allocation_consumer_id', 'economic_day',
    'committed_at_plan_start'))
PHYSICAL_ROOT_FIELDS = ('schema', 'physical_revision', 'entry_id', 'buy_time',
    'symbol', 'position_type', 'scope', 'original_contracts', 'contract_size',
    'remaining_contracts')
PHYSICAL_FRAGMENT_FIELDS = ('consumer_id', 'kind', 'client_id', 'order_id',
    'requested_contracts', 'cumulative_filled_contracts', 'closed_contracts',
    'observed_remaining_contracts', 'reporting_snapshot', 'reporting_origin',
    'execution_price', 'price_basis', 'execution_fee_usdt', 'fee_basis',
    'observed_close_time', 'observed_interval_ms', 'native_fill_ms',
    'accounting_basis', 'execution_evidence_sha256', 'execution_observed_interval_ms')
FALSE_AUTHORITY_FIELDS = frozenset(('position_lifetime_exclusive_verified',
    'account_truth_verified', 'source_authority_verified', 'original_first_ack_verified',
    'server_snapshot_atomicity_verified', 'promotion_eligible'))
FUNDING_FIELDS = frozenset(('schema_version', 'kind', 'status', 'venue', 'market_type',
    'symbol', 'native_symbol', 'position_id', 'position_type', 'since_ms', 'until_ms',
    'query_window', 'filter_basis', 'path', 'api', 'method', 'pages', 'first_page_recheck',
    'first_page_rechecked', 'payments', 'total_cost_usdt', 'total_cost_usdt_decimal',
    'observed_settlements', 'has_matching_events', 'requests_consumed', 'response_bytes',
    'position_filter_request_verified', 'facts_sha256')) | FALSE_AUTHORITY_FIELDS
ACTIVITY_FIELDS = frozenset(('schema_version', 'kind', 'status', 'verdict', 'identity_sha256',
    'entry_id', 'position_id', 'symbol', 'native_symbol', 'position_type', 'since_ms', 'until_ms',
    'pagination_contract', 'entry_order_id', 'entry_filled_contracts', 'remaining_contracts',
    'closed_contracts', 'last_close_fill_ms', 'position_created_ms', 'own_close_orders',
    'fills', 'orders', 'position', 'requests', 'response_bytes', 'foreign_position_fill_count',
    'excluded_outside_window_fill_count', 'facts_sha256')) | FALSE_AUTHORITY_FIELDS


def bind_activity_fragment_executions(activity, *, carrier, identity):
    if type(activity) is not dict or type(activity.get('schema_version')) is not int or activity['schema_version'] != 2:
        raise ValueError('new execution binding requires explicit ActivityV2 DealTime facts')
    with localcontext() as context:
        context.prec = 512
        return _bind_activity_fragment_executions_decimal(activity, carrier=carrier, identity=identity)


def _bind_activity_fragment_executions_decimal(activity, *, carrier, identity):
    """Join complete original private activity to every held physical fragment.

    Pure bounded DATA validation, not source/account authority. Known execution
    values remain immutable; None may be enriched from actual normalized fills.
    """
    from trading.original_position_identity import normalize_entry_position_identity
    if type(carrier) is not dict or type(carrier.get('fragments')) is not list:
        raise ValueError('actual physical carrier projection required')
    identity = normalize_entry_position_identity(identity, entry_id=carrier['entry_id'],
        symbol=carrier['symbol'], position_side=carrier['position_type'],
        contract_size=carrier['contract_size'], filled_contracts=carrier['original_contracts'])
    version = activity.get('schema_version') if type(activity) is dict else None
    if type(version) is int and version == 2:
        from trading.position_activity_v2 import (ACTIVITY_FIELDS as V2_FIELDS,
            JOINED_FILL_FIELDS, POSITION_FIELDS, validate_position_activity_v2)
        validate_position_activity_v2(activity, identity=identity)
        fields = V2_FIELDS
    else:
        fields = ACTIVITY_FIELDS
    shape(activity, fields); canonical(activity, MAX_PLAN_BYTES)
    if (type(activity['schema_version']) is not int or activity['schema_version'] not in (1, 2)
            or activity['kind'] != 'position_lifetime_activity_v' + str(version) or activity['status'] != 'complete'
            or activity['symbol'] != identity['symbol'] or activity['native_symbol'] != identity['native_symbol']
            or activity['position_id'] != identity['position_id'] or activity['position_type'] != 'LONG'
            or any(activity[key] is not False for key in FALSE_AUTHORITY_FIELDS)
            or activity['facts_sha256'] != digest({k:v for k,v in activity.items() if k != 'facts_sha256'})
            or activity['pagination_contract'] != 'native_array_short_page_v1'):
        raise ValueError('complete original activity scope/schema/digest differs')
    start, end = integer(activity['since_ms'], 1), integer(activity['until_ms'], 1)
    if (identity['submission_lower_ms'] is None or identity['fill_observed_upper_ms'] is None
            or start != identity['submission_lower_ms'] or end < identity['fill_observed_upper_ms']):
        raise ValueError('genuine original entry observation window required')
    integer(activity['response_bytes'], 0, MAX_PLAN_BYTES)
    integer(activity['foreign_position_fill_count'], 0, 500)
    integer(activity['excluded_outside_window_fill_count'], 0, 500)
    fragments = carrier['fragments']
    if len(fragments) > MAX_FRAGMENTS:
        raise ValueError('physical fragment count exceeds original budget')
    for key, cap in (('own_close_orders', MAX_FRAGMENTS), ('orders', MAX_FRAGMENTS + 1),
            ('fills', 500), ('requests', 128)):
        if type(activity[key]) is not list or len(activity[key]) > cap:
            raise ValueError('bounded complete activity inventory required')
    header = dict(symbol=identity['symbol'].split('/')[0], entry_id=identity['entry_id'],
        entry_identity_sha256=identity['identity_sha256'], position_id=identity['position_id'],
        original_contracts=carrier['original_contracts'], remaining_contracts=carrier['remaining_contracts'])
    original = Decimal(str(number(carrier['original_contracts'], True)))
    remaining = Decimal(str(number(carrier['remaining_contracts'])))
    if remaining < 0 or remaining > original:
        raise ValueError('actual remaining quantity differs')
    if (abs(Decimal(str(number(activity['closed_contracts']))) - (original - remaining)) > original * Decimal('1e-9')
            or activity['entry_order_id'] != identity['order_id']):
        raise ValueError('complete activity quantity or original entry order differs')
    seen_consumers, seen_orders = set(), set()
    for fragment in fragments:
        consumer, order = token(fragment['consumer_id'], 512), token(fragment['order_id'])
        token(fragment['client_id'])
        if consumer in seen_consumers or order in seen_orders:
            raise ValueError('duplicate physical execution consumer/order')
        seen_consumers.add(consumer); seen_orders.add(order)
        for key in ('requested_contracts','cumulative_filled_contracts','closed_contracts'):
            number(fragment[key], True)
        if fragment['execution_price'] is not None: number(fragment['execution_price'], True)
        if fragment['execution_fee_usdt'] is not None: number(fragment['execution_fee_usdt'])
    seen_fills = set()
    for fill in activity['fills']:
        shape(fill, JOINED_FILL_FIELDS if version == 2 else
            ('fill_id', 'order_id', 'side', 'timestamp_ms', 'contracts', 'price', 'fee_usdt', 'native_row_sha256'))
        fill_id = token(fill['fill_id']); token(fill['order_id']); hash_text(fill['native_row_sha256'])
        if fill_id in seen_fills or type(fill['side']) is not int or fill['side'] not in (1, 4):
            raise ValueError('duplicate/invalid original activity fill')
        seen_fills.add(fill_id)
        if not start <= integer(fill['timestamp_ms'], 1) <= end:
            raise ValueError('native fill leaves original activity window')
        if decimal_text(fill['contracts']) <= 0 or decimal_text(fill['price']) <= 0:
            raise ValueError('native fill quantity/price must be positive')
        decimal_text(fill['fee_usdt'])
    if {r['order_id'] for r in activity['fills']} != {identity['order_id'], *seen_orders}:
        raise ValueError('fill inventory includes absent or foreign physical orders')
    if (activity['entry_id'] != header['entry_id'] or activity['identity_sha256'] != header['entry_identity_sha256']
            or activity['entry_filled_contracts'] != header['original_contracts']
            or activity['remaining_contracts'] != header['remaining_contracts']
            or activity['verdict'] != 'own_entry_and_known_reductions_only'):
        raise ValueError('original physical activity binding differs')
    own = {}
    for row in activity['own_close_orders']:
        shape(row, ('order_id', 'filled_contracts', 'client_order_id') if version == 2 else
            ('order_id', 'filled_contracts'))
        if row['order_id'] in own:
            raise ValueError('duplicate original close order')
        own[row['order_id']] = decimal_text(row['filled_contracts'])
    if set(own) != {f['order_id'] for f in fragments}:
        raise ValueError('activity does not cover full physical inventory')
    for f in fragments:
        if abs(own[f['order_id']] - Decimal(str(f['closed_contracts']))) > own[f['order_id']] * Decimal('1e-9'):
            raise ValueError('actual per-order quantity differs')
    executions = {}
    for f in fragments:
        fills = [row for row in activity['fills'] if row['order_id'] == f['order_id']]
        if not fills or any(row['side'] != 4 for row in fills):
            raise ValueError('physical reduction requires actual LONG closing fills')
        bounds = [min(integer(row['timestamp_ms'], 1) for row in fills),
            max(integer(row['timestamp_ms'], 1) for row in fills)]
        if ('execution_interval_ms' in f and bounds != f['execution_interval_ms']
                or f['native_fill_ms'] is not None and f['native_fill_ms'] != bounds[1]):
            raise ValueError('batch interval must be actual native fill bounds')
        quantity = sum((decimal_text(row['contracts']) for row in fills), Decimal(0))
        fees = sum((decimal_text(row['fee_usdt']) for row in fills), Decimal(0))
        if quantity <= 0 or abs(quantity - own[f['order_id']]) > quantity * Decimal('1e-9'):
            raise ValueError('actual fill quantities do not close physical order')
        price = sum((decimal_text(row['price']) * decimal_text(row['contracts']) for row in fills), Decimal(0)) / quantity
        if (f['execution_price'] is not None and not math.isclose(float(price), f['execution_price'], rel_tol=1e-9, abs_tol=0.)
                or f['execution_fee_usdt'] is not None and not math.isclose(float(fees), f['execution_fee_usdt'], rel_tol=1e-9, abs_tol=0.)):
            raise ValueError('actual per-order price/fee differs from frozen operands')
        proof = dict(schema=version, kind='original_activity_fragment_execution_v' + str(version),
            activity_facts_sha256=activity['facts_sha256'], identity_sha256=identity['identity_sha256'],
            consumer_id=f['consumer_id'], order_id=f['order_id'], native_fill_ms=bounds[1],
            execution_interval_ms=bounds, execution_price=float(price), execution_fee_usdt=float(fees))
        executions[f['consumer_id']] = dict(
            execution_price=f['execution_price'] if f['execution_price'] is not None else float(price),
            execution_fee_usdt=f['execution_fee_usdt'] if f['execution_fee_usdt'] is not None else float(fees),
            native_fill_ms=bounds[1], execution_interval_ms=bounds,
            execution_evidence_sha256=digest(proof))
    for row in activity['orders']:
        shape(row, ('order_id', 'position_id', 'side', 'state', 'filled_contracts',
            'requested_contracts', 'client_order_id', 'native_row_sha256'))
    actual_orders = {}
    for row in activity['orders']:
        if row['order_id'] in actual_orders:
            raise ValueError('duplicate original activity order')
        actual_orders[row['order_id']] = row
    if set(actual_orders) != {activity['entry_order_id'], *own}:
        raise ValueError('actual order inventory differs')
    for f in fragments:
        actual = actual_orders[f['order_id']]
        if (actual['client_order_id'] != f['client_id'] or actual['position_id'] != header['position_id']
                or type(actual['side']) is not int or actual['side'] != 4
                or type(actual['state']) is not int or actual['state'] not in (3, 4)
                or decimal_text(actual['requested_contracts']) != Decimal(str(f['requested_contracts']))
                or decimal_text(actual['filled_contracts']) != Decimal(str(f['cumulative_filled_contracts']))
                or f['cumulative_filled_contracts'] != f['closed_contracts']
                or actual['state'] == 3 and actual['requested_contracts'] != actual['filled_contracts']):
            raise ValueError('terminal native order CID/PID/side/requested/actual quantity differs')
    shape(activity['position'], POSITION_FIELDS if version == 2 else
        ('position_id', 'native_symbol', 'state', 'created_ms', 'hold_contracts', 'close_contracts', 'native_row_sha256'))
    allowed_request_params = {
        'order/get/{order_id}': {'order_id'},
        'order/list/order_deals/v3': {'symbol', 'start_time', 'end_time', 'page_num', 'page_size'},
        'position/open_positions': {'symbol', 'positionId'},
        'position/list/history_positions': {'symbol', 'position_type', 'start_time', 'end_time', 'page_num', 'page_size'}}
    if version == 2:
        allowed_request_params['order/deal_details/{order_id}'] = {'order_id'}
    for row in activity['requests']:
        shape(row, ('path', 'native_params', 'adapter_controls', 'response_sha256'))
        fields = allowed_request_params.get(row['path'])
        if fields is None:
            raise ValueError('unknown original activity request role')
        shape(row['native_params'], fields); shape(row['adapter_controls'], ('maxRetriesOnFailure',))
        hash_text(row['response_sha256'])
        controls, params = row['adapter_controls'], row['native_params']
        if type(controls['maxRetriesOnFailure']) is not int or controls['maxRetriesOnFailure'] != 0:
            raise ValueError('original activity retry policy differs')
        if row['path'] in ('order/get/{order_id}', 'order/deal_details/{order_id}'):
            permitted_orders = set(actual_orders)
            if version == 2 and row['path'] == 'order/get/{order_id}':
                permitted_orders |= {item['order_id'] for item in activity['foreign_orders']}
            if params['order_id'] not in permitted_orders:
                raise ValueError('original activity request names a foreign order')
        elif params['symbol'] != activity['native_symbol']:
            raise ValueError('original activity request names another symbol')
        elif row['path'] == 'position/open_positions':
            if params['positionId'] != header['position_id']:
                raise ValueError('original activity request names another PID')
        else:
            if (params['start_time'] != activity['since_ms']
                    or params['end_time'] != activity.get('discovery_until_ms', activity['until_ms'])
                    or type(params['page_size']) is not int or params['page_size'] != 50
                    or not 1 <= integer(params['page_num']) <= 10
                    or row['path'] == 'position/list/history_positions' and params['position_type'] != 1):
                raise ValueError('original activity request window/page policy differs')
    for path in ('order/list/order_deals/v3',
            'position/open_positions' if header['remaining_contracts'] > 0 else 'position/list/history_positions'):
        requests = [r for r in activity['requests'] if r['path'] == path]
        if not requests:
            raise ValueError('original activity request inventory is incomplete')
        if path != 'position/open_positions':
            pages = [r['native_params']['page_num'] for r in requests]
            if len(requests) < 2 or pages != [*range(1, len(pages)), 1] or canonical(requests[0]) != canonical(requests[-1]):
                raise ValueError('original activity page sequence/recheck differs')
    expected_order_reads = set(actual_orders)
    if version == 2:
        expected_order_reads |= {row['order_id'] for row in activity['foreign_orders']}
    if {r['native_params']['order_id'] for r in activity['requests'] if r['path'] == 'order/get/{order_id}'} != expected_order_reads:
        raise ValueError('original activity order-detail requests incomplete')

    entry = actual_orders[identity['order_id']]
    entry_fills = [f for f in activity['fills'] if f['order_id'] == identity['order_id']]
    if (entry['client_order_id'] != identity['client_order_id']
            or entry['position_id'] != identity['position_id'] or type(entry['side']) is not int or entry['side'] != 1
            or type(entry['state']) is not int or entry['state'] not in (3, 4)
            or decimal_text(entry['filled_contracts']) != original
            or decimal_text(entry['requested_contracts']) < original
            or entry['state'] == 3 and decimal_text(entry['requested_contracts']) != original
            or any(f['side'] != 1 for f in entry_fills)
            or abs(sum((decimal_text(f['contracts']) for f in entry_fills), Decimal(0)) - original) > original * Decimal('1e-9')):
        raise ValueError('original entry CID/PID/terminal order or fills differ')
    last_entry = max(f['timestamp_ms'] for f in entry_fills)
    close_fills = [f for f in activity['fills'] if f['side'] == 4]
    if (last_entry > identity['fill_observed_upper_ms']
            or any(f['timestamp_ms'] < last_entry for f in close_fills)
            or activity['last_close_fill_ms'] != max((f['timestamp_ms'] for f in close_fills), default=None)):
        raise ValueError('original entry/reduction chronology differs')
    for order in actual_orders.values():
        hash_text(order['native_row_sha256'])
    position = activity['position']; hash_text(position['native_row_sha256'])
    created = integer(position['created_ms'], 1)
    held_quantity = decimal_text(position['hold_contracts'])
    closed_quantity = decimal_text(position['close_contracts'])
    if (position['position_id'] != identity['position_id'] or position['native_symbol'] != identity['native_symbol']
            or type(position['state']) is not int or position['state'] != (1 if remaining else 3)
            or held_quantity < 0 or closed_quantity < 0
            or (held_quantity == 0) != (remaining == 0)
            or not start <= created <= identity['fill_observed_upper_ms']
            or created > min(f['timestamp_ms'] for f in entry_fills)
            or activity['position_created_ms'] != created
            or abs(held_quantity - remaining) > original * Decimal('1e-9')
            or abs(closed_quantity - (original-remaining)) > original * Decimal('1e-9')):
        raise ValueError('actual native position lifetime/quantities differ')
    return executions


def _validate_source_common(source_facts, header, fragments):
    """Original policy, Activity, identity and execution checks shared by funding versions."""
    shape(source_facts, ('funding', 'activity', 'entry_identity', 'source_policy'))
    validate_source_policy_descriptor(source_facts['source_policy'])
    expected_policy=3 if header.get('header_abi_version')==2 else header['schema']
    if source_facts['source_policy']['schema'] != expected_policy:
        raise ValueError('plan and closed source-policy version differ')
    if digest(source_facts['source_policy']) != header['source_policy_sha256']:
        raise ValueError('persisted source policy descriptor differs from plan header')
    activity=source_facts['activity']
    if header['schema'] == 2:
        from trading.position_activity_v2 import ACTIVITY_FIELDS as V2_FIELDS
        shape(activity, V2_FIELDS)
    else:
        shape(activity, ACTIVITY_FIELDS)
    if (type(activity['schema_version']) is not int or activity['schema_version'] != header['schema']
            or activity['status'] != 'complete' or activity['kind'] != 'position_lifetime_activity_v' + str(header['schema'])
            or activity['symbol'] != header['symbol'] + '/USDT:USDT'
            or activity['position_id'] != header['position_id'] or activity['position_type'] != 'LONG'
            or any(activity[key] is not False for key in FALSE_AUTHORITY_FIELDS)):
        raise ValueError('original source fact scope/status differs')
    actual_hash=digest({key: child for key, child in activity.items() if key!='facts_sha256'})
    if actual_hash!=activity['facts_sha256'] or actual_hash!=header['activity_facts_sha256']:
        raise ValueError('original source facts digest differs')
    integer(activity['response_bytes'],0,MAX_PLAN_BYTES)
    windows=header['source_windows']
    if (activity['since_ms']!=windows['activity_since_ms'] or activity['until_ms']!=windows['activity_until_ms']):
        raise ValueError('source window does not bind actual facts')
    identity=source_facts['entry_identity']
    if type(identity) is not dict or identity.get('identity_sha256')!=header['entry_identity_sha256']:
        raise ValueError('full original entry identity differs from immutable plan header')
    carrier_projection=dict(entry_id=header['entry_id'],symbol=header['symbol']+'/USDT:USDT',
        position_type=header['position_type'],contract_size=header['contract_size'],
        original_contracts=header['original_contracts'],remaining_contracts=header['remaining_contracts'],fragments=fragments)
    with localcontext() as context:
        context.prec=512
        _bind_activity_fragment_executions_decimal(activity,carrier=carrier_projection,identity=identity)


def validate_funding_sequence_data(funding, header, lookup):
    """Validate full staged native sequence DATA; stage authority remains external."""
    from trading.allocation_replay_basis_v1 import iter_native_funding_payments_data,native_funding_count_data
    from trading.funding_allocation_v3_r1 import native_id
    fields=('schema_version','kind','status','venue','market_type','symbol','native_symbol','position_id',
        'position_type','since_ms','until_ms','query_window','filter_basis','path','api','method',
        'native_sequence','page_evidence_sequence','first_page_recheck_sha256','first_page_rechecked',
        'native_account_uid_sha256','credential_scope_sha256','uid_evidence_root','source_operation_id',
        'total_cost_usdt_decimal','total_cost_usdt','observed_settlements','has_matching_events',
        'requests_consumed','response_bytes','position_filter_request_verified','facts_sha256')
    shape(funding,set(fields)|FALSE_AUTHORITY_FIELDS)
    if (type(funding['schema_version']) is not int or funding['schema_version']!=3
            or funding['kind']!='position_filtered_private_funding_sequence_v2' or funding['status']!='complete'
            or funding['symbol']!=header['symbol']+'/USDT:USDT' or funding['position_id']!=header['position_id']
            or funding['position_type']!='LONG' or funding['venue']!='mexc' or funding['market_type']!='swap'
            or funding['path']!='position/funding_records' or funding['api']!=['contract','private']
            or funding['method']!='GET' or funding['query_window']!='inclusive_native_query_window_v1'
            or funding['filter_basis']!='native_request_position_id_filter_v1' or funding['first_page_rechecked'] is not True
            or funding['position_filter_request_verified'] is not True
            or any(funding[key] is not False for key in FALSE_AUTHORITY_FIELDS)):
        raise ValueError('actual funding sequence scope/status differs')
    for name in ('first_page_recheck_sha256','native_account_uid_sha256','credential_scope_sha256','uid_evidence_root','facts_sha256'):
        hash_text(funding[name])
    integer(funding['source_operation_id'],1);integer(funding['requests_consumed'],1);integer(funding['response_bytes'])
    pages=funding['page_evidence_sequence'];shape(pages,('sequence_root','page_count'))
    hash_text(pages['sequence_root']);integer(pages['page_count'],1)
    if (funding['since_ms']!=header['source_windows']['funding_since_ms']
            or funding['until_ms']!=header['source_windows']['funding_until_ms']
            or digest({key:value for key,value in funding.items() if key!='facts_sha256'})!=funding['facts_sha256']
            or funding['facts_sha256']!=header['funding_facts_sha256']):
        raise ValueError('actual funding sequence facts/window differ')
    count=native_funding_count_data(funding)
    if (type(funding['observed_settlements']) is not int or not 0<=funding['observed_settlements']<=count
            or type(funding['has_matching_events']) is not bool or funding['has_matching_events'] is not bool(count)
            or header['payment_count']!=count):
        raise ValueError('actual funding sequence count differs')
    total=Decimal(0);settlements=0;last_time=None;last_order=None
    with localcontext() as context:
        context.prec=512
        for row in iter_native_funding_payments_data(funding,lookup):
            shape(row,('event_id','native_symbol','position_type','settle_time_ms','amount_usdt','cost_usdt',
                'native_row_sha256','native_allocation_operands'))
            native_id(row['event_id']);hash_text(row['native_row_sha256']);integer(row['settle_time_ms'],1)
            order=(row['settle_time_ms'],len(row['event_id']),row['event_id'])
            if last_order is not None and order<=last_order:raise ValueError('actual native sequence order differs')
            if row['settle_time_ms']!=last_time:settlements+=1;last_time=row['settle_time_ms']
            last_order=order
            if (row['native_symbol']!=funding['native_symbol'] or type(row['position_type']) is not int
                    or row['position_type']!=1 or not funding['since_ms']<=row['settle_time_ms']<=funding['until_ms']
                    or decimal_text(row['amount_usdt'])!=-decimal_text(row['cost_usdt'])):
                raise ValueError('actual native payment source differs')
            operands=row['native_allocation_operands']
            if type(operands) is not dict or set(operands)-{'positionValue','rate','chargedQty','chargedQuantity','chargedVol'}:
                raise ValueError('closed actual native optional fields required')
            for key,operand in operands.items():
                shape(operand,('status','exact_decimal'))
                if operand['status']=='parsed_native_scalar':
                    amount=decimal_text(operand['exact_decimal'])
                    if key!='rate' and amount<0:raise ValueError('native value/quantity cannot be negative')
                elif operand['status']!='invalid_native_scalar' or operand['exact_decimal'] is not None:
                    raise ValueError('invalid optional native scalar state')
            total+=decimal_text(row['cost_usdt'])
    if total!=decimal_text(funding['total_cost_usdt_decimal']) or settlements!=funding['observed_settlements']:
        raise ValueError('actual complete native payment total differs')
    return True


def validate_sources(source_facts, header, fragments, payments):
    """Retain complete original normalized facts. Hash equality is DATA integrity only."""
    _validate_source_common(source_facts,header,fragments)
    funding,activity=source_facts['funding'],source_facts['activity']
    shape(funding,FUNDING_FIELDS)
    funding_version=integer(funding['schema_version'],1,2)
    if (type(funding['schema_version']) is not int or funding['status']!='complete'
            or funding['kind']!='position_filtered_private_funding_v'+str(funding_version)
            or funding['symbol']!=header['symbol']+'/USDT:USDT'
            or funding['position_id']!=header['position_id'] or funding['position_type']!='LONG'
            or any(funding[key] is not False for key in FALSE_AUTHORITY_FIELDS)):
        raise ValueError('original source fact scope/status differs')
    actual_hash=digest({key: child for key,child in funding.items() if key!='facts_sha256'})
    if actual_hash!=funding['facts_sha256'] or actual_hash!=header['funding_facts_sha256']:
        raise ValueError('original source facts digest differs')
    integer(funding['response_bytes'],0,MAX_PLAN_BYTES)
    if funding['response_bytes'] + activity['response_bytes'] > MAX_PLAN_BYTES:
        raise ValueError('combined actual source response budget exceeded')
    windows = header['source_windows']
    if (funding['since_ms']!=windows['funding_since_ms'] or funding['until_ms']!=windows['funding_until_ms']):
        raise ValueError('source window does not bind actual facts')
    if (funding['venue'] != 'mexc' or funding['market_type'] != 'swap'
            or funding['path'] != 'position/funding_records' or funding['api'] != ['contract', 'private']
            or funding['method'] != 'GET' or funding['position_filter_request_verified'] is not True
            or funding['first_page_rechecked'] is not True
            or funding['query_window'] != 'inclusive_native_query_window_v1'
            or funding['filter_basis'] != 'native_request_position_id_filter_v1'):
        raise ValueError('native funding source contract differs')
    if (type(funding['pages']) is not list or not 1 <= len(funding['pages']) <= 10
            or type(funding['payments']) is not list or len(funding['payments']) != len(payments)):
        raise ValueError('complete bounded original payment inventory required')
    for page in funding['pages'] + [funding['first_page_recheck']]:
        shape(page, ('native_params', 'adapter_controls', 'response_sha256', 'metadata'))
        shape(page['native_params'], ('symbol', 'position_id', 'position_type', 'start_time',
            'end_time', 'page_num', 'page_size'))
        shape(page['adapter_controls'], ('maxRetriesOnFailure',))
        shape(page['metadata'], ('currentPage', 'pageSize', 'totalCount', 'totalPage'))
        hash_text(page['response_sha256'])
        if page['native_params']['page_size'] != 50 or page['adapter_controls']['maxRetriesOnFailure'] != 0:
            raise ValueError('original funding request control differs')
        params = page['native_params']
        if (params['symbol'] != funding['native_symbol'] or params['position_id'] != header['position_id']
                or type(params['position_type']) is not int or params['position_type'] != 1
                or params['start_time'] != funding['since_ms'] or params['end_time'] != funding['until_ms']):
            raise ValueError('original funding page request scope/window differs')
        for key in page['metadata']:
            integer(page['metadata'][key], 0, MAX_PAYMENTS)
        if (page['metadata']['currentPage'] != params['page_num']
                or page['metadata']['pageSize'] != 50
                or page['metadata']['totalCount'] != len(payments)
                or page['metadata']['totalPage'] not in ({0, 1} if not payments else {(len(payments) + 49) // 50})):
            raise ValueError('funding pagination completeness differs')
    if (len(funding['pages']) != max(1, (len(payments) + 49) // 50)
            or [p['native_params']['page_num'] for p in funding['pages']] != list(range(1, len(funding['pages']) + 1))
            or canonical(funding['first_page_recheck']) != canonical(funding['pages'][0])
            or funding['requests_consumed'] != len(funding['pages']) + 1):
        raise ValueError('original funding page sequence/recheck differs')
    native = {}
    for row in funding['payments']:
        payment_fields = ('event_id', 'native_symbol', 'position_type', 'settle_time_ms',
            'amount_usdt', 'cost_usdt', 'native_row_sha256')
        shape(row, payment_fields + (('native_allocation_operands',) if funding_version == 2 else ()))
        if funding_version == 2:
            operands = row['native_allocation_operands']
            if type(operands) is not dict or set(operands) - {'positionValue','rate','chargedQty','chargedQuantity','chargedVol'}:
                raise ValueError('closed actual native optional fields required')
            for key, operand in operands.items():
                shape(operand, ('status','exact_decimal'))
                if operand['status'] == 'parsed_native_scalar':
                    amount = decimal_text(operand['exact_decimal'])
                    if key != 'rate' and amount < 0:
                        raise ValueError('native value/quantity cannot be negative')
                elif operand['status'] != 'invalid_native_scalar' or operand['exact_decimal'] is not None:
                    raise ValueError('invalid optional native scalar state')
        if row['event_id'] in native:
            raise ValueError('duplicate original payment')
        native[row['event_id']] = row
    for payment in payments:
        source = native.get(payment['event_id'])
        if (source is None or source['settle_time_ms'] != payment['settle_time_ms']
                or source['cost_usdt'] != payment['signed_cost_decimal']
                or source['native_row_sha256'] != payment['native_payment_sha256']
                or source['native_symbol'] != funding['native_symbol'] or source['position_type'] != 1
                or decimal_text(source['amount_usdt']) != -decimal_text(source['cost_usdt'])):
            raise ValueError('payment plan differs from complete original funding facts')
    if sum((decimal_text(row['signed_cost_decimal']) for row in payments), Decimal(0)) != decimal_text(funding['total_cost_usdt_decimal']):
        raise ValueError('complete original payment total does not conserve cash')


def shape(value, fields):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('closed batch-plan DATA fields required')


def integer(value, minimum=0, maximum=2**63 - 1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError('bounded exact integer required')
    return value


def token(value, maximum=256):
    if (type(value) is not str or not 1 <= len(value) <= maximum
            or value != value.strip() or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError('bounded original token required')
    return value


def hash_text(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{64}', value) is None:
        raise ValueError('lowercase SHA256 required')
    return value


def number(value, positive=False):
    if type(value) not in (int, float) or not math.isfinite(value) or positive and value <= 0:
        raise ValueError('finite original numeric operand required')
    return value


def decimal_text(value):
    if (type(value) is not str or len(value) > 256
            or re.fullmatch(r'-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?', value) is None):
        raise ValueError('canonical signed Decimal required')
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError('invalid money') from exc
    canonical = format(result, 'f')
    canonical = canonical.rstrip('0').rstrip('.') if '.' in canonical else canonical
    if not result:
        canonical = '0'
    if not result.is_finite() or abs(result.adjusted()) > 100 or canonical != value:
        raise ValueError('noncanonical or oversized money')
    return result


def stamp(value):
    if type(value) is not str or len(value) != 19:
        raise ValueError('canonical UTC journal time required')
    parsed = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    if parsed.strftime('%Y-%m-%d %H:%M:%S') != value:
        raise ValueError('canonical UTC journal time required')
    return value


def canonical(value, limit=MAX_PLAN_BYTES):
    # Reject arbitrary objects/cycles/deep or large graphs before json allocation.
    pending, nodes, characters = [(value, 0)], 0, 0
    while pending:
        item, depth = pending.pop()
        nodes += 1
        if nodes > 100000 or depth > 16:
            raise ValueError('batch-plan structure exceeds budget')
        if type(item) is dict:
            if len(item) > 128 or any(type(key) is not str for key in item):
                raise ValueError('bounded plain dictionary required')
            characters += sum(len(key) for key in item)
            pending.extend((child, depth + 1) for child in item.values())
        elif type(item) is list:
            if len(item) > MAX_PAYMENTS:
                raise ValueError('bounded plain array required')
            pending.extend((child, depth + 1) for child in item)
        elif type(item) is str:
            characters += len(item)
        elif item is not None and type(item) not in (bool, int, float):
            raise ValueError('plain JSON scalar required')
        elif type(item) in (int, float) and not math.isfinite(item):
            raise ValueError('finite JSON scalar required')
        if characters > limit:
            raise ValueError('batch-plan characters exceed budget')
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'),
        ensure_ascii=False, allow_nan=False).encode('utf8')
    if len(raw) > limit:
        raise ValueError('batch-plan bytes exceed budget')
    return raw


def digest(value):
    return sha256(canonical(value)).hexdigest()


def validate_source_policy_descriptor(value):
    """Validate retained DATA only; never replace the live original-source read."""
    shape(value, ('schema', 'kind', 'policy_id', 'limits', 'functions',
        'global_dependencies_verified', 'source_authority_verified',
        'account_truth_verified', 'promotion_eligible'))
    canonical(value, 32768)
    version = integer(value['schema'], 1, 3)
    roles = POLICY_FUNCTIONS_V3 if version == 3 else POLICY_FUNCTIONS_V2 if version == 2 else POLICY_FUNCTIONS
    limits = POLICY_LIMITS_V3 if version == 3 else POLICY_LIMITS
    if (value['kind'] != 'futrend_cash_policy_body_descriptor_v' + str(version)
            or value['policy_id'] != POLICY
            or canonical(value['limits']) != canonical(limits)):
        raise ValueError('closed original cash policy DATA required')
    for key in ('global_dependencies_verified', 'source_authority_verified',
            'account_truth_verified', 'promotion_eligible'):
        if value[key] is not False:
            raise ValueError('policy DATA cannot grant source/account authority')
    functions = value['functions']
    if type(functions) is not list or len(functions) != len(roles):
        raise ValueError('complete ordered original policy function inventory required')
    python_identity = None
    for item, (module, qualname) in zip(functions, roles):
        shape(item, ('module', 'qualname', 'body_sha256', 'manifest'))
        if item['module'] != module or item['qualname'] != qualname:
            raise ValueError('policy function role differs from closed inventory')
        hash_text(item['body_sha256'])
        manifest = item['manifest']
        shape(manifest, ('schema_version', 'kind', 'binding_kind', 'callable_role',
            'python', 'code_sha256', 'defaults_sha256', 'kwdefaults_sha256', 'closure',
            'global_dependencies_verified', 'owner_state_verified',
            'source_authority_verified', 'code_location_bound'))
        integer(manifest['schema_version'], 1, 1)
        if (manifest['kind'] != 'loaded_python_function_v1'
                or manifest['binding_kind'] != 'function' or manifest['closure'] != 'absent'
                or canonical(manifest['callable_role']) != canonical(dict(module=module, qualname=qualname))):
            raise ValueError('original free-function manifest required')
        for key in ('global_dependencies_verified', 'owner_state_verified',
                'source_authority_verified', 'code_location_bound'):
            if manifest[key] is not False:
                raise ValueError('body manifest cannot grant authority')
        for key in ('code_sha256', 'defaults_sha256', 'kwdefaults_sha256'):
            hash_text(manifest[key])
        python = manifest['python']
        shape(python, ('implementation', 'cache_tag', 'version', 'implementation_version'))
        token(python['implementation'], 64)
        if python['cache_tag'] is not None:
            token(python['cache_tag'], 128)
        for key in ('version', 'implementation_version'):
            version = python[key]
            if type(version) is not list or len(version) != 5:
                raise ValueError('closed Python version tuple required')
            for index in (0, 1, 2, 4):
                integer(version[index], 0, 65535)
            if version[3] not in ('alpha', 'beta', 'candidate', 'final'):
                raise ValueError('unknown Python release level')
        encoded_python = canonical(python)
        if python_identity is not None and encoded_python != python_identity:
            raise ValueError('mixed policy interpreter identities')
        python_identity = encoded_python
        # FrozenFunction hashes its own ASCII manifest codec, not plan JSON.
        raw = json.dumps(manifest, ensure_ascii=True, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode('ascii')
        if sha256(raw).hexdigest() != item['body_sha256']:
            raise ValueError('retained function manifest hash differs')
    return deepcopy(value)


def physical_set_sha256(validated_carrier):
    """PROPOSED projection: caller must first run the actual carrier validator.

    Cash revision/status/keys, batch and CommitReady are deliberately absent.
    No source/quantity/authority assertion is created by hashing DATA.
    """
    body = {key: validated_carrier[key] for key in PHYSICAL_ROOT_FIELDS}
    body['fragments'] = [{key: row[key] for key in PHYSICAL_FRAGMENT_FIELDS}
        for row in validated_carrier['fragments']]
    return digest(body)


def _validate_native_source_header_common(h, *, sequence):
    """Single original source-header owner shared by retained Plan1/2 and Plan3.

    Version here identifies the original native source grammar, not a new
    monetary allocation. The 15-second bound is read maturity, not exposure.
    """
    shape(h, HEADER_FIELDS | ({'header_abi_version'} if sequence else set()))
    if sequence and (type(h['header_abi_version']) is not int or h['header_abi_version']!=2):
        raise ValueError('actual versioned native sequence header required')
    if type(h['schema']) is not int or h['schema'] not in (1, 2) or h['policy_id'] != POLICY:
        raise ValueError('unsupported batch-plan policy/schema')
    shape(h['scope'], ('bot', 'mode', 'venue', 'account_scope'))
    if (h['scope']['bot'], h['scope']['mode'], h['scope']['venue']) != ('FUTREND', 'LIVE', 'mexc'):
        raise ValueError('private native FUTREND LIVE MEXC plan required')
    hash_text(h['scope']['account_scope'])
    token(h['entry_id'], 64); token(h['symbol'], 64); token(h['position_id'], 20)
    if re.fullmatch('[1-9][0-9]{0,19}', h['position_id']) is None or h['position_type'] != 'LONG':
        raise ValueError('genuine native LONG position identity required')
    if '/' in h['symbol'] or ':' in h['symbol']:
        raise ValueError('original database base symbol required')
    stamp(h['buy_time'])
    for key in ('entry_identity_sha256', 'physical_set_sha256', 'source_policy_sha256',
            'activity_facts_sha256', 'funding_facts_sha256', 'initial_bookings_sha256', 'initial_events_sha256'):
        hash_text(h[key])
    integer(h['physical_revision'], 1)
    if integer(h['base_carrier_revision'], 1) < h['physical_revision']:
        raise ValueError('plan base cash revision precedes physical revision')
    for key in ('original_contracts', 'contract_size'):
        number(h[key], True)
    number(h['remaining_contracts'])
    if h['remaining_contracts'] < 0:
        raise ValueError('negative residual')
    if sequence:
        if (h['collector_max_pages'] is not None or h['collector_max_bytes'] is not None
                or type(h['collector_page_size']) is not int or h['collector_page_size']!=50):
            raise ValueError('actual native sequence collector grammar differs')
    else:
        for key, expected in (('collector_max_pages', 10), ('collector_page_size', 50),
                ('collector_max_bytes', MAX_PLAN_BYTES)):
            if type(h[key]) is not int or h[key] != expected:
                raise ValueError('native runtime collector bounds changed')
    shape(h['source_windows'], WINDOW_FIELDS)
    w = h['source_windows']
    for value_ms in w.values():
        integer(value_ms, 1)
    for lower, upper in (('activity_since_ms', 'activity_until_ms'),
            ('funding_since_ms', 'funding_until_ms'), ('observation_lower_ms', 'observation_upper_ms')):
        if w[lower] > w[upper]:
            raise ValueError('reversed source window')
    if (w['funding_until_ms'] > w['observation_lower_ms'] - 15000
            or w['activity_until_ms'] > w['observation_upper_ms']):
        raise ValueError('actual source observation does not close settlement/read window')
    integer(h['fragment_count'], 1, MAX_FRAGMENTS)
    integer(h['payment_count'], 0, 2**63-1 if sequence else MAX_PAYMENTS)
    canonical(h, MAX_HEADER_BYTES)
    return w


def validate_native_source_header(h):
    return _validate_native_source_header_common(h,sequence=False)


def validate_native_sequence_source_header(h):
    return _validate_native_source_header_common(h,sequence=True)


def validate_plan(value):
    if type(value) is dict and type(value.get('header')) is dict and value['header'].get('schema') == 3:
        from trading.futrend_cash_allocation_plan_v3 import validate_allocation_plan_v3
        return validate_allocation_plan_v3(value)
    shape(value, ('header', 'fragments', 'payments', 'source_facts'))
    canonical(value)
    h = value['header']
    w = validate_native_source_header(h)
    fragments, payments = value['fragments'], value['payments']
    if type(fragments) is not list or type(payments) is not list:
        raise ValueError('plain plan arrays required')
    if (integer(h['fragment_count'], 1, MAX_FRAGMENTS) != len(fragments)
            or integer(h['payment_count'], 0, MAX_PAYMENTS) != len(payments)):
        raise ValueError('plan count mismatch')
    canonical(h, MAX_HEADER_BYTES)
    consumers, orders, previous_upper = {}, set(), None
    with localcontext() as ctx:
        ctx.prec = 512
        closed_quantity = Decimal(0)
        for index, f in enumerate(fragments):
            shape(f, FRAGMENT_FIELDS); canonical(f, MAX_FRAGMENT_BYTES)
            if type(f['committed_at_plan_start']) is not bool:
                raise ValueError('exact original SQL booking membership flag required')
            consumer = token(f['consumer_id'], 512)
            order = token(f['order_id']); token(f['client_id'])
            if consumer in consumers or order in orders or f['kind'] not in ('partial', 'full'):
                raise ValueError('duplicate or invalid physical fragment')
            consumers[consumer] = f
            orders.add(order)
            closed_quantity += Decimal(str(number(f['closed_contracts'], True)))
            observed_remaining = number(f['observed_remaining_contracts'])
            if observed_remaining < 0:
                raise ValueError('actual observed residual cannot be negative')
            following = (fragments[index + 1]['accounting_basis']['pre_fragment_contracts']
                if index + 1 < len(fragments) else h['remaining_contracts'])
            if observed_remaining != following:
                raise ValueError('exact observed residual differs from the following physical state')
            report = f['reporting_snapshot']
            if f['reporting_origin'] not in ('trigger', 'recovery'):
                raise ValueError('original reporting provenance required')
            shape(report, REPORT_FIELDS)
            token(report['reason'], 512)
            if type(report['partial_sold']) is not bool:
                raise ValueError('actual prior partial status required')
            if f['reporting_origin'] == 'recovery' and (
                    report['reason'] != RECOVERY_REPORT_REASONS[f['kind']]
                    or any(report[key] is not None for key in REPORT_ROW_FIELDS | {'trigger_move_pct', 'liquidation_price'})):
                raise ValueError('recovery plan cannot invent historical reporting telemetry')
            for key in ('trigger_move_pct', 'liquidation_price'):
                if report[key] is not None:
                    number(report[key])
            for key in REPORT_ROW_FIELDS:
                report_value = report[key]
                if report_value is None or type(report_value) is bool:
                    continue
                if type(report_value) is str:
                    if len(report_value) > 512 or any(ord(c) < 32 or ord(c) == 127 for c in report_value):
                        raise ValueError('bounded original reporting scalar required')
                else:
                    number(report_value)
            if not f['closed_contracts'] <= number(f['cumulative_filled_contracts'], True) <= number(f['requested_contracts'], True):
                raise ValueError('actual cumulative/requested quantity differs')
            interval = f['execution_interval_ms']
            if type(interval) is not list or len(interval) != 2:
                raise ValueError('genuine native execution interval required')
            lower, upper = (integer(v, 1) for v in interval)
            if not lower <= integer(f['native_fill_ms'], 1) <= upper or previous_upper is not None and lower <= previous_upper:
                raise ValueError('ambiguous physical ordering')
            previous_upper = upper
            if w['observation_lower_ms'] < upper + 30000:
                raise ValueError('actual cash observation too early for native closing fill')
            number(f['execution_price'], True); number(f['execution_fee_usdt'])
            hash_text(f['execution_evidence_sha256'])
            shape(f['accounting_basis'], BASIS_FIELDS)
            basis = f['accounting_basis']
            for key in BASIS_FIELDS - {'position_identity_sha256', 'funding_booked_on_partials_known', 'entry_funding_window_unverified'}:
                if basis[key] is not None:
                    number(basis[key])
            for key in ('funding_booked_on_partials_known', 'entry_funding_window_unverified'):
                if basis[key] is not None and type(basis[key]) is not bool:
                    raise ValueError('original exact nullable basis flag required')
            if basis['entry_fee_operand'] is not None and type(basis['entry_fee_operand']) is not float:
                raise ValueError('normalized original entry-fee float or None required')
            if hash_text(basis['position_identity_sha256']) != h['entry_identity_sha256']:
                raise ValueError('entry basis identity differs')
            cost = decimal_text(f['funding_cost_decimal'])
            operands = f['trade_operands']
            shape(operands, OPERAND_FIELDS)
            # Preserve all original normalized operands; no financial recomputation here.
            for key, operand in operands.items():
                if operand is not None and type(operand) not in (str, int, float):
                    raise ValueError('original normalized trade scalar required')
                if type(operand) in (int, float):
                    number(operand)
                if type(operand) is str and len(operand.encode('utf8')) > 8192:
                    raise ValueError('trade operand exceeds original evidence budget')
            if (operands['bot_name'] != 'FUTREND' or operands['symbol'] != h['symbol']
                    or operands['entry_id'] != h['entry_id'] or operands['buy_time'] != h['buy_time']
                    or operands['exchange_order_id'] != order or operands['position_type'] != 'LONG'
                    or operands['sell_price'] != f['execution_price']
                    or operands['funding_paid'] != float(cost)):
                raise ValueError('frozen trade identity/cost/price differs')
            for key, expected in (('is_sim', 0), ('is_futures', 1), ('is_partial', int(f['kind'] == 'partial'))):
                if type(operands[key]) is not int or operands[key] != expected:
                    raise ValueError('frozen normalized trade flags differ')
            stamp(operands['sell_time'])
            day = f['economic_day']
            if type(day) is not str or len(day) != 10 or datetime.strptime(day, '%Y-%m-%d').strftime('%Y-%m-%d') != day:
                raise ValueError('canonical fragment economic day required')
        # Plans contain the entire physical history, including genuinely booked fragments.
        original = Decimal(str(h['original_contracts']))
        residual = Decimal(str(h['remaining_contracts']))
        if abs(closed_quantity + residual - original) > original * Decimal('1e-9'):
            raise ValueError('complete physical plan does not close original quantity')
        seen, allocated, previous = set(), {key: Decimal(0) for key in consumers}, None
        for payment in payments:
            shape(payment, PAYMENT_FIELDS); canonical(payment, MAX_PAYMENT_BYTES)
            if type(payment['committed_at_plan_start']) is not bool:
                raise ValueError('exact original SQL payment membership flag required')
            event = token(payment['event_id'], 20)
            if re.fullmatch('[1-9][0-9]{0,19}', event) is None or event in seen:
                raise ValueError('duplicate or invalid native payment ID')
            seen.add(event)
            when = integer(payment['settle_time_ms'], 1)
            if not w['funding_since_ms'] <= when <= w['funding_until_ms']:
                raise ValueError('payment leaves actual funding source window')
            order = (when, int(event))
            if previous is not None and order <= previous:
                raise ValueError('canonical payment ordering required')
            previous = order
            hash_text(payment['native_payment_sha256'])
            amount = decimal_text(payment['signed_cost_decimal'])
            day = payment['economic_day']
            if type(day) is not str or len(day) != 10 or datetime.strptime(day, '%Y-%m-%d').strftime('%Y-%m-%d') != day:
                raise ValueError('canonical actual local economic day required')
            target = payment['allocation_consumer_id']
            # Committed facts are immutable even when later physical facts make
            # a different chronology look possible. Actual SQL membership and
            # the old original source plan are checked by the SQL reader.
            locked = payment['committed_at_plan_start']
            if not locked and any(f['execution_interval_ms'][0] <= when <= f['execution_interval_ms'][1] for f in fragments):
                raise ValueError('ambiguous settlement versus execution interval')
            eligible = [f for f in fragments if when < f['execution_interval_ms'][0]
                and f['economic_day'] == day and not f['committed_at_plan_start']]
            expected_target = eligible[0]['consumer_id'] if eligible else None
            if payment['disposition'] == 'trade_allocation':
                if (target not in consumers or (not locked and target != expected_target)
                        or (locked and not consumers[target]['committed_at_plan_start'])):
                    raise ValueError('payment lacks a later unambiguous physical consumer')
                allocated[target] += amount
            elif (payment['disposition'] != 'settlement_adjustment' or target is not None
                    or (not locked and expected_target is not None)):
                raise ValueError('closed payment disposition required')
        # Prefix-covered events must also be in this immutable assignment inventory.
        # No synthetic historical per-event assignment is supported by this first ABI.
        for consumer, f in consumers.items():
            if allocated[consumer] != decimal_text(f['funding_cost_decimal']):
                raise ValueError('individual payment allocation does not conserve fragment cash')
        validate_sources(value['source_facts'], h, fragments, payments)
    return deepcopy(value)


def freeze_plan(value):
    plan = validate_plan(value)
    return {'plan_sha256': digest(plan), 'plan': plan}


def durable_ref(value):
    plan = validate_plan(value)
    return dict(schema=1, plan_sha256=digest(plan),
        fragment_count=len(plan['fragments']), payment_count=len(plan['payments']))


def batch_descriptor(value):
    """One private descriptor derived from the complete plan, without WAL/ACK.

    allocation_count counts physical consumers (128 cap); allocation_digest
    commits to the full bounded per-event allocation inventory (500 cap).
    """
    plan = validate_plan(value)
    h = plan['header']
    body = dict(schema=1, policy_id=h['policy_id'], physical_revision=h['physical_revision'],
        physical_set_sha256=h['physical_set_sha256'], source_windows=deepcopy(h['source_windows']),
        source_digests=dict(entry_identity_sha256=h['entry_identity_sha256'],
            activity_facts_sha256=h['activity_facts_sha256'],
            funding_facts_sha256=h['funding_facts_sha256'],
            bookings_read_sha256=h['initial_bookings_sha256'],
            cash_events_read_sha256=h['initial_events_sha256'],
            source_policy_sha256=h['source_policy_sha256']),
        allocation_digest=digest(plan['payments']), allocation_count=len(plan['fragments']),
        durable_ref=durable_ref(plan))
    result = dict(body, batch_sha256=digest(body), commit_ready=None)
    canonical(result, 16384)
    return result
