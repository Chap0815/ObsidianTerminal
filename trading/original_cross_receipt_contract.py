"""Closed CROSS software receipt data; JSON never supplies native authority.

Basket operation identities and position entry generations are separate. This
first contract has no portfolio cash, private funding or training label claim.
"""
import math

from trading.native_finance_receipt_contract import (
    _shape, _hex, _text, _scope, _clock, FALSE_FLAGS,
)
from trading.original_persistence_receipts import MAX_FACT_BYTES, canonical, digest


OBSERVATION_FLAGS = dict(source_authority_verified=False,
    account_truth_verified=False, entry_fill_verified=False,
    paid_fee_knownness_verified=False, funding_knownness_verified=False,
    cash_label_qualified=False, serving_authorized=False)
CROSS_CAS_RECEIPT_PHASES = {
    'original_cross_slot_commit_receipt_v1': 'finish',
    'original_cross_recovery_claim_receipt_v1': 'claim',
}
OBSERVATION_SPECS = {
    'original_cross_market_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation','validate_original_cross_market_observation',
        'original_cross_market_observation_v1'),
    'original_cross_candidate_commit_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation','validate_original_cross_candidate_commit_observation',
        'original_cross_candidate_commit_observation_v1'),
    'original_cross_feature_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation','validate_original_cross_feature_observation',
        'original_cross_feature_observation_v1'),
    'original_cross_admission_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation','validate_original_cross_admission_observation',
        'original_cross_admission_observation_v1'),
    'original_cross_basket_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation', 'validate_original_cross_basket_observation',
        'original_cross_basket_observation_v1'),
    'original_cross_topup_scope_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation', 'validate_original_cross_topup_scope_observation',
        'original_cross_topup_scope_observation_v1'),
    'original_cross_entry_receipt_v1': ('trading.original_cross_runtime_capture',
        'inspect_original_cross_observation', 'validate_original_cross_entry_observation',
        'original_cross_entry_observation_v1'),
    'original_cross_state_receipt_v1': ('trading.original_cross_state_capture',
        'inspect_original_cross_state_observation', 'validate_original_cross_state_observation',
        'original_cross_state_write_observation_v1'),
    **{kind: ('trading.native_cross_risk_param_capture',
        'inspect_native_cross_risk_param_observation', 'validate_native_cross_risk_param_observation',
        'native_cross_risk_cas_commit_observation_v1') for kind in CROSS_CAS_RECEIPT_PHASES},
}
_COMMON = {'schema_version', 'kind', 'observation_id', 'scope', 'operation_id',
    'invocation_id', 'basket_operation_id', 'caller_loaded', 'observed_interval',
    'verification_flags'}
_CROSS_APPLY_LEGACY_POLICY_ROLES = (
    'trading.cross_execution_policy.run_cross_apply',
    'trading.cross_execution_policy.run_cross_neutrality',
    'core.cross_bot.CrossBot._enforce_neutrality',
    'core.cross_bot._cross_apply_services',
    'core.cross_bot._cross_apply_claim_check',
    'core.cross_bot._cross_apply_balance_reader',
    'trading.original_cross_runtime_capture.observe_original_cross_apply_policy',
)
_CROSS_APPLY_POLICY_ROLES = (
    *_CROSS_APPLY_LEGACY_POLICY_ROLES, 'core.cross_bot.CrossBot._neutrality_book_legs',
)
_NUMERIC_RESULT = ('contracts', 'contract_size', 'fill_price', 'leverage', 'margin_usdt', 'fees_paid')
_RESULT = (*_NUMERIC_RESULT, 'entry_verified', 'margin_from_fill', 'quantity_unit')


def _same(left, right):
    if canonical(left) != canonical(right):
        raise ValueError('original CROSS binding differs')


def _bounded(value):
    if len(canonical(value)) > MAX_FACT_BYTES:
        raise ValueError('original CROSS receipt exceeds its byte bound')


def _domain(scope):
    _scope(scope)
    if scope['bot'] != 'CROSS' or scope['market_type'] != 'swap':
        raise ValueError('explicit CROSS swap domain required')


def _numeric(value, *, nullable=True, signed=False):
    if value is None and nullable:
        return
    if type(value) not in (int, float):
        raise ValueError('finite original CROSS numeric operand required')
    try:
        valid = math.isfinite(value)
    except OverflowError:
        valid = False
    if not valid or (not signed and value < 0):
        raise ValueError('invalid original CROSS numeric operand')


def _interval(value):
    _shape(value, ('monotonic_before_ns', 'monotonic_after_ns', 'clock_before', 'clock_after'))
    for key in ('monotonic_before_ns', 'monotonic_after_ns'):
        if type(value[key]) is not int or not 0 <= value[key] < 2**63:
            raise ValueError('bounded CROSS monotonic observation required')
    if value['monotonic_before_ns'] > value['monotonic_after_ns']:
        raise ValueError('ordered CROSS observation interval required')
    _clock(value['clock_before']); _clock(value['clock_after'])


def _caller(value, allowed):
    _shape(value, ('module', 'qualname', 'manifest_sha256'))
    if value['module'] != 'core.cross_bot' or value['qualname'] not in allowed:
        raise ValueError('original CROSS caller role required')
    _hex(value['manifest_sha256'])


def _common(value):
    if type(value['schema_version']) is not int or value['schema_version'] != 1:
        raise ValueError('original CROSS observation schema1 required')
    _hex(value['observation_id'], 32); _hex(value['basket_operation_id'], 32)
    _domain(value['scope'])
    _text(value['operation_id'], 256); _text(value['invocation_id'], 256)
    _interval(value['observed_interval'])
    _same(value['verification_flags'], OBSERVATION_FLAGS)


def _state_reference(value):
    if value is None:
        return
    _shape(value, ('kind', 'id', 'sha256', 'writer_id', 'revision'))
    if value['kind'] != 'original_cross_state_write_observation_v1':
        raise ValueError('own CROSS state observation reference required')
    _hex(value['id'], 32); _hex(value['sha256']); _text(value['writer_id'], 256)
    if type(value['revision']) is not int or not 0 < value['revision'] < 2**63:
        raise ValueError('native CROSS writer revision required')


def validate_original_cross_basket_observation(value):
    """Validate data only; a caller manifest in JSON is not a native proof."""
    fields = _COMMON | {'phase', 'slot', 'target_payload_sha256', 'legs'}
    if type(value) is not dict:
        _shape(value, fields)  # Preserve the closed-shape rejection before membership.
    if 'apply_policy_loaded' in value:
        fields = fields | {'apply_policy_loaded'}
    if 'apply_universe_ref' in value:
        fields = fields | {'apply_universe_ref'}
    _shape(value, fields)
    _common(value)
    # Legacy baskets remain readable, but carry no shared-algorithm coverage.
    if 'apply_policy_loaded' in value:
        if value['phase'] not in ('apply_started', 'apply_completed', 'apply_incomplete'):
            raise ValueError('shared apply source roles require an apply phase')
        pins = value['apply_policy_loaded']
        roles = (_CROSS_APPLY_LEGACY_POLICY_ROLES
                 if type(pins) is dict and set(pins) == set(_CROSS_APPLY_LEGACY_POLICY_ROLES)
                 else _CROSS_APPLY_POLICY_ROLES)
        _shape(pins, roles)
        for loaded_manifest_sha in value['apply_policy_loaded'].values():
            _hex(loaded_manifest_sha)
    if 'apply_universe_ref' in value:
        if value['phase'] != 'apply_started' or 'apply_policy_loaded' not in value:
            raise ValueError('CROSS universe reference requires an original apply start')
        from trading.original_cross_market_contract import ref
        ref(value['apply_universe_ref'])
    if value['kind'] != 'original_cross_basket_observation_v1':
        raise ValueError('original CROSS basket kind required')
    _caller(value['caller_loaded'], ('CrossBot._apply_target_book', 'CrossBot._topup_tick'))
    if value['phase'] not in ('apply_started', 'apply_completed', 'apply_incomplete',
            'retained_tick', 'veto', 'neutrality_close'):
        raise ValueError('closed CROSS basket phase required')
    if value['slot'] is not None and (type(value['slot']) is not int or not 0 <= value['slot'] < 2**63):
        raise ValueError('actual CROSS slot or unknown required')
    if value['target_payload_sha256'] is not None:
        _hex(value['target_payload_sha256'])
    if type(value['legs']) is not list or len(value['legs']) > 128:
        raise ValueError('bounded CROSS leg roster required')
    symbols = set(); entries = set()
    for leg in value['legs']:
        _shape(leg, ('symbol', 'direction', 'entry_id', 'relation', 'prior_entry_id'))
        _text(leg['symbol'], 80); _text(leg['entry_id'], 64, nullable=True)
        _text(leg['prior_entry_id'], 64, nullable=True)
        if leg['direction'] not in ('LONG', 'SHORT') or leg['relation'] not in ('new', 'retained', 'topup'):
            raise ValueError('explicit CROSS leg direction/relation required')
        if leg['symbol'] in symbols:
            raise ValueError('one original CROSS leg per symbol required')
        symbols.add(leg['symbol'])
        if leg['entry_id'] is not None:
            if leg['entry_id'] in entries:
                raise ValueError('CROSS entry generation reused across legs')
            entries.add(leg['entry_id'])
        if leg['relation'] == 'new' and leg['prior_entry_id'] is not None:
            raise ValueError('new CROSS leg cannot adopt an earlier entry')
        if leg['relation'] in ('retained', 'topup') and (
                leg['entry_id'] is None or leg['prior_entry_id'] != leg['entry_id']):
            raise ValueError('retained/topup CROSS leg must preserve its actual entry generation')
    _bounded(value)
    return value


def validate_original_cross_topup_scope_observation(value):
    """Scope evidence only: no fill, no retained no-order or commit grant."""
    _shape(value, _COMMON | {'phase', 'slot', 'target_payload_sha256', 'planned',
                             'before_generations', 'after_generations'})
    _common(value)
    if value['kind'] != 'original_cross_topup_scope_observation_v1':
        raise ValueError('original CROSS topup scope kind required')
    _caller(value['caller_loaded'], ('CrossBot._topup_tick',))
    if value['phase'] not in ('leg_calls_returned', 'early_return', 'interrupted'):
        raise ValueError('original CROSS topup scope phase required')
    if type(value['slot']) is not int or not 0 <= value['slot'] < 2**63:
        raise ValueError('original CROSS topup slot required')
    _hex(value['target_payload_sha256'])
    planned = value['planned']
    if type(planned) is not list or not 1 <= len(planned) <= 128:
        raise ValueError('bounded original CROSS topup plan required')
    symbols = set()
    for leg in planned:
        _shape(leg, ('symbol', 'direction'))
        _text(leg['symbol'], 80)
        if leg['symbol'] in symbols or leg['direction'] not in ('LONG', 'SHORT'):
            raise ValueError('unique original CROSS topup leg required')
        symbols.add(leg['symbol'])
    for field in ('before_generations', 'after_generations'):
        generations = value[field]
        if type(generations) is not dict or len(generations) > 128:
            raise ValueError('bounded original CROSS topup generations required')
        for symbol, entry_id in generations.items():
            _text(symbol, 80)
            _text(entry_id, 64, nullable=True)
    _bounded(value)
    return value


def validate_original_cross_entry_observation(value):
    keys = _COMMON | {'entry_id', 'symbol', 'direction', 'requested_contracts',
        'native_result', 'original_order', 'state_event_ref'}
    if type(value) is dict and 'rebalance_sizing' in value:
        keys.add('rebalance_sizing')
    _shape(value, keys)
    _common(value)
    if value['kind'] != 'original_cross_entry_observation_v1':
        raise ValueError('original CROSS entry kind required')
    _caller(value['caller_loaded'], ('CrossBot._open_leg',))
    _text(value['entry_id'], 64); _text(value['symbol'], 80)
    if value['direction'] not in ('LONG', 'SHORT'):
        raise ValueError('actual original CROSS direction required')
    _numeric(value['requested_contracts'])
    result = value['native_result']; _shape(result, _RESULT)
    for key in _NUMERIC_RESULT:
        _numeric(result[key], signed=(key == 'fees_paid'))
    if 'rebalance_sizing' in value:
        _validate_rebalance_entry_sizing(value, value['rebalance_sizing'])
    for key in ('entry_verified', 'margin_from_fill'):
        if type(result[key]) is not bool:
            raise ValueError('original CROSS final state flags required')
    if result['quantity_unit'] != ('exchange_contracts' if value['scope']['mode'] == 'LIVE' else 'simulated_base_units'):
        raise ValueError('original CROSS quantity unit differs from its actual mode')
    _state_reference(value['state_event_ref'])
    if (result['entry_verified'] or result['margin_from_fill']) and value['state_event_ref'] is None:
        raise ValueError('original final-promotion reference required for verified state basis')
    if result['entry_verified'] and any(result[key] is None or result[key] <= 0
            for key in ('contracts', 'contract_size', 'fill_price', 'leverage')):
        raise ValueError('verified entry requires its actual original fill operands')
    if result['margin_from_fill'] and (result['margin_usdt'] is None or result['margin_usdt'] <= 0):
        raise ValueError('verified margin requires its actual original margin operand')
    order = value['original_order']
    if order is not None:
        _shape(order, ('id', 'clientOrderId', 'side', 'amount', 'filled', 'remaining',
            'average', 'price', 'cost', 'status', 'timestamp'))
        for key in ('id', 'clientOrderId', 'status'):
            _text(order[key], 256, nullable=True)
        if order['side'] not in ('buy', 'sell', None):
            raise ValueError('native order side or unknown required')
        if order['side'] is not None and order['side'] != ('buy' if value['direction'] == 'LONG' else 'sell'):
            raise ValueError('CROSS native entry order side differs')
        for key in ('amount', 'filled', 'remaining', 'average', 'price', 'cost'):
            _numeric(order[key])
        if order['timestamp'] is not None and (type(order['timestamp']) is not int
                or not 0 < order['timestamp'] < 2**63):
            raise ValueError('native order timestamp or unknown required')
    _bounded(value)
    return value


def _validate_rebalance_entry_sizing(value, sizing):
    operands = ('planned_notional_usdt', 'planned_gross_cap_usdt', 'reference_price',
        'request_cost_usdt', 'margin_per_leg_operand_usdt')
    _shape(sizing, (*operands, 'policy_manifest_sha256', 'free_margin_check_leg_count',
        'free_margin_check_passed'))
    _hex(sizing['policy_manifest_sha256'])
    for key in operands:
        _numeric(sizing[key], nullable=False)
    contracts = value['requested_contracts']
    contract_size = value['native_result']['contract_size']
    count = sizing['free_margin_check_leg_count']
    if (value['scope']['mode'] != 'LIVE' or contracts is None or contracts <= 0
            or contract_size is None or contract_size <= 0 or any(sizing[key] <= 0 for key in operands)
            or type(count) is not int or not 0 < count < 2**31
            or sizing['free_margin_check_passed'] is not True
            or sizing['planned_notional_usdt'] > sizing['planned_gross_cap_usdt']
            or sizing['request_cost_usdt'] != contracts * contract_size * sizing['reference_price']):
        raise ValueError('original CROSS rebalance sizing operands differ')


def validate_original_cross_receipt(value):
    _shape(value, ('schema_version', 'kind', 'record_id', 'operation_id', 'invocation_id',
        'request_sha256', 'source_policy_sha256', 'scope', 'generation', 'producer_id',
        'observation', 'observation_sha256', 'verification_flags'))
    if type(value['schema_version']) is not int or value['schema_version'] != 3:
        raise ValueError('original CROSS receipt schema3 required')
    if value['kind'] not in OBSERVATION_SPECS:
        raise ValueError('closed original CROSS receipt kind required')
    _hex(value['record_id'], 32)
    for key in ('operation_id', 'invocation_id', 'producer_id'):
        _text(value[key], 256)
    for key in ('request_sha256', 'source_policy_sha256', 'observation_sha256'):
        _hex(value[key])
    _text(value['generation'], 64, nullable=True); _domain(value['scope'])
    _same(value['verification_flags'], FALSE_FLAGS)
    if value['kind'] in CROSS_CAS_RECEIPT_PHASES:
        from trading.native_cross_risk_param_capture import validate_native_cross_risk_param_observation
        observation = validate_native_cross_risk_param_observation(value['observation'])
        if (observation['kind'] != 'native_cross_risk_cas_commit_observation_v1'
                or observation['phase'] != CROSS_CAS_RECEIPT_PHASES[value['kind']]
                or observation['operation_kind'] != 'rebalance'
                or observation['readback_matches_committed_row'] is not True
                or value['generation'] is not None):
            if value['kind'] == 'original_cross_slot_commit_receipt_v1':
                raise ValueError('original completed CROSS rebalance slot commit required')
            raise ValueError('original CROSS rebalance recovery claim required')
    elif value['kind'] == 'original_cross_market_receipt_v1':
        from trading.original_cross_market_contract import validate_original_cross_market_observation
        observation = validate_original_cross_market_observation(value['observation'])
        if value['generation'] is not None:
            raise ValueError('pre-basket market observation cannot mint leg generation')
    elif value['kind'] == 'original_cross_state_receipt_v1':
        from trading.original_cross_state_capture import validate_original_cross_state_observation
        observation = validate_original_cross_state_observation(value['observation'])
        if observation['state'] != 'RECORDED':
            raise ValueError('opaque original CROSS state ACK required for this receipt')
    elif value['kind'] == 'original_cross_candidate_commit_receipt_v1':
        observation = validate_original_cross_candidate_commit_observation(value['observation'])
    elif value['kind'] == 'original_cross_feature_receipt_v1':
        observation = validate_original_cross_feature_observation(value['observation'])
    elif value['kind'] == 'original_cross_admission_receipt_v1':
        observation = validate_original_cross_admission_observation(value['observation'])
    elif value['kind'] == 'original_cross_entry_receipt_v1':
        observation = validate_original_cross_entry_observation(value['observation'])
    elif value['kind'] == 'original_cross_topup_scope_receipt_v1':
        observation = validate_original_cross_topup_scope_observation(value['observation'])
        if value['generation'] is not None:
            raise ValueError('topup scope cannot become a leg entry generation')
    else:
        observation = validate_original_cross_basket_observation(value['observation'])
        if value['generation'] is not None:
            raise ValueError('basket operation cannot become a leg entry generation')
    if observation['kind'] != OBSERVATION_SPECS[value['kind']][3]:
        raise ValueError('original CROSS observation kind differs')
    context_keys = ('scope',) if value['kind'] in CROSS_CAS_RECEIPT_PHASES else (
        'operation_id', 'invocation_id', 'scope')
    for key in context_keys:
        _same(observation[key], value[key])
    if value['generation'] is not None and value['generation'] != observation.get('entry_id'):
        raise ValueError('original CROSS leg entry generation differs')
    _same(value['observation_sha256'], digest(observation)); _bounded(value)
    return value


"""Append-only closed CROSS Raw21/admission contract proposal.

The existing OBSERVATION_SPECS and validate_original_cross_receipt dispatch
must add these two kinds. No existing entry/basket/state facts are upgraded.
"""

_CROSS_FEATURE_ORDER = (
    'score', 'spread_bps', 'side_sign', 'target_side_count', 'rank_position',
    'rank_count', 'return_pct', 'funding_rate_pct', 'universe_count',
    'universe_median_return_pct', 'universe_dispersion_pct', 'market_breadth_positive_pct',
    'long_short_separation_pct', 'separation_to_dispersion', 'btc_return_pct',
    'btc_realized_vol_24h_pct', 'average_pairwise_correlation', 'correlation_pair_count',
    'liquidity_max_symbol_share', 'expected_funding_carry_8h_pct', 'funding_coverage',
)
_CROSS_FEATURE_UNITS = (
    'quality_score_points_0_100', 'basis_points', 'direction_sign', 'count',
    'ordinal', 'count', 'percentage_points', 'percentage_points', 'count',
    'percentage_points', 'percentage_points', 'percentage_points', 'percentage_points',
    'ratio', 'percentage_points', 'percentage_points', 'correlation', 'count',
    'fraction', 'original_public_carry_8h_percentage_points', 'fraction',
)
_CROSS_FEATURE_ROLE_NAMES = (
    'core.cross_bot.CrossBot._open_leg', 'core.cross_bot.CrossBot._prepare_cross_live_entries',
    'core.cross_bot.CrossBot._score_cross_entry_quality',
    'core.cross_bot.CrossBot._calculate_cross_entry_quality',
    'core.cross_bot.CrossBot._cross_entry_book', 'trading.entry_quality.score_cross_leg_entry',
    'trading.expectancy_telemetry.expectancy_feature_value',
    'trading.expectancy_telemetry.expectancy_feature_bps',
)


def _cross_feature_subject(value):
    _common(value)
    _caller(value['caller_loaded'], ('CrossBot._open_leg',))
    _text(value['entry_id'], 64); _text(value['symbol'], 80)
    if value['direction'] not in ('LONG','SHORT'):
        raise ValueError('actual original CROSS feature direction required')


def _cross_raw_fact(value):
    _shape(value, ('status','value','source_type'))
    _text(value['source_type'],64)
    status = value['status']
    if status == 'numeric':
        _numeric(value['value'],nullable=False,signed=True)
        if value['source_type'] != type(value['value']).__name__:
            raise ValueError('original CROSS numeric source type differs')
    elif status == 'original_direction':
        if value['value'] not in ('LONG','SHORT') or value['source_type']!='str':
            raise ValueError('original CROSS side operand required')
    elif status == 'invalid_boolean':
        if type(value['value']) is not bool or value['source_type']!='bool':
            raise ValueError('original CROSS invalid boolean metadata differs')
    elif status == 'empty':
        if value['value']!='' or value['source_type']!='str':
            raise ValueError('original empty CROSS operand differs')
    elif status in ('missing','invalid_nonfinite','unsupported_type',
            'derived_score_error','original_derived_score'):
        if value['value'] is not None:
            raise ValueError('unknown CROSS source cannot acquire a scalar')
    else:
        raise ValueError('closed original CROSS raw status required')


def validate_original_cross_feature_observation(value):
    _shape(value,_COMMON | {'entry_id','symbol','direction','feature_schema','feature_schema_version',
        'feature_order','features','producer_loaded','producer_span_basis','upstream_market_utc_window',
        'candidate_persistence','exact_feature_map_sha256','original_book_call'})
    _cross_feature_subject(value)
    if (value['kind']!='original_cross_feature_observation_v1'
            or value['feature_schema']!='original_cross_preentry_v2'
            or type(value['feature_schema_version']) is not int or value['feature_schema_version']!=2
            or value['feature_order']!=list(_CROSS_FEATURE_ORDER)):
        raise ValueError('original CROSS Raw21 schema required')
    if type(value['features']) is not list or len(value['features'])!=21:
        raise ValueError('21 original CROSS operand/output rows required')
    for row,name,unit in zip(value['features'],_CROSS_FEATURE_ORDER,_CROSS_FEATURE_UNITS):
        _shape(row,('name','unit','raw_operand_unit','raw','original_consumer_value','original_numeric_output_known',
            'original_raw_operand_known','policy_fallback_used','native_market_measurement_known'))
        if row['name']!=name or row['unit']!=unit:
            raise ValueError('original CROSS feature name/unit differs')
        expected_raw_unit = ('not_applicable_derived_score' if name=='score' else
            'percentage_points' if name=='spread_bps' else 'direction_label' if name=='side_sign' else unit)
        _same(row['raw_operand_unit'],expected_raw_unit)
        _cross_raw_fact(row['raw']); _cross_raw_fact(row['original_consumer_value'])
        for key in ('original_numeric_output_known','original_raw_operand_known',
                'policy_fallback_used','native_market_measurement_known'):
            if type(row[key]) is not bool:
                raise ValueError('explicit CROSS knownness boolean required')
        _same(row['original_numeric_output_known'],row['original_consumer_value']['status']=='numeric'
            and row['raw']['status']!='derived_score_error')
        _same(row['original_raw_operand_known'],row['raw']['status'] in ('numeric','original_direction'))
        _same(row['policy_fallback_used'],name in ('spread_bps','target_side_count')
            and row['raw']['status'] in ('missing','empty'))
        _same(row['native_market_measurement_known'],False)
    _shape(value['producer_loaded'],_CROSS_FEATURE_ROLE_NAMES)
    book=value['original_book_call']
    _shape(book,('kind','call_id','caller_loaded','target_loaded_manifest_sha256','observed_interval'))
    _same(book['kind'],'original_cross_book_call_v1'); _hex(book['call_id'],32)
    _caller(book['caller_loaded'],('CrossBot._open_leg',)); _interval(book['observed_interval'])
    _hex(book['target_loaded_manifest_sha256'])
    _same(book['target_loaded_manifest_sha256'],value['producer_loaded']['core.cross_bot.CrossBot._cross_entry_book'])
    if book['observed_interval']['monotonic_after_ns']>value['observed_interval']['monotonic_before_ns']:
        raise ValueError('original CROSS book call must precede quality/map phase')
    _shape(value['producer_loaded'],_CROSS_FEATURE_ROLE_NAMES)
    for manifest in value['producer_loaded'].values():
        _hex(manifest)
    _same(value['producer_span_basis'],'actual_quality_and_caller_map_computation_v1')
    _same(value['upstream_market_utc_window'],None)
    if value['exact_feature_map_sha256'] is not None:
        _hex(value['exact_feature_map_sha256'])
    persistence=value['candidate_persistence']
    _shape(persistence,('status','persisted_schema_version','native_candidate_commit_ack_verified'))
    _same(persistence,dict(status='unknown',persisted_schema_version=None,native_candidate_commit_ack_verified=False))
    _bounded(value)
    return value


def validate_original_cross_admission_observation(value):
    _shape(value,_COMMON | {'entry_id','symbol','direction','feature_observation_id',
        'feature_observation_sha256','admission_loaded_sha256','request','decision',
        'native_argument_identity_verified','exact_feature_content_verified'})
    _cross_feature_subject(value)
    if value['kind']!='original_cross_admission_observation_v1' or value['scope']['mode']!='LIVE':
        raise ValueError('original LIVE CROSS admission required; SIM has none')
    _hex(value['feature_observation_id'],32)
    _hex(value['feature_observation_sha256']); _hex(value['admission_loaded_sha256'])
    _same(value['native_argument_identity_verified'],True)
    if type(value['exact_feature_content_verified']) is not bool:
        raise ValueError('explicit CROSS exact-map knownness required')
    request=value['request']
    _shape(request,('intent_id','bot_name','symbol','side','requested_notional','portfolio_mode',
        'expectancy_mode','account_type','portfolio_limits','features','exact_feature_map_sha256'))
    if request['exact_feature_map_sha256'] is not None:
        _hex(request['exact_feature_map_sha256'])
    elif value['exact_feature_content_verified'] is True:
        raise ValueError('unknown CROSS map content cannot be verified')
    _same(request['intent_id'],value['entry_id']); _same(request['bot_name'],'CROSS')
    _same(request['side'],value['direction']); _same(request['symbol'],value['symbol']+'/USDT:USDT')
    _same(request['account_type'],'futures'); _numeric(request['requested_notional'],nullable=False)
    for key in ('portfolio_mode','expectancy_mode'):
        if request[key] not in ('disabled','shadow','enforce'):
            raise ValueError('original CROSS gate mode required')
    _shape(request['portfolio_limits'],('max_gross_pct','max_net_pct','min_free_pct','max_cluster_pct',
        'max_beta_pct','snapshot_max_age_seconds'))
    for item in request['portfolio_limits'].values():
        _cross_raw_fact(item)
    if type(request['features']) is not list or len(request['features'])!=21:
        raise ValueError('exact matching original CROSS consumer21 required')
    for item in request['features']:
        _cross_raw_fact(item)
    decision=value['decision']
    _shape(decision,('allowed','portfolio_allowed','expectancy_allowed','expected_net_bps',
        'probability_positive','model_version','reason'))
    for key in ('allowed','portfolio_allowed','expectancy_allowed'):
        if type(decision[key]) is not bool:
            raise ValueError('original admission decision boolean required')
    _same(decision['allowed'],decision['portfolio_allowed'] is True and decision['expectancy_allowed'] is True)
    for key in ('expected_net_bps','probability_positive'):
        _numeric(decision[key],signed=True)
    _text(decision['model_version'],256); _text(decision['reason'],256)
    _bounded(value)
    return value


"""Additive closed candidate-commit data contract; no JSON authority issuer."""

_CROSS_CANDIDATE_ROW_COLUMNS = {
    'expectancy_candidates': ('entry_id','bot_name','symbol','mode','candidate_time',
        'schema_version','features_json','created_at'),
    'expectancy_candidate_context': ('entry_id','direction','created_at'),
    'expectancy_candidate_regime_context': ('entry_id','evidence_state','reason','regime',
        'observed_at','btc_24h','btc_7d','fear_greed','source','created_at'),
    'expectancy_candidate_decisions': ('entry_id','score','minimum_score','label',
        'reasons_json','would_block','created_at'),
    'entry_lifecycle_events': ('entry_id','stage','bot_name','mode','symbol','reason','observed_at'),
    'candidate_microstructure': ('entry_id','stage','bot_name','mode','symbol',
        'measured_at','source','sequence_status','payload_json'),
}
_CROSS_CANDIDATE_PROFILE_ROLES = (
    'core.cross_bot.CrossBot._open_leg',
    'trading.expectancy_telemetry.emit_expectancy_candidate',
    'trading.expectancy_telemetry._finite',
    'trading.expectancy_telemetry._quality_decision',
    'core.database.save_expectancy_candidate',
    'core.database._run_migrations',
    'core.database._causal_entry_id_db',
    'core.database._required_text_db',
    'core.database._trade_timestamp_db',
    'core.database._positive_integer_db',
    'core.database._required_finite_float_db',
    'core.database._candidate_regime_snapshot_db',
    'core.database._utcnow_str',
    'core.database._utcnow',
    'trading.native_finance_capture._state',
    'trading.native_finance_journal._cap',
    'trading.native_finance_journal._check_context',
    'trading.native_finance_journal._namespace_fence',
    'trading.expectancy_artifact_store._new_owner',
    'trading.expectancy_artifact_store._TrackedConnection.execute',
    'trading.expectancy_artifact_store._sql',
    'trading.original_feature_observation._sample',
    'trading.original_cross_runtime_capture._sample',
    'trading.original_cross_runtime_capture.prepare_original_cross_candidate_commit',
    'trading.original_cross_runtime_capture.begin_original_cross_candidate_commit',
    'trading.original_cross_runtime_capture.acknowledge_original_cross_candidate_commit',
    'trading.original_cross_runtime_capture._cross_candidate_functions',
    'trading.original_cross_runtime_capture._cross_candidate_deadline',
    'trading.original_cross_runtime_capture._cross_candidate_queries',
    'trading.original_cross_runtime_capture._cross_candidate_fence',
    'trading.original_cross_runtime_capture._cross_candidate_metadata',
    'trading.original_cross_runtime_capture._cross_candidate_hook_position',
    'trading.original_cross_runtime_capture._cross_candidate_registration',
    'trading.original_cross_runtime_capture._cross_candidate_actual_frame',
    'trading.original_cross_runtime_capture._cross_candidate_native_connection',
    'trading.original_cross_runtime_capture._cross_candidate_row',
    'trading.original_cross_runtime_capture._cross_candidate_read',
    'trading.original_cross_runtime_capture.drain_original_cross_candidate_cleanup',
)


def _cross_candidate_json_object(text):
    import json
    if type(text) is not str or len(text.encode('utf8'))>65536:
        raise ValueError('bounded original candidate JSON object required')
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:
                raise ValueError('duplicate original candidate JSON key')
            result[key]=value
        return result
    value=json.loads(text,object_pairs_hook=pairs,
        parse_constant=lambda _: (_ for _ in ()).throw(ValueError('nonfinite candidate JSON')))
    if type(value) is not dict:
        raise ValueError('original candidate JSON must be an object')
    canonical(value)
    return value


def _cross_candidate_validate_row(value,table,entry_id):
    _shape(value,('rowid','values'))
    if type(value['rowid']) is not int or not 0<value['rowid']<2**63:
        raise ValueError('native candidate rowid must be positive signed64')
    _shape(value['values'],_CROSS_CANDIDATE_ROW_COLUMNS[table])
    _same(value['values']['entry_id'],entry_id)
    if len(canonical(value['values']))>65536:
        raise ValueError('native candidate row byte bound exceeded')
    for item in value['values'].values():
        if item is not None and type(item) not in (str,int,float):
            raise ValueError('closed scalar native candidate row required')
        if type(item) in (int,float):
            _numeric(item,nullable=False,signed=True)


def validate_original_cross_candidate_commit_observation(value):
    _shape(value,_COMMON|{'entry_id','symbol','direction','generation_registration',
        'sink_loaded_manifest_sha256','caller_loaded_profiles','actual_sql_values_sha256',
        'actual_insert_params','actual_insert_params_sha256','actual_candidate_row',
        'actual_context_direction','actual_child_rows','selected_feature_schema_version',
        'selected_feature_names','normalized_feature_map_sha256','raw21_observation_ref',
        'raw21_argument_identity_verified','raw21_exact_content_verified','raw21_exact_feature_map_sha256',
        'insert_outcome','current_call_commit_observation','native_postcommit_read_observation',
        'original_first_insert_ack_verified'})
    _common(value); _caller(value['caller_loaded'],('CrossBot._open_leg',))
    _same(value['kind'],'original_cross_candidate_commit_observation_v1')
    _text(value['entry_id'],64); _text(value['symbol'],80)
    if value['direction'] not in ('LONG','SHORT'):
        raise ValueError('original candidate direction required')
    _same(value['actual_context_direction'],value['direction'])
    generation=value['generation_registration']
    _shape(generation,('generation_id','registration_ref','registry_namespace_sha256',
        'database_identity','registry_identity','candidate_schema_sha256'))
    _hex(generation['generation_id'],32)
    for name in ('registration_ref','registry_namespace_sha256','candidate_schema_sha256'):
        _hex(generation[name])
    for name in ('database_identity','registry_identity'):
        identity=generation[name]
        _shape(identity,('volume_id','file_id','path_sha256','namespace_sha256'))
        _text(identity['volume_id'],64); _text(identity['file_id'],64)
        _hex(identity['path_sha256']); _hex(identity['namespace_sha256'])
    _shape(value['caller_loaded_profiles'],_CROSS_CANDIDATE_PROFILE_ROLES)
    for manifest in value['caller_loaded_profiles'].values():
        _hex(manifest)
    _same(value['sink_loaded_manifest_sha256'],value['caller_loaded_profiles']['core.database.save_expectancy_candidate'])
    _same(value['caller_loaded']['manifest_sha256'],value['caller_loaded_profiles']['core.cross_bot.CrossBot._open_leg'])
    row=value['actual_candidate_row']; _cross_candidate_validate_row(row,'expectancy_candidates',value['entry_id'])
    candidate=row['values']
    _same(candidate['bot_name'],'CROSS'); _same(candidate['mode'],value['scope']['mode'])
    _same(candidate['symbol'],value['symbol'])
    _text(candidate['candidate_time'],32); _text(candidate['created_at'],32)
    schema=value['selected_feature_schema_version']
    if type(schema) is not int or schema not in (1,2):
        raise ValueError('only actual Legacy4/Raw21 candidate schemas are readable')
    _same(candidate['schema_version'],schema)
    names=_CROSS_FEATURE_ORDER if schema==2 else _CROSS_FEATURE_ORDER[:4]
    _same(value['selected_feature_names'],list(names))
    features=_cross_candidate_json_object(candidate['features_json'])
    _shape(features,names)
    for number in features.values():
        if type(number) is not float:
            raise ValueError('original _finite-normalized candidate float required')
        _numeric(number,nullable=False,signed=True)
    if not 0<=features['score']<=100 or features['side_sign']*(1 if value['direction']=='LONG' else -1)<=0:
        raise ValueError('original candidate score/direction policy differs')
    _same(value['normalized_feature_map_sha256'],digest(features))
    operands=[candidate[name] for name in _CROSS_CANDIDATE_ROW_COLUMNS['expectancy_candidates'][:7]]
    _same(value['actual_sql_values_sha256'],digest(operands))
    insert=value['actual_insert_params']
    if type(insert) is not list or len(insert)!=8:
        raise ValueError('actual original candidate INSERT8 operands required')
    _same(insert[:7],operands); _text(insert[7],32)
    _same(value['actual_insert_params_sha256'],digest(insert))
    first=value['original_first_insert_ack_verified']
    if type(first) is not bool or value['insert_outcome'] not in ('inserted','existing_exact'):
        raise ValueError('explicit original candidate insert outcome required')
    _same(first,value['insert_outcome']=='inserted')
    if first:
        _same(insert[7],candidate['created_at'])
    children=value['actual_child_rows']
    _shape(children,set(_CROSS_CANDIDATE_ROW_COLUMNS)-{'expectancy_candidates'})
    for table,child in children.items():
        if child is not None:
            _cross_candidate_validate_row(child,table,value['entry_id'])
    context=children['expectancy_candidate_context']
    if context is None:
        raise ValueError('actual persisted candidate direction context required')
    _same(context['values']['direction'],value['direction'])
    for table,stage in (('entry_lifecycle_events','candidate'),('candidate_microstructure','candidate_features')):
        child=children[table]
        if child is None:
            raise ValueError('original candidate child row missing')
        for name,expected in (('stage',stage),('bot_name','CROSS'),('mode',candidate['mode']),('symbol',candidate['symbol'])):
            _same(child['values'][name],expected)
    _same(children['entry_lifecycle_events']['values']['observed_at'],candidate['candidate_time'])
    micro=children['candidate_microstructure']['values']
    _same(micro['measured_at'],candidate['candidate_time'])
    _same(micro['source'],'strategy_candidate')
    _same(micro['sequence_status'],'not_applicable_strategy_features')
    _same(_cross_candidate_json_object(micro['payload_json']),dict(features,direction=value['direction'],
        sequence_valid=False,sequence_status='not_applicable_strategy_features',queue_position_claimed=False))
    if children['expectancy_candidate_regime_context'] is None:
        raise ValueError('original candidate regime outcome required (may be MISSING)')
    ref=value['raw21_observation_ref']; _shape(ref,('observation_id','sha256'))
    _hex(ref['observation_id'],32); _hex(ref['sha256'])
    _same(value['raw21_argument_identity_verified'],True)
    if type(value['raw21_exact_content_verified']) is not bool:
        raise ValueError('explicit exact-full-map knownness required')
    if value['raw21_exact_feature_map_sha256'] is not None:
        _hex(value['raw21_exact_feature_map_sha256'])
    _same(value['raw21_exact_content_verified'],value['raw21_exact_feature_map_sha256'] is not None)
    commit=value['current_call_commit_observation']
    _shape(commit,('kind','observed_interval','original_first_insert_ack_verified'))
    _same(commit['kind'],'original_candidate_call_commit_return_v1')
    _same(commit['original_first_insert_ack_verified'],first); _interval(commit['observed_interval'])
    read=value['native_postcommit_read_observation']
    _shape(read,('kind','observed_interval','subject_sha256'))
    _same(read['kind'],'native_candidate_postcommit_read_v1'); _interval(read['observed_interval'])
    _same(read['subject_sha256'],digest(dict(expectancy_candidates=row,**children)))
    outer=value['observed_interval']; before=commit['observed_interval']; after=read['observed_interval']
    if (before['monotonic_after_ns']>after['monotonic_before_ns']
            or outer['monotonic_before_ns']!=before['monotonic_before_ns']
            or outer['monotonic_after_ns']!=after['monotonic_after_ns']):
        raise ValueError('separate native COMMIT/read observation order differs')
    _same(outer['clock_before'],before['clock_before']); _same(outer['clock_after'],after['clock_after'])
    # Candidate/created dates NEVER produce availability; unknown M1 clock
    # remains the complete original unknown clock. All standard grants false.
    _bounded(value)
    return value
