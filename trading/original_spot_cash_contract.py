"""Original SPOT private-read receipts: observed settlement data, no authority."""
import json
from trading.original_persistence_receipts import canonical,digest
from trading.native_finance_receipt_contract import _shape,_hex,_text,_scope,_clock

KIND='original_spot_cash_read_observation_v1'
RECEIPT_KIND='original_spot_cash_read_receipt_v1'
FLAGS=dict(source_authority_verified=False,account_truth_verified=False,
    paid_fee_knownness_verified=False,serving_authorized=False)
MAX_BYTES=2*1024*1024


def validate_original_spot_cash_read(value):
    _shape(value,('schema_version','kind','observation_id','invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','source_original_ref','original_target','native_read',
        'collector_loaded_manifest_sha256','source_origin_sha256','finance_generation_registration_sha256','observed_interval','verification_flags'))
    if type(value['schema_version'])is not int or value['schema_version']!=1 or value['kind']!=KIND:
        raise ValueError('original spot cash-read schema required')
    _scope(value['scope'])
    if value['scope']['bot']not in ('SPOT','TREND')or value['scope']['mode']!='LIVE'or value['scope']['market_type']!='spot':
        raise ValueError('actual LIVE spot domain required')
    if value['direction']!='LONG':raise ValueError('spot LONG cash scope required')
    for name in ('observation_id','invocation_id'):_hex(value[name],32)
    for name in ('context_request_sha256','collector_loaded_manifest_sha256','source_origin_sha256','finance_generation_registration_sha256'):_hex(value[name])
    _text(value['entry_id'],64);_text(value['symbol'],80)
    source=value['source_original_ref'];_shape(source,('kind','observation_id','sha256'))
    _hex(source['observation_id'],32);_hex(source['sha256'])
    if source['kind']not in ('original_spot_entry_fill_observation_v1','original_spot_state_write_observation_v2'):
        raise ValueError('cash observation must link original fill or WAL')
    target=value['original_target'];_shape(target,('role','side','symbol','order_id','client_order_id'))
    if target['role']not in ('entry','partial','terminal')or target['side']!=('BUY'if target['role']=='entry'else'SELL'):
        raise ValueError('original buy/sell role differs')
    if target['symbol']!=value['symbol']:raise ValueError('original cash symbol differs')
    _text(target['order_id'],160);_text(target['client_order_id'],160,nullable=True)
    interval=value['observed_interval'];_shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    for name in ('monotonic_before_ns','monotonic_after_ns'):
        if type(interval[name])is not int or interval[name]<0:raise ValueError('actual monotonic cash interval required')
    if interval['monotonic_before_ns']>interval['monotonic_after_ns']:raise ValueError('reversed cash interval')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    native=value['native_read']
    expected=('kind','schema_version','state','scope','order_id','client_order_id','profile_id','native_sdk_loaded_sha256s',
        'observations','order_before','order_after','raw_pages','parsed_data','reason_codes','monotonic_before_ns',
        'monotonic_after_ns','resources','late_fee_settlement_finality_verified','verification_flags','facts_sha256')
    _shape(native,expected)
    if native['kind']!='dev_spot_cash_native_read_v1'or type(native['schema_version'])is not int or native['schema_version']!=1:
        raise ValueError('native collector read data required')
    if native['state']not in ('observed','incomplete'):raise ValueError('native read state required')
    body=dict(native);fingerprint=body.pop('facts_sha256');_hex(fingerprint)
    if digest(body)!=fingerprint:raise ValueError('native read data digest differs')
    _shape(native['scope'],('bot','venue','mode','market_type','symbol','native_symbol','base_currency','quote_currency','account_scope'))
    if native['order_id']!=target['order_id']or native['scope']['symbol']!=value['symbol']:
        raise ValueError('native private target differs')
    for name in ('bot','mode','venue','market_type','account_scope'):
        if canonical(native['scope'][name])!=canonical(value['scope'][name]):raise ValueError('native private scope differs')
    for name in ('monotonic_before_ns','monotonic_after_ns'):
        if type(native[name])is not int:raise ValueError('native read interval integer required')
    if not interval['monotonic_before_ns']<=native['monotonic_before_ns']<=native['monotonic_after_ns']<=interval['monotonic_after_ns']:
        raise ValueError('native read outside actual collector invocation')
    from trading.spot_cash_native_profiles import parse_spot_native_fillset
    parsed=parse_spot_native_fillset(native['profile_id'],native['order_after']or native['order_before'],native['raw_pages'],
        symbol=native['scope']['native_symbol'],base_currency=native['scope']['base_currency'],quote_currency=native['scope']['quote_currency'],
        expected_order_id=native['order_id'],expected_client_order_id=native['client_order_id']).to_native()
    if canonical(parsed)!=canonical(native['parsed_data']):raise ValueError('native pure profile projection differs')
    if type(native['late_fee_settlement_finality_verified'])is not bool or native['late_fee_settlement_finality_verified']is not False:
        raise ValueError('existing read profile grants no late-fee finality')
    for flags in (native['verification_flags'],native['parsed_data']['verification_flags']):
        if type(flags)is not dict or not flags or any(type(v)is not bool or v is not False for v in flags.values()):
            raise ValueError('native data cannot grant authority')
    if canonical(value['verification_flags'])!=canonical(FLAGS):raise ValueError('cash capture grants no authority')
    if len(canonical(value))>MAX_BYTES:raise ValueError('bounded cash capture receipt required')
    return value


# Code-owned DATA contracts. These are not approved training/serving profiles.
SIM_COST_POLICY='spot_original_sim_modeled_outputs_v1'
SIM_DENOMINATOR='original_sim_entry_invested_plus_model_entry_fee_v1'
SIM_LABEL_UNIT='modeled_quote_return_bps'


def original_spot_cost_data_profile(scope):
    _scope(scope)
    if scope['bot']not in('SPOT','TREND')or scope['market_type']!='spot':
        raise ValueError('explicit original spot/trend cost domain required')
    live=scope['mode']=='LIVE'
    if scope['mode']not in('LIVE','SIM'):raise ValueError('explicit cost mode required')
    body=dict(kind='original_spot_cost_data_profile_v1',schema_version=1,
        bot=scope['bot'],mode=scope['mode'],venue=scope['venue'],
        cost_policy_id='spot_native_signed_currency_cash_v1'if live else SIM_COST_POLICY,
        denominator_basis='original_final_entry_acquisition_cost_in_quote_v1'if live else SIM_DENOMINATOR,
        label_unit='quote_cash_return_bps'if live else SIM_LABEL_UNIT,
        numeric_policy='native_decimal_text_only_v1'if live else'original_binary64_model_outputs_exact_decimal_v1',
        fee_policy='observed_signed_currency_components_no_missing_zero_v1'if live else'original_model_output_fees_not_private_payments_v1',
        cost_maturity_policy='late_private_settlement_unknown_v1'if live else'original_SQL_first_commit_clear_terminal_availability_v1',
        external_late_fee_finality='unknown'if live else'not_a_private_payment_domain',
        third_currency_FX='unknown'if live else'not_a_private_currency_conversion',
        account_allocation='unqualified'if live else'not_an_account_cash_claim',
        approved_training_consumer=False,native_training_qualified=False,
        cash_label_qualified=False,serving_authorized=False)
    body['profile_sha256']=digest(body)
    return body


def build_original_spot_model_cost_evidence(*,scope,entry_id,symbol,entry_result,fragments,source_refs):
    """Pure modeled DATA from original results; no private order/fee/ACK issuer.

    Original SIM arithmetic is binary64. Exact Decimal.from_float preserves
    the actual captured model numbers, rather than pretending these were raw
    exchange Decimal prices or reconstructing payments from sold*buy.
    SQL profit is already net of the model's allocated entry/exit fee; it is
    summed once. The fee total is audit data and is never subtracted twice.
    """
    from decimal import Decimal,localcontext
    import math
    _scope(scope)
    if scope['bot']not in('SPOT','TREND')or scope['mode']!='SIM'or scope['market_type']!='spot':
        raise ValueError('separate original SIM modeled-cost domain required')
    _text(entry_id,64);_text(symbol,64)
    if '/'in symbol:raise ValueError('original base symbol required')
    _shape(entry_result,('net_amount','fill_price','gross_amount','invested_usdt','entry_fee','base_fee','basis_verified'))
    if entry_result['base_fee']is not None:raise ValueError('SIM cannot contain a private paid base fee')
    if type(fragments)is not list or not 0<len(fragments)<=128:raise ValueError('bounded actual model fragments required')
    def number(value):
        if type(value)is int and value.bit_length()<=256:return Decimal(value)
        if type(value)is float and math.isfinite(value):return Decimal.from_float(value)
        raise ValueError('actual finite original model number required; missing is not zero')
    def text(value):return '0'if value==0 else format(value,'f').rstrip('0').rstrip('.')if '.'in format(value,'f')else format(value,'f')
    reasons=[]
    if type(entry_result['basis_verified'])is not bool:raise ValueError('explicit original model basis status required')
    if entry_result['basis_verified']is not True:reasons.append('original_model_entry_basis_unverified')
    with localcontext()as arithmetic:
        arithmetic.prec=2048
        invested=number(entry_result['invested_usdt']);entry_fee=number(entry_result['entry_fee'])
        if invested<=0 or entry_fee<0 or number(entry_result['net_amount'])<=0 or number(entry_result['gross_amount'])<=0 or number(entry_result['fill_price'])<=0:
            raise ValueError('positive original modeled acquisition required')
        if entry_result['net_amount']!=entry_result['gross_amount']:
            raise ValueError('original SIM entry cannot imply paid base inventory fee')
        denominator=invested+entry_fee;net=Decimal(0);fee_total=Decimal(0);unique={};normalized=[]
        for fragment in fragments:
            _shape(fragment,('generation_id','trade_id','actual_params_sha256','model_outputs','wal_ref','sql_ref','clear_ref'))
            _hex(fragment['generation_id'],32);_hex(fragment['actual_params_sha256'])
            if type(fragment['trade_id'])is not int or fragment['trade_id']<=0:raise ValueError('actual SQL identity required')
            key=(fragment['generation_id'],fragment['trade_id'])
            if key in unique:
                if canonical(unique[key])!=canonical(fragment):raise ValueError('conflicting original modeled SQL effect')
                continue
            unique[key]=fragment
            output=fragment['model_outputs']
            _shape(output,('entry_id','symbol','bot_name','is_sim','is_futures','position_type','is_partial',
                'buy_price','buy_time','sell_price','sell_time','invested_usdt','fees_usdt','profit_usdt','exchange_order_id'))
            if(output['entry_id']!=entry_id or output['symbol']!=symbol or output['bot_name']!=scope['bot']+' (SIM)'
                    or type(output['is_sim'])is not int or output['is_sim']!=1
                    or type(output['is_futures'])is not int or output['is_futures']!=0
                    or (output['position_type'] is not None and output['position_type']!='SPOT')
                    or type(output['is_partial'])is not int or output['is_partial']not in(0,1)):
                raise ValueError('actual modeled effect leaves entry/domain')
            if number(output['invested_usdt'])<=0 or number(output['fees_usdt'])<0:
                raise ValueError('explicit original model fee/output basis required')
            net+=number(output['profit_usdt']);fee_total+=number(output['fees_usdt'])
            for name in('wal_ref','sql_ref','clear_ref'):
                ref=fragment[name]
                if ref is None:reasons.append('original_model_WAL_SQL_clear_chain_missing');continue
                _shape(ref,('record_id','sha256'));_text(ref['record_id'],160);_hex(ref['sha256'])
            normalized.append(fragment)
        if not normalized or normalized[-1]['model_outputs']['is_partial']!=0:
            reasons.append('original_model_terminal_fragment_missing')
        if type(source_refs)is not list or not 0<len(source_refs)<=256:raise ValueError('bounded original model source references required')
        for reference in source_refs:
            _shape(reference,('record_id','sha256'));_text(reference['record_id'],160);_hex(reference['sha256'])
        body=dict(kind='original_spot_model_cost_evidence_v1',schema_version=1,scope=dict(scope),entry_id=entry_id,
            symbol=symbol,original_entry_result=entry_result,fragments=normalized,source_refs=source_refs,
            cost_data_profile=original_spot_cost_data_profile(scope),data_status='unready'if reasons else'internally_complete',
            unavailable_reasons=sorted(set(reasons)),target=dict(label_unit=SIM_LABEL_UNIT,cost_policy_id=SIM_COST_POLICY,
                denominator_basis=SIM_DENOMINATOR,original_model_acquisition=text(denominator),
                original_model_net_quote=text(net),original_model_fees_quote_audit_only=text(fee_total),
                exact_model_return_ratio=None if reasons else dict(numerator=text(net),denominator=text(denominator),scale='10000')),
            paid_fee_knownness_verified=False,account_truth_verified=False,source_authority_verified=False,
            cash_label_qualified=False,native_training_qualified=False,serving_authorized=False)
    body['evidence_sha256']=digest(body)
    if len(canonical(body))>256*1024:raise ValueError('bounded original modeled-cost evidence required')
    return json.loads(canonical(body))


def original_spot_sim_training_target_domain(scope):
    """Source-owned modeled target registration; never a private cash grant."""
    _scope(scope)
    if (scope['bot'] not in ('SPOT','TREND') or scope['mode']!='SIM'
            or scope['market_type']!='spot'):
        raise ValueError('closed original SPOT/TREND SIM training target required')
    # The registration consumes exactly the existing model computation.
    if (SIM_COST_POLICY!='spot_original_sim_modeled_outputs_v1'
            or SIM_DENOMINATOR!='original_sim_entry_invested_plus_model_entry_fee_v1'
            or SIM_LABEL_UNIT!='modeled_quote_return_bps'):
        raise ValueError('original SIM cost/units source literals changed')
    if scope['bot']=='SPOT':
        feature_schema='original_spot_preentry_v1'
        feature_order=('score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h')
        feature_units=('quality_score_points_0_100','confidence_ratio_0_05_1','percentage_points',
            'rsi_points_0_100','rsi_points_0_100','rsi_points_0_100')
    else:
        feature_schema='original_trend_preentry_v1'
        feature_order=('trend_votes','realized_vol','size_multiplier')
        feature_units=('count','simple_bar_return_std_ratio','position_size_multiplier_ratio')
    body=dict(kind='original_spot_sim_training_target_domain_v1',schema_version=1,
        bot=scope['bot'],mode='SIM',market_type='spot',direction='LONG',
        feature_schema=feature_schema,feature_order=list(feature_order),feature_units=list(feature_units),
        cost_policy_id=SIM_COST_POLICY,denominator_basis=SIM_DENOMINATOR,label_unit=SIM_LABEL_UNIT,
        target_source='original_spot_model_cost_evidence_v1.target.exact_model_return_ratio',
        numeric_projection='exact_decimal_ratio_once_to_finite_binary64_v1',
        maturity_policy='original_SQL_first_commit_clear_terminal_availability_v1',
        grouping_policy='entry_utc_day_v1',
        quote_convention='same_original_SIM_model_output_unit_no_currency_conversion_v1',
        cash_label_qualified=False,paid_fee_knownness_verified=False,account_truth_verified=False,
        native_training_qualified=False,serving_authorized=False)
    body['domain_sha256']=digest(body)
    return body
