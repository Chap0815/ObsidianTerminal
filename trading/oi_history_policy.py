"""Bounded public Binance UM OI history DATA policy; grants no authority.

Provider period ends are historical UTC, not first-availability timestamps.
The existing get_funding_info tuple remains a strategy input only. Native
receipt/source qualification is deliberately a separate consumer contract.
"""
from __future__ import annotations

import json
import math

OI_HISTORY_ENDPOINT = 'binance_um_oi_history_5m'
OI_HISTORY_PERIOD_MS = 300_000
OI_HISTORY_LIMIT = 313
OI_HISTORY_WINDOW_MS = 26 * 3_600_000
OI_HISTORY_TARGET_MS = 24 * 3_600_000
OI_HISTORY_MIN_AGE_MS = 12 * 3_600_000
OI_HISTORY_MAX_CURRENT_AGE_MS = 600_000
OI_HISTORY_MAX_BYTES = 262_144
OI_HISTORY_DEADLINE_SECONDS = 35.0
OI_HISTORY_POLICY = 'binance_um_native_oi_history_5m_quote_v1'


def oi_history_policy_descriptor() -> dict:
    """Static source/window cohort; concrete timestamps never enter its policy."""
    return {
        'schema': 1, 'policy': OI_HISTORY_POLICY,
        'venue': 'binanceusdm', 'market': 'linear_USDT_settled_swap',
        'endpoint': '/futures/data/openInterestHist',
        'native_quote_field': 'sumOpenInterestValue',
        'native_time_field': 'timestamp', 'time_semantics': 'period_end_UTC_ms',
        'native_scalar_layer': 'SDK_decoded_JSON_before_unified_parse',
        'native_UTC_grammar': 'canonical_positive_ASCII_integer_lt_2**63',
        'unified_timestamp_required_type': 'exact_int',
        'lossless_native_unified_UTC_equality_required': True,
        'wire_JSON_types_verified': False,
        'wire_timestamp_representation_verified': False,
        'native_json_decoding': 'existing_original_CCXT_JSONDecoder_chain_v1',
        'period_ms': OI_HISTORY_PERIOD_MS, 'rows_max': OI_HISTORY_LIMIT,
        'native_invocations_max': 1, 'paginate': False, 'SDK_retries': 0,
        'history_admission_slots': 2, 'history_fetch_attempts_max': 2,
        'clock_fetch_attempts_max': 2,
        'clock_selfheal': 'existing_original_policy_and_separate_clock_budget',
        'physical_http_hops_verified': False, 'redirect_hops_verified': False,
        'request_count_semantics': 'SDK_invocation_and_native_fetch_attempts_not_wire_hops',
        'source_bytes_max': OI_HISTORY_MAX_BYTES,
        'target_age_ms': OI_HISTORY_TARGET_MS,
        'baseline_age_ms': [OI_HISTORY_MIN_AGE_MS, OI_HISTORY_WINDOW_MS],
        'current_age_max_ms': OI_HISTORY_MAX_CURRENT_AGE_MS,
        'gaps': 'retain_without_backfill',
        'selection': 'nearest_actual_UTC_row_to_pre_request_lower_minus_24h',
        'current': 'newest_published_5m_point_not_tick_OI',
        'availability': 'present_read_and_real_receipt_first_COMMIT_separate',
        'shared_admission': {'endpoint': OI_HISTORY_ENDPOINT,
                             'calls': 100, 'seconds': 60, 'durable': True},
        'native_qualified': False, 'cash_label_qualified': False,
        'model_qualified': False,
    }


def _oi_history_number(value) -> float | None:
    if type(value) not in (int, float, str):
        return None
    if type(value) is str and not 1 <= len(value) <= 128:
        return None
    try:
        number = float(value)
    except (ValueError, TypeError, OverflowError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


def _oi_history_utc(value) -> int | None:
    # This is SDK-decoded native DATA, not proof of a JSON wire token type.
    # Unified CCXT UTC is checked separately as an exact int before comparison.
    if type(value) is str:
        if (not 1 <= len(value) <= 19 or not value.isascii()
                or not value.isdigit()
                or len(value) > 1 and value[0] == '0'):
            return None
        value = int(value)
    if type(value) is not int or not 0 < value < 2**63:
        return None
    return value


def _oi_history_interval(value) -> tuple[int, int] | None:
    if type(value) not in (tuple, list) or len(value) != 2:
        return None
    lower, upper = value
    if (type(lower) is not int or type(upper) is not int
            or not 0 < lower <= upper < 10**16):
        return None
    return lower, upper


def select_binance_oi_history(rows, *, symbol: str, market_id: str,
                              before_utc, after_utc) -> dict:
    """Select real rows without filling gaps or repurposing local cache time.

    An unavailable change may coexist with a usable current raw quote. Zero
    is retained as a value; a selected zero baseline cannot define a ratio.
    This result is pure DATA and is never a receipt/admission/model grant.
    """
    result = {
        'schema': 1, 'policy': OI_HISTORY_POLICY,
        'current_quote': None, 'current_millions': None,
        'change_pct': None, 'current': None, 'baseline': None,
        'selected_window_UTC_ms': None, 'selected_span_ms': None,
        'baseline_age_interval_ms': None, 'current_age_interval_ms': None,
        'pre_request_UTC_interval_ms': before_utc,
        'post_return_UTC_interval_ms': after_utc,
        'reason_codes': [], 'native_qualified': False,
        'cash_label_qualified': False, 'model_qualified': False,
    }
    before = _oi_history_interval(before_utc)
    after = _oi_history_interval(after_utc)
    if before is None or after is None or after[0] < before[0] or after[1] < before[1]:
        result['reason_codes'] = ['clock_unknown_or_nonmonotonic']
        return result
    if type(rows) is not list or not 1 <= len(rows) <= OI_HISTORY_LIMIT:
        result['reason_codes'] = ['history_missing_or_row_budget']
        return result
    try:
        # Bounds the already-parsed public result, not wire streaming memory.
        size = len(json.dumps(rows, ensure_ascii=True, allow_nan=False,
                              separators=(',', ':')).encode('utf-8'))
    except (ValueError, TypeError, OverflowError, RecursionError):
        result['reason_codes'] = ['history_malformed']
        return result
    if size > OI_HISTORY_MAX_BYTES:
        result['reason_codes'] = ['history_byte_budget']
        return result
    valid = []
    previous = None
    for row in rows:
        if type(row) is not dict or row.get('symbol') != symbol:
            result['reason_codes'] = ['history_symbol_mismatch']
            return result
        raw = row.get('info')
        if type(raw) is not dict or raw.get('symbol') != market_id:
            result['reason_codes'] = ['history_native_symbol_mismatch']
            return result
        unified_stamp = row.get('timestamp')
        stamp = _oi_history_utc(unified_stamp) if type(unified_stamp) is int else None
        native_stamp = _oi_history_utc(raw.get('timestamp'))
        quote = _oi_history_number(row.get('openInterestValue'))
        native_quote = _oi_history_number(raw.get('sumOpenInterestValue'))
        if (stamp is None or stamp != native_stamp or quote is None
                or native_quote is None):
            result['reason_codes'] = ['history_native_fields_unknown']
            return result
        if abs(quote - native_quote) > max(1e-12, max(quote, native_quote) * 1e-9):
            result['reason_codes'] = ['history_quote_alias_mismatch']
            return result
        if (stamp > before[0] or stamp < before[0] - OI_HISTORY_WINDOW_MS
                or previous is not None and stamp <= previous):
            result['reason_codes'] = ['history_UTC_range_or_order']
            return result
        previous = stamp
        valid.append((stamp, quote, row))
    current_time, current_quote, current = valid[-1]
    current_age = [after[0] - current_time, after[1] - current_time]
    result['current_age_interval_ms'] = current_age
    if current_age[0] < 0 or current_age[1] > OI_HISTORY_MAX_CURRENT_AGE_MS:
        result['reason_codes'] = ['current_history_stale_or_future']
        return result
    result.update(current_quote=current_quote,
                  current_millions=current_quote / 1_000_000,
                  current=current)
    target = before[0] - OI_HISTORY_TARGET_MS
    # Ascending input gives a deterministic earlier row on an exact tie.
    baseline_time, baseline_quote, baseline = min(valid,
        key=lambda item: abs(item[0] - target))
    age = [after[0] - baseline_time, after[1] - baseline_time]
    result.update(baseline=baseline,
                  selected_window_UTC_ms=[baseline_time, current_time],
                  selected_span_ms=current_time - baseline_time,
                  baseline_age_interval_ms=age)
    if age[0] < OI_HISTORY_MIN_AGE_MS or age[1] > OI_HISTORY_WINDOW_MS:
        result['reason_codes'] = ['baseline_outside_12_26h']
        return result
    if baseline_quote == 0:
        result['reason_codes'] = ['selected_baseline_zero']
        return result
    change = (current_quote - baseline_quote) / baseline_quote * 100
    if not math.isfinite(change):
        result['reason_codes'] = ['change_nonfinite']
        return result
    result['change_pct'] = change
    return result


def oi_history_selection_descriptor(selection, rows):
    """Lossless selected values with actual row-index subjects, not copied refs."""
    result={key:selection[key]for key in('policy','current_quote','current_millions',
        'change_pct','selected_window_UTC_ms','selected_span_ms',
        'baseline_age_interval_ms','current_age_interval_ms','reason_codes')}
    for key in('current','baseline'):
        original=selection[key]
        found=[i for i,row in enumerate(rows)if row is original]
        if original is not None and len(found)!=1:
            raise ValueError('exact original selected history row required')
        result[key+'_row_index']=found[0]if found else None
    return result


def validate_binance_oi_history_source(value, *, symbol, span=None):
    """Bounded DATA validation; genuine source/receipt/firstACK is separate.

    Recompute the original UTC selection from the projected native/unified
    rows. Historical period ends never become first availability timestamps.
    """
    from trading.native_training_qualification import _origin
    compiled={}
    canonical,canonical_binding=_origin('trading.original_persistence_receipts','canonical',compiled=compiled)
    digest,digest_binding=_origin('trading.original_persistence_receipts','digest',compiled=compiled)
    decoder_heads={name:_origin('trading.spot_upstream_capture',name,compiled=compiled)
        for name in ('_native_json_mode','_native_json_integer')}
    if any(function.__globals__.get(name) is not function
            for name,(function,_) in decoder_heads.items()):
        raise ValueError('existing original decoder validator alias changed')
    fields={'kind','schema_version','policy','policy_sha256','status','request',
        'raw_rows','mapped_rows','native_market','fetch_call_monotonic_ns',
        'fetch_return_monotonic_ns','history_parser_return_monotonic_ns',
        'native_return_monotonic_ns','safe_return_monotonic_ns',
        'history_SDK_invocations','history_fetch_attempts','clock_fetch_attempts','physical_http_hops_verified',
        'pre_request_UTC_interval_ms','post_return_UTC_interval_ms',
        'budget_started_monotonic','read_started_monotonic','read_finished_monotonic',
        'wire_request_verified','source_mapping_observed','actually_consumed',
        'selection','native_json_decoding','reason_codes','native_qualified','cash_label_qualified',
        'model_qualified','training_qualified'}
    if type(value)is not dict or set(value)!=fields:
        raise ValueError('closed native UTC history DATA schema required')
    if(value['kind']!='original_binance_um_oi_quote_history_source_v1'
            or type(value['schema_version'])is not int or value['schema_version']!=1
            or value['policy']!=oi_history_policy_descriptor()
            or value['policy_sha256']!=digest(value['policy'])):
        raise ValueError('closed native UTC history source/window policy required')
    policy=value['policy']
    if(policy['rows_max']!=313 or policy['source_bytes_max']!=262144
            or policy['period_ms']!=300000 or policy['native_invocations_max']!=1
            or policy['baseline_age_ms']!=[43200000,93600000]
            or policy['target_age_ms']!=86400000 or policy['history_admission_slots']!=2
            or policy['history_fetch_attempts_max']!=2 or policy['clock_fetch_attempts_max']!=2
            or policy['physical_http_hops_verified']is not False or policy['redirect_hops_verified']is not False):
        raise ValueError('fixed native history source bounds required')
    if any(value[key]is not False for key in('native_qualified','cash_label_qualified','model_qualified','training_qualified')):
        raise ValueError('history DATA cannot mint authority')
    for key in('wire_request_verified','source_mapping_observed','actually_consumed'):
        if type(value[key])is not bool:raise ValueError('actual history state required')
    if value['status']not in('native_consumed','source_unavailable'):
        raise ValueError('closed original history status required')
    if value['actually_consumed']!=(value['status']=='native_consumed'):
        raise ValueError('actual history consumption state differs')
    decoder=value['native_json_decoding']
    decoder_fields={'kind','mode','actual_decoder_calls','actual_json_loads_calls',
        'original_receiver_code_globals_alias_prepost','original_decode_loads_fetch_return_snapshot_join',
        'quote_json_numbers','orjson_is_none','loaded_prepost','input_scope',
        'wire_scalar_type_verified','wire_integer_token_verified'}
    if (type(decoder) is not dict or set(decoder)!=decoder_fields
            or decoder['kind']!='original_ccxt_decoded_json_numeric_policy_v1'
            or decoder['mode'] not in ('unknown','quoted_numeric_strings','native_json_integers')
            or decoder['input_scope']!='original_SDK_decoded_inputs_only'
            or decoder['wire_scalar_type_verified'] is not False or decoder['wire_integer_token_verified'] is not False
            or decoder['quote_json_numbers'] is not None and type(decoder['quote_json_numbers']) is not bool
            or type(decoder['loaded_prepost']) is not dict or len(decoder['loaded_prepost'])>20):
        raise ValueError('existing SDK decoder DATA only, no wire scalar grant')
    for key in ('actual_decoder_calls','actual_json_loads_calls'):
        if type(decoder[key]) is not int or not 0<=decoder[key]<=2:
            raise ValueError('only selected bounded history decoder calls required')
    if decoder['actual_decoder_calls']>value['history_fetch_attempts']:
        raise ValueError('decoder calls must belong to actual history attempts')
    for key in ('original_receiver_code_globals_alias_prepost','original_decode_loads_fetch_return_snapshot_join','orjson_is_none'):
        if type(decoder[key]) is not bool:raise ValueError('closed actual decoder state required')
    mode=decoder_heads['_native_json_mode'][0](decoder)
    integer=decoder_heads['_native_json_integer'][0]
    raw=value['raw_rows'];mapped=value['mapped_rows']
    if(type(raw)is not list or type(mapped)is not list or len(raw)>313 or len(mapped)>313):
        raise ValueError('separate313 history row bound required')
    public={'symbol','fundingRate','lastFundingRate','fundingTime','nextFundingTime',
        'nextUpdate','fundingRateInterval','ratePeriod','collectCycle','nextSettleTime',
        'fundingTimestamp','nextFundingTimestamp','interval','timestamp','time','ts',
        'openInterestValue','sumOpenInterestValue','sumOpenInterestUsd',
        'openInterestAmount','openInterest','sumOpenInterest','size','holdVol',
        'CMCCirculatingSupply','datetime','baseVolume','quoteVolume'}
    def row_data(row):
        if type(row)is not dict or not set(row)<=public:
            raise ValueError('public-only native history row required')
        for item in row.values():
            if item is None or type(item)is bool:continue
            if type(item)in(int,float)and math.isfinite(item):continue
            if type(item)is str and len(item)<=256:continue
            if type(item)is dict and item=={'unavailable':'unsupported_scalar'}:continue
            raise ValueError('bounded native history scalar required')
    for row in raw:row_data(row)
    rows=[];seen=set()
    for item in mapped:
        if type(item)is not dict or set(item)!={'raw_index','unified','parser_return_monotonic_ns'}:
            raise ValueError('closed native raw-to-parser row mapping required')
        index=item['raw_index'];stamp=item['parser_return_monotonic_ns']
        if type(index)is not int or not 0<=index<len(raw)or index in seen or type(stamp)is not int or stamp<0:
            raise ValueError('unique actual raw history row subject required')
        seen.add(index);row_data(item['unified']);rows.append(dict(item['unified'],info=raw[index]))
    times=('fetch_call_monotonic_ns','fetch_return_monotonic_ns',
        'history_parser_return_monotonic_ns','native_return_monotonic_ns','safe_return_monotonic_ns')
    actual_times=[value[key]for key in times]
    if any(t is not None and(type(t)is not int or t<0)for t in actual_times):
        raise ValueError('actual history callback timestamps required')
    if span is not None:
        for t in actual_times+[x['parser_return_monotonic_ns']for x in mapped]:
            if t is not None and not span['monotonic_before_ns']<=t<=span['monotonic_after_ns']:
                raise ValueError('native history availability outside actual helper span')
    market=value['native_market']
    market_keys={'id','symbol','type','swap','contract','linear','inverse','quote','settle'}
    if market is not None and(type(market)is not dict or set(market)!=market_keys):
        raise ValueError('actual history market descriptor shape required')
    if market is not None:
        for key in('id','symbol','type','quote','settle'):
            if market[key]is not None and(type(market[key])is not str or len(market[key])>80):
                raise ValueError('bounded market descriptor DATA required')
        if any(market[key]is not None and type(market[key])is not bool for key in('swap','contract','linear','inverse')):
            raise ValueError('primitive market descriptor DATA required')
    request=value['request']
    if request is not None:
        expected={'symbol','timeframe','since','endTime','limit','paginate','maxRetriesOnFailure'}
        if(type(request)is not dict or set(request)!=expected or request['symbol']!=symbol
                or request['timeframe']!='5m'or type(request['limit'])is not int
                or request['limit']!=313 or request['paginate']is not False
                or type(request['maxRetriesOnFailure'])is not int or request['maxRetriesOnFailure']!=0
                or type(request['since'])is not int or type(request['endTime'])is not int
                or request['endTime']-request['since']!=93600000):
            raise ValueError('one exact original bounded history request required')
    if(value['physical_http_hops_verified']is not False
            or type(value['history_SDK_invocations'])is not int
            or not 0<=value['history_SDK_invocations']<=1
            or type(value['history_fetch_attempts'])is not int
            or not 0<=value['history_fetch_attempts']<=2
            or type(value['clock_fetch_attempts'])is not int
            or not 0<=value['clock_fetch_attempts']<=2):
        raise ValueError('bounded SDK/attempt DATA, no unobserved wire-hop grant')
    if value['source_mapping_observed']:
        if value['history_SDK_invocations']!=1 or not 1<=value['history_fetch_attempts']<=2:
            raise ValueError('actual bounded history invocation/attempt counts required')
        if not raw or not mapped or request is None or not value['wire_request_verified']:
            raise ValueError('actual native request/response mapping required')
        if any(t is None for t in actual_times)or actual_times!=sorted(actual_times):
            raise ValueError('original history call/parse/native/safe return order required')
        if any(not actual_times[1]<=x['parser_return_monotonic_ns']<=actual_times[2]for x in mapped):
            raise ValueError('original per-row parser availability required')
    if value['actually_consumed']and not value['source_mapping_observed']:
        raise ValueError('unproven history cannot be consumed source')
    for key in('budget_started_monotonic','read_started_monotonic','read_finished_monotonic'):
        t=value[key]
        if t is not None and(type(t)not in(int,float)or not math.isfinite(t)or t<0):
            raise ValueError('genuine budget/read spans required')
    selection=value['selection']
    if selection is not None:
        recomputed=select_binance_oi_history(rows,symbol=symbol,
            market_id=None if value['native_market']is None else value['native_market']['id'],
            before_utc=value['pre_request_UTC_interval_ms'],after_utc=value['post_return_UTC_interval_ms'])
        expected=oi_history_selection_descriptor(recomputed,rows)
        if canonical(selection)!=canonical(expected):raise ValueError('actual UTC row/window/quote selection differs')
        before=_oi_history_interval(value['pre_request_UTC_interval_ms'])
        if before is not None and(request is None or request['endTime']!=before[0]):
            raise ValueError('original request/query UTC cutoff differs')
    if value['actually_consumed']:
        times_read=[value[k]for k in('budget_started_monotonic','read_started_monotonic','read_finished_monotonic')]
        if any(t is None for t in times_read)or times_read!=sorted(times_read)or times_read[-1]-times_read[0]>=35:
            raise ValueError('actual history total budget/read span required')
        if selection is None:raise ValueError('original consumed selection required')
    allowed={'history_source_unavailable','history_mapping_unavailable','history_request_budget',
        'clock_unknown_or_nonmonotonic','history_missing_or_row_budget','history_malformed',
        'history_byte_budget','history_symbol_mismatch','history_native_symbol_mismatch',
        'history_native_fields_unknown','history_quote_alias_mismatch','history_UTC_range_or_order',
        'current_history_stale_or_future','baseline_outside_12_26h','selected_baseline_zero','change_nonfinite',
        'history_decoder_policy_unknown'}
    reasons=value['reason_codes']
    if type(reasons)is not list or reasons!=sorted(set(reasons))or not set(reasons)<=allowed:
        raise ValueError('closed history unknown/gap reasons required')
    typed=(mode!='unknown' and all(type(item['unified'].get('timestamp')) is int
        and integer(raw[item['raw_index']].get('timestamp'),mode)==item['unified']['timestamp']
        and item['unified']['timestamp']>0 for item in mapped))
    decoder_unknown=(mode=='unknown' or selection is not None
        and selection['current_quote'] is not None and not typed)
    if ('history_decoder_policy_unknown' in reasons)!=decoder_unknown:
        raise ValueError('actual decoder unknownness must remain explicit')
    if value['actually_consumed']and reasons!=sorted(set(selection['reason_codes'])
            |({'history_decoder_policy_unknown'} if decoder_unknown else set())):
        raise ValueError('original history missingness differs')
    if len(canonical(value))>262144:raise ValueError('native history DATA byte bound')
    if not canonical_binding.matches(canonical)or not digest_binding.matches(digest):
        raise ValueError('original native history persistence functions changed')
    for name,(function,binding) in decoder_heads.items():
        if function.__globals__.get(name) is not function or not binding.matches(function):
            raise ValueError('existing decoder validator source changed')
    return value
