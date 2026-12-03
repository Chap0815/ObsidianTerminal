"""Pure, bounded M1 content contracts; parsed data grants no native authority.

No path, clock, registry, execution, serving or activation operation belongs to
this module. Known/status/reference fields are claims to be resolved by later
native/profile/namespace consumers, never proof obtained by decoding JSON.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
import hashlib
import json
import math
import re

from trading.profit_experiments import ExpectancyDecision, LinearExpectancyModel

_LIMITS = {
    'bound_expectancy_artifact_v1': ('BoundExpectancyArtifactV1', 1114112),
    'bound_expectancy_artifact_v2': ('BoundExpectancyArtifactV2', 1114112),
    'original_entry_feature_observation_v1': ('FeatureObservationV1', 65536),
    'native_model_observation_v1': ('ModelObservationV1', 16384),
    'entry_model_decision_context_v1': ('EntryDecisionContextV1', 65536),
    'expectancy_decision_core_v1': ('DecisionCoreV1', 16384),
    'entry_model_pin_capsule_v1': ('EntryModelPinCapsuleV1', 8192),
    'tagged_expectancy_decision_v1': ('TaggedDecisionV1', 16384),
    'artifact_candidate_result_v1': ('ArtifactCandidateResultV1', 1146880),
    'artifact_candidate_result_v2': ('ArtifactCandidateResultV2', 1146880),
}
_DIGEST_FIELDS = {
    'bound_expectancy_artifact_v1': 'artifact_sha256',
    'bound_expectancy_artifact_v2': 'artifact_sha256',
    'original_entry_feature_observation_v1': 'feature_observation_sha256',
    'native_model_observation_v1': 'observation_sha256',
    'entry_model_decision_context_v1': 'context_sha256',
    'expectancy_decision_core_v1': 'decision_sha256',
    'entry_model_pin_capsule_v1': 'pin_sha256',
}
_SCALARS = ('allowed','shadow_allowed','expected_net_bps','probability_positive','model_version','reason')
_FEATURES = ('score','spread_bps','funding_rate_pct','trend_votes','realized_vol')
_FUTREND_UNITS = ('quality_score_points_0_100','price_spread_bps_of_mid','percentage_points','count','simple_bar_return_std_ratio')
_LABEL = 'native_net_cashflows_over_final_filled_entry_margin_v1'
_OUTPUT = 'net_return_bps_of_final_filled_entry_margin'
_DENOMINATOR = 'actual_final_filled_entry_margin_usdt'
_COSTS = {
    'native_closed_receipt_pit_v1': ('LIVE','actual_native_r1','actual_entry_finance_seal','witnessed_as_of_v1'),
    'private_position_payments_v2': ('LIVE','observed_position_cash_allocation','private_position_payments','position_cumulative_cash_delta_at_observation_v2'),
    'private_account_payments_v1': ('LIVE','verified_account_payment','private_account_payments','account_payment_sum_v1'),
    'public_settlements_v1': ('SIM','estimated_public_model','public_settlements','settlement_mark_quantity_v1'),
    'public_current_rate_schedule_v1': ('SIM','estimated_public_model','public_current_rate_schedule','entry_notional_current_rate_schedule_v1'),
}


class ContractCodecError(ValueError):
    def __init__(self, code, path='$'):
        self.code, self.path = code, path
        super().__init__(code + ' at ' + path)


@dataclass(frozen=True, slots=True)
class ParsedContractDocument:
    kind: str
    canonical_bytes: bytes
    content_digest: str
    unresolved_paths: tuple[str, ...]

    def to_native(self):
        """Fresh detached JSON data, never an alias to validated mutable input."""
        return json.loads(self.canonical_bytes)


@dataclass(frozen=True, slots=True)
class ParsedBoundExpectancyArtifact(ParsedContractDocument):
    numeric_model: LinearExpectancyModel
    numeric_payload_bytes: bytes


def _error(code, path='$'):
    raise ContractCodecError(code, path)


def _canonical(value):
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True,
            separators=(',', ':'), allow_nan=False).encode('utf8')
    except (ValueError, TypeError, OverflowError, UnicodeError, RecursionError) as error:
        raise ContractCodecError('not_canonical_json') from error


def _tree(value):
    active, count = set(), 0
    stack = [(value, '$', 0, False)]
    while stack:
        item, path, depth, leaving = stack.pop()
        if leaving:
            active.remove(id(item))
            continue
        count += 1
        if count > 50000 or depth > 32:
            _error('json_structure_budget', path)
        kind = type(item)
        if kind in (dict, list):
            if id(item) in active:
                _error('json_cycle', path)
            active.add(id(item))
            stack.append((item, path, depth, True))
            if kind is dict:
                if any(type(key) is not str for key in item):
                    _error('json_key_type', path)
                children = [(child, path+'/'+key, depth+1, False) for key, child in item.items()]
            else:
                children = [(child, path+'/'+str(i), depth+1, False) for i,child in enumerate(item)]
            if count + len(children) > 50000:
                _error('json_structure_budget', path)
            stack.extend(reversed(children))
        elif kind is int:
            if abs(item) >= 10**309:
                _error('json_integer_budget', path)
        elif kind is float:
            if not math.isfinite(item):
                _error('json_nonfinite', path)
        elif kind not in (str, bool, type(None)):
            _error('json_native_type', path)


def _decode(raw, maximum):
    if type(raw) is not bytes or len(raw) > maximum:
        _error('json_byte_budget_or_type')
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                _error('json_duplicate_key')
            result[key] = value
        return result
    def integer(text):
        if len(text.lstrip('-')) > 309:
            _error('json_integer_budget')
        return int(text)
    try:
        value = json.loads(raw.decode('utf8'), object_pairs_hook=unique,
            parse_int=integer, parse_constant=lambda _: _error('json_nonfinite'))
    except ContractCodecError:
        raise
    except (ValueError, TypeError, OverflowError, UnicodeError, RecursionError) as error:
        raise ContractCodecError('invalid_json') from error
    _tree(value)
    return value


def _equal_constant(value, expected):
    if type(expected) is bool or expected is None:
        return type(value) is type(expected) and value == expected
    if type(expected) in (int, float):
        return ((type(value) is int if type(expected) is int else type(value) in (int,float))
                and value == expected)
    return type(value) is type(expected) and value == expected


def _shape(value, spec, path='$'):
    if '$ref' in spec:
        name = spec['$ref'].removeprefix('#/$defs/')
        if name not in _DEFS:
            _error('unknown_static_schema', path)
        return _shape(value, _DEFS[name], path)
    if 'oneOf' in spec:
        successes = 0
        for candidate in spec['oneOf']:
            try:
                _shape(value, candidate, path)
            except ContractCodecError:
                pass
            else:
                successes += 1
        if successes != 1:
            _error('invalid_union', path)
        return
    if 'const' in spec and not _equal_constant(value, spec['const']):
        _error('constant_mismatch', path)
    if 'enum' in spec and not any(_equal_constant(value, item) for item in spec['enum']):
        _error('enum_mismatch', path)
    kind = spec.get('type')
    if type(kind) is list:
        if not any(_type_matches(value, item) for item in kind):
            _error('value_type', path)
    elif kind is not None and not _type_matches(value, kind):
        _error('value_type', path)
    if type(value) is dict:
        properties = spec.get('properties', {})
        if (any(key not in value for key in spec.get('required', ()))
                or spec.get('additionalProperties') is False and set(value) - set(properties)):
            _error('object_keyset', path)
        for key, child in value.items():
            if key in properties:
                _shape(child, properties[key], path+'/'+key)
    elif type(value) is list:
        if not spec.get('minItems', 0) <= len(value) <= spec.get('maxItems', 50000):
            _error('array_length', path)
        if spec.get('uniqueItems') and len({_canonical(item) for item in value}) != len(value):
            _error('duplicate_array_item', path)
        for i, child in enumerate(value):
            _shape(child, spec.get('items', {}), path+'/'+str(i))
    elif type(value) is str:
        if not spec.get('minLength', 0) <= len(value) <= spec.get('maxLength', 1114112):
            _error('string_length', path)
        if 'pattern' in spec and re.fullmatch(spec['pattern'], value) is None:
            _error('string_pattern', path)
    elif type(value) in (int, float):
        try:
            finite = math.isfinite(float(value))
        except OverflowError:
            finite = False
        if not finite:
            _error('number_nonfinite', path)
        if 'minimum' in spec and value < spec['minimum'] or 'maximum' in spec and value > spec['maximum']:
            _error('number_range', path)


def _type_matches(value, kind):
    return {'object':type(value) is dict,'array':type(value) is list,
        'string':type(value) is str,'boolean':type(value) is bool,
        'integer':type(value) is int,'number':type(value) in (int,float),
        'null':value is None}.get(kind, False)


def _utc(value, path):
    if type(value) is not str or re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?Z', value) is None:
        _error('canonical_utc_required', path)
    try:
        return datetime.fromisoformat(value.replace('Z','+00:00'))
    except ValueError as error:
        raise ContractCodecError('invalid_utc', path) from error


def _facts_and_clocks(value, path='$'):
    if type(value) is list:
        for i,item in enumerate(value):
            _facts_and_clocks(item, path+'/'+str(i))
    elif type(value) is dict:
        if set(value) == {'status','lower_ms','upper_ms','monotonic_before_ns','monotonic_after_ns',
                          'process_nonce','clock_bound_kind','clock_loaded_manifest_sha256','reason_code'}:
            fields = ('lower_ms','upper_ms','monotonic_before_ns','monotonic_after_ns','process_nonce','clock_bound_kind','clock_loaded_manifest_sha256')
            if value['status'] == 'known':
                if (any(value[key] is None for key in fields) or value['reason_code'] is not None
                        or value['lower_ms'] > value['upper_ms']
                        or value['monotonic_before_ns'] > value['monotonic_after_ns']):
                    _error('inconsistent_known_clock', path)
            elif any(value[key] is not None for key in fields) or not value['reason_code']:
                _error('inconsistent_unknown_clock', path)
        if set(value) == {'policy_id','timeframe','lookback_bars','producer_window_start_utc','producer_window_end_utc','settlement_interval_seconds'}:
            start, end = value['producer_window_start_utc'], value['producer_window_end_utc']
            if (start is None) != (end is None):
                _error('incomplete_window_interval', path)
            if start is not None and _utc(start,path) > _utc(end,path):
                _error('reversed_window_interval', path)
        for key,item in value.items():
            if key.endswith('_utc') and type(item) is str:
                _utc(item,path+'/'+key)
            _facts_and_clocks(item,path+'/'+key)


def _unknown_paths(value, path='$'):
    result = []
    if type(value) is dict:
        if value.get('status') == 'unknown':
            result.append(path)
        for key,item in value.items():
            result.extend(_unknown_paths(item,path+'/'+key))
    elif type(value) is list:
        for i,item in enumerate(value):
            result.extend(_unknown_paths(item,path+'/'+str(i)))
    return result


def _spot_sim_domain_contract(value):
    scope=value['scope'];feature=value['feature_contract'];target=value['target_contract']
    domains={'TREND':('original_trend_preentry_v1',('trend_votes','realized_vol','size_multiplier'),
        ('count','simple_bar_return_std_ratio','position_size_multiplier_ratio')),
        'SPOT':('original_spot_preentry_v1',('score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h'),
        ('quality_score_points_0_100','confidence_ratio_0_05_1','percentage_points',
         'rsi_points_0_100','rsi_points_0_100','rsi_points_0_100'))}
    if scope['bot']not in domains:return False
    schema,order,units=domains[scope['bot']]
    expected=dict(label_basis='original_sim_modeled_quote_over_acquisition_v1',output_unit='modeled_quote_return_bps',
        denominator_basis='original_sim_entry_invested_plus_model_entry_fee_v1',
        cost_policy='spot_original_sim_modeled_outputs_v1',cost_evidence_status='estimated_original_sim_model',
        cost_evidence_source='original_spot_model_cost_evidence_v1',
        cost_evidence_basis='original_binary64_model_outputs_exact_decimal_v1',qualified_label_directions=['LONG'])
    return(scope['market_type']=='spot'and scope['execution_mode']=='SIM'and scope['allowed_directions']==['LONG']
        and feature['feature_schema']==schema and tuple(feature['feature_order'])==order
        and tuple(item['unit']for item in feature['features'])==units
        and all(item['window_contract']['status']!='known'or(
            item['window_contract']['value']['lookback_bars']is None
            and item['window_contract']['value']['producer_window_start_utc']is None
            and item['window_contract']['value']['producer_window_end_utc']is None)
            for item in feature['features'])
        and all(target.get(key)==item for key,item in expected.items())
        and value['training_contract']['training_report_digest_basis']=='original_spot_sim_report_without_experiment_sha256_canonical_v1')


def _artifact(value):
    feature, numeric, target, scope = (value[key] for key in ('feature_contract','numeric_payload','target_contract','scope'))
    order = feature['feature_order']
    if order != [item['name'] for item in feature['features']] or order != numeric['feature_order']:
        _error('feature_order_mismatch')
    if value['decision_policy']['output_unit'] != target['output_unit']:
        _error('output_unit_mismatch')
    if not set(scope['allowed_directions']) <= set(target['qualified_label_directions']):
        _error('unqualified_direction')
    payload = _canonical(numeric)
    manifest = _canonical({key:item for key,item in value.items() if key != 'numeric_payload'})
    if len(payload) > 1048576 or len(manifest) > 65536:
        _error('artifact_component_byte_budget')
    try:
        expected=dict(feature_order=tuple(numeric['feature_order']),
            coefficients=tuple(float(item)for item in numeric['coefficients']),
            intercept=float(numeric['intercept']),probability_scale=float(numeric['probability_scale']),
            probability_intercept=float(numeric['probability_intercept']),version=numeric['version'].strip(),
            feature_means=tuple(float(item)for item in numeric['feature_means']),
            feature_scales=tuple(float(item)for item in numeric['feature_scales']))
        model = LinearExpectancyModel(**{key:tuple(item) if type(item) is list else item for key,item in numeric.items()})
    except (ValueError, TypeError, OverflowError) as error:
        raise ContractCodecError('invalid_existing_numeric_model', '$/numeric_payload') from error
    def same_operand(actual,operand):
        if type(actual)is not type(operand):return False
        if type(operand)is float:return actual.hex()==operand.hex()
        if type(operand)is tuple:return len(actual)==len(operand)and all(same_operand(a,b)for a,b in zip(actual,operand,strict=True))
        return actual==operand
    try:matched=type(model)is LinearExpectancyModel and all(same_operand(getattr(model,key),operand)for key,operand in expected.items())
    except(AttributeError,TypeError,ValueError,OverflowError):matched=False
    if not matched:_error('numeric_model_constructor_operand_mismatch','$/numeric_payload')
    if scope['bot'] == 'FUTREND':
        if (scope['market_type'] != 'swap' or scope['allowed_directions'] != ['LONG']
                or target['qualified_label_directions'] != ['LONG']
                or target['label_basis'] != _LABEL or target['output_unit'] != _OUTPUT
                or target['denominator_basis'] != _DENOMINATOR
                or value['training_contract']['training_report_digest_basis']!='original_futrend_report_without_experiment_sha256_canonical_v1'
                or feature['feature_schema'] != 'original_futrend_preentry_v1'
                or tuple(order) != _FEATURES or tuple(f['unit'] for f in feature['features']) != _FUTREND_UNITS):
            _error('original_futrend_contract_mismatch')
        mode = scope['mode'] if value['kind'] == 'bound_expectancy_artifact_v2' else scope['execution_mode']
        declared = (mode,target['cost_evidence_status'],target['cost_evidence_source'],target['cost_evidence_basis'])
        if _COSTS.get(target['cost_policy']) != declared:
            _error('original_cost_domain_mismatch')
    if target['label_basis']=='original_sim_modeled_quote_over_acquisition_v1'and not _spot_sim_domain_contract(value):
        _error('original_spot_sim_contract_mismatch')
    training = value['training_contract']
    if training['split_controls']['min_train'] < 30:
        _error('original_min_train_below_30')
    if _utc(training['max_retained_label_available_utc'],'$/training_contract/max_retained_label_available_utc') > _utc(training['data_as_of_utc'],'$/training_contract/data_as_of_utc'):
        _error('label_available_after_data_cutoff')
    paths = []
    for item in training['source_graph']:
        path = item['path']
        if ('\\' in path or ':' in path or path.startswith('/') or any(p in ('','.','..') for p in path.split('/'))
                or any(ord(c)<32 or ord(c)==127 for c in path)):
            _error('source_path_not_repository_relative')
        paths.append(path)
    if len(set(paths)) != len(paths):
        _error('duplicate_source_path')
    return model, payload


def _features(value):
    if value['feature_order'] != [item['name'] for item in value['features']]:
        _error('feature_order_mismatch')
    for index,item in enumerate(value['features']):
        path = '$/features/'+str(index)
        raw, rawtype = item['original_raw_value'], item['original_raw_type']
        status = item['raw_status']
        if rawtype == 'nonfinite':
            if raw is not None or status != 'invalid_nonfinite':
                _error('nonfinite_raw_representation',path)
        elif rawtype is not None:
            expected = {'number':type(raw) in (int,float),'string':type(raw) is str,
                        'boolean':type(raw) is bool,'null':raw is None}[rawtype]
            if not expected:
                _error('raw_type_mismatch',path)
        if status == 'known_category':
            if (value['caller_scope']['bot']!='SPOT'
                    or value['feature_schema']!='original_spot_preentry_v1'
                    or value['feature_order']!=['score','confidence','change_pct','rsi_15m','rsi_1h','rsi_4h']
                    or item['name']!='confidence'or item['unit']!='confidence_ratio_0_05_1'
                    or rawtype!='string'or raw not in('LOW','MEDIUM','HIGH')
                    or item['derived_scalar']!={'LOW':0.,'MEDIUM':.5,'HIGH':1.}[raw]
                    or item['original_raw_source_ref']is None
                    or item['producer_policy_ref']['status']!='known'
                    or item['producer_window']['status']!='known'
                    or item['producer_observation']['status']!='known'):
                _error('closed_original_confidence_category_required',path)
        if status == 'known_numeric':
            if (item['derived_scalar'] is None or rawtype not in ('number','string')
                    or item['original_raw_source_ref'] is None
                    or item['producer_policy_ref']['status'] != 'known'
                    or item['producer_window']['status'] != 'known'
                    or item['producer_observation']['status'] != 'known'):
                _error('known_numeric_missing_original_operands',path)
            if rawtype == 'string':
                try:
                    finite = math.isfinite(float(raw))
                except (ValueError,OverflowError):
                    finite = False
                if not finite:
                    _error('raw_numeric_string_not_finite',path)
            end = item['producer_window']['value']['producer_window_end_utc']
            if end is not None:
                end_time = _utc(end,path+'/producer_window/value/producer_window_end_utc')
                delta = end_time-datetime(1970,1,1,tzinfo=end_time.tzinfo)
                end_us = (delta.days*86400+delta.seconds)*1000000+delta.microseconds
                if end_us>item['producer_observation']['upper_ms']*1000:
                    _error('measured_window_after_producer_observation',path)
        elif status == 'unknown_legacy_origin':
            if rawtype is not None or raw is not None or item['original_raw_source_ref'] is not None:
                _error('legacy_raw_origin_not_retained',path)
        elif status == 'invalid_nonfinite' and (rawtype != 'nonfinite' or raw is not None):
            _error('nonfinite_raw_representation',path)


def _observation(value):
    kind = value['observation_kind']
    needed = {'fit_complete':('subject_report_sha256','subject_payload_sha256'),
        'stage_commit_ack':('subject_artifact_sha256','subject_scope_sha256'),
        'existing_artifact_read':('subject_artifact_sha256','subject_scope_sha256'),
        'activation_commit_ack':('subject_scope_sha256','subject_activation_event_sha256','subject_generation'),
        'activation_snapshot_read':('subject_scope_sha256','subject_activation_event_sha256','subject_generation'),
        'pin_commit_ack':('subject_pin_sha256','subject_scope_sha256'),
        'existing_pin_read':('subject_pin_sha256','subject_scope_sha256')}[kind]
    if any(value[key] is None for key in needed):
        _error('missing_observation_subject')
    if kind in ('stage_commit_ack','existing_artifact_read') and any(value[key] is not None for key in ('subject_pin_sha256','subject_activation_event_sha256','subject_generation')):
        _error('mixed_observation_subject')
    if kind == 'fit_complete' and any(value[key] is not None for key in ('subject_pin_sha256','subject_activation_event_sha256','subject_generation','subject_artifact_sha256')):
        _error('mixed_observation_subject')
    if kind in ('activation_commit_ack','activation_snapshot_read') and value['subject_pin_sha256'] is not None:
        _error('mixed_observation_subject')
    if value['origin_first_ack_status'] == 'observed' and value['native_effect_ref'] is None:
        _error('first_ack_claim_without_native_reference')


def _context(value):
    selection = value['model_selection']
    references = ('expected_scope_sha256','artifact_sha256','contract_sha256','activation_generation','activation_event_sha256','model_read_observation_sha256')
    if selection['state'] == 'bound_snapshot':
        if any(selection[key] is None for key in references) or selection['reason_code'] is not None:
            _error('bound_selection_incomplete')
    elif selection['state'] == 'legacy_unbound':
        if any(selection[key] is not None for key in references[1:]):
            _error('legacy_selection_contains_bound_identity')
    elif not selection['reason_code']:
        _error('unavailable_selection_without_reason')
    if (selection['activation_generation'] is None) != (selection['activation_event_sha256'] is None):
        _error('activation_identity_pair_incomplete')


def _decision(value):
    state = value['availability_status']
    if state == 'legacy_unbound' and any(value[key] is not None for key in ('output_unit','label_basis','cost_policy')):
        _error('legacy_decision_claims_bound_units')


def canonical_digest_preimages(document):
    """Builder preimages, not digest verification or a native trust operation."""
    if type(document) is not dict:
        _error('document_object_required')
    _tree(document)
    kind = document.get('kind')
    if type(kind) is not str or kind not in _LIMITS:
        _error('unknown_document_kind')
    schema, maximum = _LIMITS[kind]
    _shape(document,_DEFS[schema])
    if len(_canonical(document)) > maximum:
        _error('json_byte_budget')
    result = {}
    if kind in ('bound_expectancy_artifact_v1', 'bound_expectancy_artifact_v2'):
        result.update(payload_sha256=_canonical(document['numeric_payload']),
            scope_sha256=_canonical(document['scope']),
            contract_sha256=_canonical({key:document[key] for key in ('scope','feature_contract','target_contract','decision_policy')}))
    field = _DIGEST_FIELDS.get(kind)
    if field is not None:
        result[field] = _canonical({key:item for key,item in document.items() if key != field})
    return result


def _parsed(value):
    kind = value.get('kind') if type(value) is dict else None
    if type(kind) is not str or kind not in _LIMITS:
        _error('unknown_document_kind')
    schema, maximum = _LIMITS[kind]
    _tree(value);_shape(value,_DEFS[schema]);_facts_and_clocks(value)
    encoded = _canonical(value)
    if len(encoded) > maximum:
        _error('json_byte_budget')
    model = payload = None
    if kind in ('bound_expectancy_artifact_v1', 'bound_expectancy_artifact_v2'):
        model,payload = _artifact(value)
    elif kind == 'artifact_candidate_result_v2' and value['artifact'] is not None:
        _document(value['artifact'], 'bound_expectancy_artifact_v2')
    elif kind == 'original_entry_feature_observation_v1':
        _features(value)
    elif kind == 'native_model_observation_v1':
        _observation(value)
    elif kind == 'entry_model_decision_context_v1':
        _context(value)
    elif kind in ('expectancy_decision_core_v1','tagged_expectancy_decision_v1'):
        _decision(value)
    for field,preimage in canonical_digest_preimages(value).items():
        if value[field] != hashlib.sha256(preimage).hexdigest():
            _error('content_digest_mismatch','$/'+field)
    unresolved = _unknown_paths(value)
    if kind in ('bound_expectancy_artifact_v1', 'bound_expectancy_artifact_v2'):
        if value['scope']['bot'] != 'FUTREND'and not _spot_sim_domain_contract(value):
            unresolved.append('$/target_contract/unsupported_original_label_domain')
        coverage = value['feature_contract']['training_raw_coverage']
        if coverage['status']=='known' and coverage['value']['unknown_rows']:
            unresolved.append('$/feature_contract/training_raw_coverage/unknown_rows')
    elif kind == 'original_entry_feature_observation_v1':
        unresolved.extend('$/features/'+str(i)+'/raw_status' for i,item in enumerate(value['features']) if item['raw_status']not in('known_numeric','known_category'))
    elif kind == 'native_model_observation_v1' and value['native_effect_ref'] is None:
        unresolved.append('$/native_effect_ref')
    elif kind == 'entry_model_decision_context_v1' and value['model_selection']['state']!='bound_snapshot':
        unresolved.append('$/model_selection/'+value['model_selection']['state'])
    identity = value.get(_DIGEST_FIELDS.get(kind,''),hashlib.sha256(encoded).hexdigest())
    fields = dict(kind=kind,canonical_bytes=encoded,content_digest=identity,unresolved_paths=tuple(sorted(set(unresolved))))
    if model is not None:
        return ParsedBoundExpectancyArtifact(**fields,numeric_model=model,numeric_payload_bytes=payload)
    return ParsedContractDocument(**fields)


def _document(value, kind):
    if isinstance(value,ParsedContractDocument):
        value = _decode(value.canonical_bytes,_LIMITS[kind][1])
    elif type(value) is bytes:
        value = _decode(value,_LIMITS[kind][1])
    elif type(value) is not dict:
        _error('document_object_or_bytes_required')
    if type(value) is not dict or value.get('kind') != kind:
        _error('document_kind_mismatch')
    return _parsed(value)


def decode_bound_expectancy_artifact(raw_bytes, *, expected_contract=None, scope_version=1):
    if type(raw_bytes) is not bytes:
        _error('artifact_bytes_required')
    if type(scope_version) is not int or scope_version not in (1, 2):
        _error('artifact_scope_version')
    # Existing stores/consumers retain the strict V1 default. Only an explicit
    # research caller may request the separate six-field V2 wire contract.
    parsed = _document(raw_bytes, 'bound_expectancy_artifact_v2' if scope_version == 2
        else 'bound_expectancy_artifact_v1')
    if expected_contract is not None:
        _tree(expected_contract)
        if type(expected_contract) is not dict or set(expected_contract) != {'scope','feature_contract','target_contract','decision_policy'}:
            _error('expected_contract_keyset')
        native = parsed.to_native()
        actual = {key:native[key] for key in expected_contract}
        if _canonical(expected_contract) != _canonical(actual):
            _error('declared_expected_contract_mismatch')
    return parsed


def decode_original_feature_observation(raw_bytes):
    if type(raw_bytes) is not bytes:
        _error('feature_bytes_required')
    return _document(raw_bytes,'original_entry_feature_observation_v1')


def validate_entry_model_decision_context(context):
    return _document(context,'entry_model_decision_context_v1')


def tag_existing_expectancy_decision(existing_decision, parsed_context, *, finalized_refs):
    if type(existing_decision) is not ExpectancyDecision:
        _error('existing_expectancy_decision_required')
    if type(finalized_refs) is not dict or 'decision_core' not in finalized_refs or set(finalized_refs) - {
            'decision_core','pin_capsule','model_observation','pin_persistence_observation','feature_observation','artifact'}:
        _error('finalized_reference_keyset')
    context = validate_entry_model_decision_context(parsed_context).to_native()
    core = _document(finalized_refs['decision_core'],'expectancy_decision_core_v1').to_native()
    scalars = {key:getattr(existing_decision,key) for key in _SCALARS}
    if _canonical(scalars) != _canonical({key:core[key] for key in _SCALARS}):
        _error('legacy_decision_scalars_changed')
    if core['entry_id'] != context['entry_id'] or core['context_sha256'] != context['context_sha256']:
        _error('decision_context_link_mismatch')
    selection = context['model_selection']
    if core['availability_status']=='known':
        expected_allowed = core['shadow_allowed'] if context['gate_mode']=='enforce' else True
        if core['allowed'] is not expected_allowed:
            _error('decision_gate_mode_mismatch')
        if (selection['state']!='bound_snapshot' or any(finalized_refs.get(key) is None
                for key in ('artifact','feature_observation','model_observation'))):
            _error('known_decision_missing_bound_documents')
        if context['actual_model_decision_interval']['status']!='known':
            _error('known_decision_clock_unknown')
    pin = observation = None
    pin_observation_unresolved = ()
    if finalized_refs.get('pin_capsule') is not None:
        pin = _document(finalized_refs['pin_capsule'],'entry_model_pin_capsule_v1').to_native()
        checks = {'entry_id':context['entry_id'],'context_sha256':context['context_sha256'],
            'decision_sha256':core['decision_sha256'],'feature_observation_sha256':context['feature_observation_sha256'],
            'scope_sha256':selection['expected_scope_sha256']}
        checks.update({key:selection[key] for key in ('artifact_sha256','contract_sha256','activation_generation','activation_event_sha256','model_read_observation_sha256')})
        if any(pin[key] != item for key,item in checks.items()):
            _error('pin_capsule_link_mismatch')
    if finalized_refs.get('pin_persistence_observation') is not None:
        parsed_pin_observation = _document(finalized_refs['pin_persistence_observation'],'native_model_observation_v1')
        observation = parsed_pin_observation.to_native()
        pin_observation_unresolved = tuple('$/finalized_refs/pin_persistence_observation'+path[1:]
            for path in parsed_pin_observation.unresolved_paths)
        if pin is None or observation['observation_kind'] not in ('pin_commit_ack','existing_pin_read') or observation['subject_pin_sha256'] != pin['pin_sha256'] or observation['subject_scope_sha256'] != pin['scope_sha256']:
            _error('pin_observation_link_mismatch')
        for echoed,key in [('subject_artifact_sha256','artifact_sha256'),('subject_activation_event_sha256','activation_event_sha256'),('subject_generation','activation_generation')]:
            if observation[echoed] is not None and observation[echoed] != pin[key]:
                _error('pin_observation_echo_mismatch')
        _causal_clock(context['actual_model_decision_interval'],observation['observed_interval'])
    if finalized_refs.get('model_observation') is not None:
        parsed_model_obs = _document(finalized_refs['model_observation'],'native_model_observation_v1')
        model_obs = parsed_model_obs.to_native()
        if (model_obs['observation_kind'] != 'activation_snapshot_read'
                or model_obs['observation_sha256'] != selection['model_read_observation_sha256']
                or model_obs['subject_scope_sha256'] != selection['expected_scope_sha256']
                or model_obs['subject_artifact_sha256'] != selection['artifact_sha256']
                or model_obs['subject_activation_event_sha256'] != selection['activation_event_sha256']
                or model_obs['subject_generation'] != selection['activation_generation']):
            _error('model_observation_link_mismatch')
        read,decision = model_obs['observed_interval'],context['actual_model_decision_interval']
        if core['availability_status']=='known' and (read['status']!='known' or decision['status']!='known'):
            _error('model_not_available_before_decision')
        if core['availability_status']=='known' and parsed_model_obs.unresolved_paths:
            _error('model_observation_incomplete')
        _causal_clock(read,decision)
    if finalized_refs.get('feature_observation') is not None:
        parsed_feature = _document(finalized_refs['feature_observation'],'original_entry_feature_observation_v1')
        feature = parsed_feature.to_native()
        if feature['entry_id']!=context['entry_id'] or feature['caller_scope']!=context['caller_scope'] or feature['feature_observation_sha256']!=context['feature_observation_sha256']:
            _error('feature_context_link_mismatch')
        if core['availability_status']=='known':
            if parsed_feature.unresolved_paths:
                _error('original_feature_observation_incomplete')
            for item in feature['features']:
                _causal_clock(item['producer_observation'],context['actual_model_decision_interval'])
    if finalized_refs.get('artifact') is not None:
        parsed_artifact = _document(finalized_refs['artifact'],'bound_expectancy_artifact_v1')
        artifact = parsed_artifact.to_native()
        if (artifact['artifact_sha256']!=selection['artifact_sha256'] or artifact['contract_sha256']!=selection['contract_sha256']
                or artifact['scope_sha256']!=selection['expected_scope_sha256']
                or artifact['target_contract']['output_unit']!=core['output_unit']
                or artifact['target_contract']['label_basis']!=core['label_basis']
                or artifact['target_contract']['cost_policy']!=core['cost_policy']):
            _error('artifact_decision_link_mismatch')
        if (any(artifact['scope'][key]!=context['caller_scope'][key] for key in
                ('bot','venue','market_type','execution_mode','account_scope','consumer_policy_ref'))
                or context['caller_scope']['direction'] not in artifact['scope']['allowed_directions']):
            _error('artifact_caller_scope_mismatch')
        if core['output_unit']!=context['decision_policy']['output_unit']:
            _error('decision_policy_unit_mismatch')
        if core['availability_status']=='known' and parsed_artifact.unresolved_paths:
            _error('artifact_contract_incomplete')
        if core['availability_status']=='known' and core['model_version']!=parsed_artifact.numeric_model.version:
            _error('numeric_snapshot_version_mismatch')
        for observed in (model_obs if finalized_refs.get('model_observation') is not None else None,observation):
            if observed is not None:
                for field,expected in (('subject_report_sha256',artifact['training_contract']['training_report_sha256']),
                        ('subject_payload_sha256',artifact['payload_sha256'])):
                    if observed[field] is not None and observed[field]!=expected:
                        _error('observation_artifact_echo_mismatch')
        if finalized_refs.get('feature_observation') is not None:
            if feature['feature_schema']!=artifact['feature_contract']['feature_schema'] or feature['feature_order']!=artifact['feature_contract']['feature_order']:
                _error('feature_artifact_schema_mismatch')
            for observed, declared in zip(feature['features'],artifact['feature_contract']['features'],strict=True):
                if observed['unit']!=declared['unit'] or observed['producer_policy_ref']['value']!=declared['producer_policy_ref']['value']:
                    _error('feature_artifact_policy_mismatch')
                observed_window, declared_window = observed['producer_window'],declared['window_contract']
                if observed_window['status']=='known' and declared_window['status']=='known':
                    keys=('policy_id','timeframe','lookback_bars','settlement_interval_seconds')
                    if _spot_sim_domain_contract(artifact):
                        # This closed SIM target stores algorithm/config policy,
                        # not a fixed observed-prefix length or UTC interval.
                        # Preserve actual observation count/time and all clocks.
                        if declared_window['value']['lookback_bars']is not None:
                            _error('original_spot_sim_static_window_contract_mismatch')
                        keys=('policy_id','timeframe','settlement_interval_seconds')
                    if any(observed_window['value'][key]!=declared_window['value'][key]for key in keys):
                        _error('feature_artifact_window_mismatch')
    if core['availability_status']=='legacy_unbound' and (selection['state']!='legacy_unbound' or pin is not None):
        _error('legacy_decision_contains_bound_pin')
    if core['availability_status']=='unavailable' and context['integration_mode']!='legacy_compatible':
        if (core['expected_net_bps'] is not None or core['probability_positive'] is not None or core['shadow_allowed']
                or core['allowed'] is not (context['gate_mode']!='enforce')):
            _error('unavailable_decision_semantics_changed')
    tagged = {key:core[key] for key in _SCALARS}
    tagged.update(schema_version=1,kind='tagged_expectancy_decision_v1',entry_id=core['entry_id'],context_sha256=core['context_sha256'],
        decision_sha256=core['decision_sha256'],artifact_sha256=selection['artifact_sha256'],contract_sha256=selection['contract_sha256'],
        activation_generation=selection['activation_generation'],activation_event_sha256=selection['activation_event_sha256'],
        entry_pin_sha256=None if pin is None else pin['pin_sha256'],
        pin_persistence_observation_sha256=None if observation is None else observation['observation_sha256'],
        **{key:core[key] for key in ('output_unit','label_basis','cost_policy','availability_status','reason_code')})
    parsed = _parsed(tagged)
    return replace(parsed,unresolved_paths=tuple(sorted(set(parsed.unresolved_paths+pin_observation_unresolved))))


def _causal_clock(earlier, later):
    if earlier['status']=='known' and later['status']=='known':
        same_process = bool(earlier['process_nonce']) and earlier['process_nonce']==later['process_nonce']
        ordered_mono = earlier['monotonic_after_ns']<=later['monotonic_before_ns']
        if same_process and not ordered_mono:
            _error('same_process_monotonic_order_mismatch')
        if earlier['lower_ms']>later['upper_ms']:
            _error('observation_after_decision')
        if earlier['upper_ms']>later['lower_ms']:
            same_clock = (bool(earlier['clock_loaded_manifest_sha256'])
                and earlier['clock_loaded_manifest_sha256']==later['clock_loaded_manifest_sha256']
                and bool(earlier['clock_bound_kind'])
                and earlier['clock_bound_kind']==later['clock_bound_kind'])
            if not (same_process and same_clock and ordered_mono):
                _error('observation_after_decision')


# Closed schema descriptors from reviewed catalog22dd8af1...937f2. They are
# static code data, not a runtime file/schema loader or an execution allowlist.
_DEFS = {'Sha256': {'type': 'string', 'pattern': '^[0-9a-f]{64}$'},
 'Token': {'type': 'string', 'minLength': 1, 'maxLength': 256, 'pattern': '^[^\\u0000-\\u001f\\u007f]+$'},
 'Name': {'type': 'string', 'minLength': 1, 'maxLength': 64, 'pattern': '^[A-Za-z][A-Za-z0-9_]*$'},
 'Reason': {'type': 'string', 'minLength': 1, 'maxLength': 512},
 'FiniteNumber': {'type': 'number',
                  'description': 'Decode only exact Python int/float, neverbool; float(value) must be '
                                 'finite; numeric strings forbidden in new DTO.'},
 'NonnegativeInteger': {'type': 'integer', 'minimum': 0, 'maximum': 9223372036854775807},
 'PositiveInteger': {'type': 'integer', 'minimum': 1, 'maximum': 9223372036854775807},
 'UtcMs': {'$ref': '#/$defs/PositiveInteger'},
 'UtcText': {'type': 'string',
             'minLength': 20,
             'maxLength': 32,
             'description': 'Timezone-aware UTC, canonical Z form; preserve original microsecond precision, '
                            'no float/mtime conversion.'},
 'Bot': {'enum': ['SPOT', 'TREND', 'FUTURES', 'CROSS', 'FUTREND']},
 'ExecutionMode': {'enum': ['LIVE', 'SIM']},
 'GateMode': {'enum': ['disabled', 'shadow', 'enforce']},
 'Direction': {'enum': ['LONG', 'SHORT']},
 'Unit': {'enum': ['quality_score_points_0_100',
                   'confidence_low0_medium0_5_high1',
                   'confidence_ratio_0_05_1',
                   'percentage_points',
                   'rsi_points',
                   'rsi_points_0_100',
                   'position_size_multiplier_ratio',
                   'count',
                   'simple_bar_return_std_ratio',
                   'dimensionless_multiplier',
                   'price_spread_bps_of_mid',
                   'long1_short_minus1']},
 'EvidenceRef': {'type': 'object',
                 'additionalProperties': False,
                 'required': ['kind', 'id', 'sha256', 'witness_sha256', 'namespace_identity_ref_sha256'],
                 'properties': {'kind': {'enum': ['original_native_record',
                                                  'known_compatibility_profile',
                                                  'training_report',
                                                  'planned_trial',
                                                  'source_inventory']},
                                'id': {'$ref': '#/$defs/Token'},
                                'sha256': {'$ref': '#/$defs/Sha256'},
                                'witness_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'}, {'type': 'null'}]},
                                'namespace_identity_ref_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                            {'type': 'null'}]}}},
 'DigestFact': {'oneOf': [{'type': 'object',
                           'additionalProperties': False,
                           'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                           'properties': {'status': {'const': 'known'},
                                          'value': {'$ref': '#/$defs/Sha256'},
                                          'evidence_refs': {'type': 'array',
                                                            'items': {'$ref': '#/$defs/EvidenceRef'},
                                                            'minItems': 1,
                                                            'maxItems': 64},
                                          'reason_code': {'type': 'null'}}},
                          {'type': 'object',
                           'additionalProperties': False,
                           'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                           'properties': {'status': {'const': 'unknown'},
                                          'value': {'type': 'null'},
                                          'evidence_refs': {'type': 'array',
                                                            'items': {'$ref': '#/$defs/EvidenceRef'},
                                                            'minItems': 0,
                                                            'maxItems': 64},
                                          'reason_code': {'$ref': '#/$defs/Token'}}}]},
 'WindowSpec': {'type': 'object',
                'additionalProperties': False,
                'required': ['policy_id',
                             'timeframe',
                             'lookback_bars',
                             'producer_window_start_utc',
                             'producer_window_end_utc',
                             'settlement_interval_seconds'],
                'properties': {'policy_id': {'$ref': '#/$defs/Token'},
                               'timeframe': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                               'lookback_bars': {'oneOf': [{'$ref': '#/$defs/PositiveInteger'},
                                                           {'type': 'null'}]},
                               'producer_window_start_utc': {'oneOf': [{'$ref': '#/$defs/UtcText'},
                                                                       {'type': 'null'}]},
                               'producer_window_end_utc': {'oneOf': [{'$ref': '#/$defs/UtcText'},
                                                                     {'type': 'null'}]},
                               'settlement_interval_seconds': {'oneOf': [{'$ref': '#/$defs/PositiveInteger'},
                                                                         {'type': 'null'}]}}},
 'WindowFact': {'oneOf': [{'type': 'object',
                           'additionalProperties': False,
                           'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                           'properties': {'status': {'const': 'known'},
                                          'value': {'$ref': '#/$defs/WindowSpec'},
                                          'evidence_refs': {'type': 'array',
                                                            'items': {'$ref': '#/$defs/EvidenceRef'},
                                                            'minItems': 1,
                                                            'maxItems': 64},
                                          'reason_code': {'type': 'null'}}},
                          {'type': 'object',
                           'additionalProperties': False,
                           'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                           'properties': {'status': {'const': 'unknown'},
                                          'value': {'type': 'null'},
                                          'evidence_refs': {'type': 'array',
                                                            'items': {'$ref': '#/$defs/EvidenceRef'},
                                                            'minItems': 0,
                                                            'maxItems': 64},
                                          'reason_code': {'$ref': '#/$defs/Token'}}}]},
 'RawCoverageFact': {'oneOf': [{'type': 'object',
                                'additionalProperties': False,
                                'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                                'properties': {'status': {'const': 'known'},
                                               'value': {'type': 'object',
                                                         'additionalProperties': False,
                                                         'required': ['known_rows',
                                                                      'unknown_rows',
                                                                      'producer_policy_id'],
                                                         'properties': {'known_rows': {'$ref': '#/$defs/NonnegativeInteger'},
                                                                        'unknown_rows': {'$ref': '#/$defs/NonnegativeInteger'},
                                                                        'producer_policy_id': {'$ref': '#/$defs/Token'}}},
                                               'evidence_refs': {'type': 'array',
                                                                 'items': {'$ref': '#/$defs/EvidenceRef'},
                                                                 'minItems': 1,
                                                                 'maxItems': 64},
                                               'reason_code': {'type': 'null'}}},
                               {'type': 'object',
                                'additionalProperties': False,
                                'required': ['status', 'value', 'evidence_refs', 'reason_code'],
                                'properties': {'status': {'const': 'unknown'},
                                               'value': {'type': 'null'},
                                               'evidence_refs': {'type': 'array',
                                                                 'items': {'$ref': '#/$defs/EvidenceRef'},
                                                                 'minItems': 0,
                                                                 'maxItems': 64},
                                               'reason_code': {'$ref': '#/$defs/Token'}}}]},
 'Scope': {'type': 'object',
           'additionalProperties': False,
           'required': ['bot',
                        'venue',
                        'market_type',
                        'execution_mode',
                        'account_scope',
                        'allowed_directions',
                        'settlement_currency',
                        'consumer_policy_ref'],
           'properties': {'bot': {'$ref': '#/$defs/Bot'},
                          'venue': {'type': 'string',
                                    'minLength': 1,
                                    'maxLength': 64,
                                    'pattern': '^[a-z0-9_-]+$'},
                          'market_type': {'enum': ['spot', 'swap']},
                          'execution_mode': {'$ref': '#/$defs/ExecutionMode'},
                          'account_scope': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                          'allowed_directions': {'type': 'array',
                                                 'items': {'$ref': '#/$defs/Direction'},
                                                 'minItems': 1,
                                                 'maxItems': 2,
                                                 'uniqueItems': True},
                          'settlement_currency': {'const': 'USDT'},
                          'consumer_policy_ref': {'$ref': '#/$defs/DigestFact'}}},
 'FeatureSpec': {'type': 'object',
                 'additionalProperties': False,
                 'required': ['name', 'unit', 'producer_policy_ref', 'window_contract'],
                 'properties': {'name': {'$ref': '#/$defs/Name'},
                                'unit': {'$ref': '#/$defs/Unit'},
                                'producer_policy_ref': {'$ref': '#/$defs/DigestFact'},
                                'window_contract': {'$ref': '#/$defs/WindowFact'}}},
 'FeatureContract': {'type': 'object',
                     'additionalProperties': False,
                     'required': ['feature_schema',
                                  'feature_order',
                                  'features',
                                  'missingness_policy',
                                  'training_raw_coverage'],
                     'properties': {'feature_schema': {'$ref': '#/$defs/Token'},
                                    'feature_order': {'type': 'array',
                                                      'items': {'$ref': '#/$defs/Name'},
                                                      'minItems': 1,
                                                      'maxItems': 64,
                                                      'uniqueItems': True},
                                    'features': {'type': 'array',
                                                 'items': {'$ref': '#/$defs/FeatureSpec'},
                                                 'minItems': 1,
                                                 'maxItems': 64},
                                    'missingness_policy': {'const': 'original_raw_known_required_v1'},
                                    'training_raw_coverage': {'$ref': '#/$defs/RawCoverageFact'}}},
 'TargetContract': {'type': 'object',
                    'additionalProperties': False,
                    'required': ['label_basis',
                                 'output_unit',
                                 'denominator_basis',
                                 'cashflow_assembly_policy_ref',
                                 'cost_policy',
                                 'cost_evidence_status',
                                 'cost_evidence_source',
                                 'cost_evidence_basis',
                                 'cost_policy_ref',
                                 'qualified_label_directions',
                                 'direction_conditioning_policy_ref'],
                    'properties': {'label_basis': {'$ref': '#/$defs/Token'},
                                   'output_unit': {'$ref': '#/$defs/Token'},
                                   'denominator_basis': {'$ref': '#/$defs/Token'},
                                   'cashflow_assembly_policy_ref': {'$ref': '#/$defs/DigestFact'},
                                   'cost_policy': {'$ref': '#/$defs/Token'},
                                   'cost_evidence_status': {'$ref': '#/$defs/Token'},
                                   'cost_evidence_source': {'$ref': '#/$defs/Token'},
                                   'cost_evidence_basis': {'$ref': '#/$defs/Token'},
                                   'cost_policy_ref': {'$ref': '#/$defs/DigestFact'},
                                   'qualified_label_directions': {'type': 'array',
                                                                  'items': {'$ref': '#/$defs/Direction'},
                                                                  'minItems': 1,
                                                                  'maxItems': 2,
                                                                  'uniqueItems': True},
                                   'direction_conditioning_policy_ref': {'$ref': '#/$defs/DigestFact'}}},
 'NumericPayload': {'type': 'object',
                    'additionalProperties': False,
                    'required': ['feature_order',
                                 'coefficients',
                                 'intercept',
                                 'probability_scale',
                                 'probability_intercept',
                                 'version',
                                 'feature_means',
                                 'feature_scales'],
                    'properties': {'feature_order': {'type': 'array',
                                                     'items': {'$ref': '#/$defs/Name'},
                                                     'minItems': 1,
                                                     'maxItems': 64,
                                                     'uniqueItems': True},
                                   'coefficients': {'type': 'array',
                                                    'items': {'$ref': '#/$defs/FiniteNumber'},
                                                    'minItems': 1,
                                                    'maxItems': 64},
                                   'intercept': {'$ref': '#/$defs/FiniteNumber'},
                                   'probability_scale': {'$ref': '#/$defs/FiniteNumber'},
                                   'probability_intercept': {'$ref': '#/$defs/FiniteNumber'},
                                   'version': {'$ref': '#/$defs/Token'},
                                   'feature_means': {'type': 'array',
                                                     'items': {'$ref': '#/$defs/FiniteNumber'},
                                                     'minItems': 0,
                                                     'maxItems': 64},
                                   'feature_scales': {'type': 'array',
                                                      'items': {'$ref': '#/$defs/FiniteNumber'},
                                                      'minItems': 0,
                                                      'maxItems': 64}}},
 'DecisionPolicy': {'type': 'object',
                    'additionalProperties': False,
                    'required': ['policy_id',
                                 'min_expected_net_bps',
                                 'expected_value_operator',
                                 'min_probability_positive',
                                 'probability_operator',
                                 'output_unit'],
                    'properties': {'policy_id': {'const': 'existing_net_expectancy_defaults_v1'},
                                   'min_expected_net_bps': {'type': 'number', 'const': 0.0},
                                   'expected_value_operator': {'const': '>'},
                                   'min_probability_positive': {'type': 'number', 'const': 0.5},
                                   'probability_operator': {'const': '>='},
                                   'output_unit': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]}}},
 'SourceFile': {'type': 'object',
                'additionalProperties': False,
                'required': ['path', 'sha256', 'bytes'],
                'properties': {'path': {'type': 'string',
                                        'minLength': 1,
                                        'maxLength': 256,
                                        'description': 'Canonical repository-relative source path; no '
                                                       '.env/account/config/runtime path supplied for '
                                                       'decoding.'},
                               'sha256': {'$ref': '#/$defs/Sha256'},
                               'bytes': {'type': 'integer', 'minimum': 1, 'maximum': 2097152}}},
 'TrialRegistration': {'type': 'object',
                       'additionalProperties': False,
                       'required': ['trial_id',
                                    'planned_params_sha256',
                                    'status',
                                    'registered_before_evaluation',
                                    'registration_reused',
                                    'historical_preregistration_verified',
                                    'independent_trial_count_verified'],
                       'properties': {'trial_id': {'$ref': '#/$defs/Token'},
                                      'planned_params_sha256': {'$ref': '#/$defs/Sha256'},
                                      'status': {'const': 'PLANNED'},
                                      'registered_before_evaluation': {'const': True},
                                      'registration_reused': {'type': 'boolean'},
                                      'historical_preregistration_verified': {'const': False},
                                      'independent_trial_count_verified': {'const': False}}},
 'SplitControls': {'type': 'object',
                   'additionalProperties': False,
                   'required': ['min_train',
                                'test_size',
                                'purge_seconds',
                                'ridge',
                                'calibration_fraction',
                                'min_calibration',
                                'grouping_policy',
                                'split_policy',
                                'skip_unready_folds'],
                   'properties': {'min_train': {'$ref': '#/$defs/PositiveInteger'},
                                  'test_size': {'$ref': '#/$defs/PositiveInteger'},
                                  'purge_seconds': {'type': 'number', 'minimum': 0},
                                  'ridge': {'type': 'number', 'minimum': 0},
                                  'calibration_fraction': {'type': 'number', 'minimum': 0.05, 'maximum': 0.5},
                                  'min_calibration': {'type': 'integer',
                                                      'minimum': 20,
                                                      'maximum': 2147483647},
                                  'grouping_policy': {'const': 'entry_utc_day_v1'},
                                  'split_policy': {'const': 'whole_utc_day_grouped_availability_purged'},
                                  'skip_unready_folds': {'const': True}}},
 'TrainingContract': {'type': 'object',
                      'additionalProperties': False,
                      'required': ['dataset_sha256',
                                   'training_report_sha256',
                                   'training_report_digest_basis',
                                   'trial_registration',
                                   'data_as_of_utc',
                                   'max_retained_label_available_utc',
                                   'split_controls',
                                   'source_graph',
                                   'known_writer_reader_profile_ref',
                                   'environment_verification_status'],
                      'properties': {'dataset_sha256': {'$ref': '#/$defs/Sha256'},
                                     'training_report_sha256': {'$ref': '#/$defs/Sha256'},
                                     'training_report_digest_basis': {'enum': ['original_futrend_report_without_experiment_sha256_canonical_v1','original_spot_sim_report_without_experiment_sha256_canonical_v1']},
                                     'trial_registration': {'$ref': '#/$defs/TrialRegistration'},
                                     'data_as_of_utc': {'$ref': '#/$defs/UtcText'},
                                     'max_retained_label_available_utc': {'$ref': '#/$defs/UtcText'},
                                     'split_controls': {'$ref': '#/$defs/SplitControls'},
                                     'source_graph': {'type': 'array',
                                                      'items': {'$ref': '#/$defs/SourceFile'},
                                                      'minItems': 1,
                                                      'maxItems': 512},
                                     'known_writer_reader_profile_ref': {'$ref': '#/$defs/DigestFact'},
                                     'environment_verification_status': {'const': 'unverified'}}},
 'ResearchFlags': {'type': 'object',
                   'additionalProperties': False,
                   'required': ['research_only',
                                'promotion_eligible',
                                'runtime_model_changed',
                                'account_truth_verified',
                                'source_authority_verified',
                                'original_first_ack_verified',
                                'retained_namespace_completeness_verified',
                                'full_private_io_coverage_verified',
                                'startup_continuity_verified',
                                'statistical_independence_verified',
                                'independent_holdout_verified'],
                   'properties': {'research_only': {'const': True},
                                  'promotion_eligible': {'const': False},
                                  'runtime_model_changed': {'const': False},
                                  'account_truth_verified': {'const': False},
                                  'source_authority_verified': {'const': False},
                                  'original_first_ack_verified': {'const': False},
                                  'retained_namespace_completeness_verified': {'const': False},
                                  'full_private_io_coverage_verified': {'const': False},
                                  'startup_continuity_verified': {'const': False},
                                  'statistical_independence_verified': {'const': False},
                                  'independent_holdout_verified': {'const': False}}},
 'BoundExpectancyArtifactV1': {'type': 'object',
                               'additionalProperties': False,
                               'required': ['schema_version',
                                            'kind',
                                            'scope',
                                            'feature_contract',
                                            'target_contract',
                                            'training_contract',
                                            'decision_policy',
                                            'numeric_payload',
                                            'research_flags',
                                            'payload_sha256',
                                            'scope_sha256',
                                            'contract_sha256',
                                            'artifact_sha256'],
                               'properties': {'schema_version': {'const': 1},
                                              'kind': {'const': 'bound_expectancy_artifact_v1'},
                                              'scope': {'$ref': '#/$defs/Scope'},
                                              'feature_contract': {'$ref': '#/$defs/FeatureContract'},
                                              'target_contract': {'$ref': '#/$defs/TargetContract'},
                                              'training_contract': {'$ref': '#/$defs/TrainingContract'},
                                              'decision_policy': {'$ref': '#/$defs/DecisionPolicy'},
                                              'numeric_payload': {'$ref': '#/$defs/NumericPayload'},
                                              'research_flags': {'$ref': '#/$defs/ResearchFlags'},
                                              'payload_sha256': {'$ref': '#/$defs/Sha256'},
                                              'scope_sha256': {'$ref': '#/$defs/Sha256'},
                                              'contract_sha256': {'$ref': '#/$defs/Sha256'},
                                              'artifact_sha256': {'$ref': '#/$defs/Sha256'}}},
 'ClockInterval': {'type': 'object',
                   'additionalProperties': False,
                   'required': ['status',
                                'lower_ms',
                                'upper_ms',
                                'monotonic_before_ns',
                                'monotonic_after_ns',
                                'process_nonce',
                                'clock_bound_kind',
                                'clock_loaded_manifest_sha256',
                                'reason_code'],
                   'properties': {'status': {'enum': ['known', 'unknown']},
                                  'lower_ms': {'oneOf': [{'$ref': '#/$defs/UtcMs'}, {'type': 'null'}]},
                                  'upper_ms': {'oneOf': [{'$ref': '#/$defs/UtcMs'}, {'type': 'null'}]},
                                  'monotonic_before_ns': {'oneOf': [{'$ref': '#/$defs/NonnegativeInteger'},
                                                                    {'type': 'null'}]},
                                  'monotonic_after_ns': {'oneOf': [{'$ref': '#/$defs/NonnegativeInteger'},
                                                                   {'type': 'null'}]},
                                  'process_nonce': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                  'clock_bound_kind': {'oneOf': [{'const': 'exchange_rtt_interval_v1'},
                                                                 {'type': 'null'}]},
                                  'clock_loaded_manifest_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                             {'type': 'null'}]},
                                  'reason_code': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]}}},
 'FeatureValue': {'type': 'object',
                  'additionalProperties': False,
                  'required': ['name',
                               'unit',
                               'derived_scalar',
                               'raw_status',
                               'original_raw_value',
                               'original_raw_type',
                               'original_raw_source_ref',
                               'producer_policy_ref',
                               'producer_window',
                               'producer_observation'],
                  'properties': {'name': {'$ref': '#/$defs/Name'},
                                 'unit': {'$ref': '#/$defs/Unit'},
                                 'derived_scalar': {'oneOf': [{'$ref': '#/$defs/FiniteNumber'},
                                                              {'type': 'null'}]},
                                 'raw_status': {'enum': ['known_numeric',
                                                         'known_category',
                                                         'unknown_legacy_origin',
                                                         'missing',
                                                         'invalid_type',
                                                         'invalid_nonfinite',
                                                         'stale_or_window_unknown']},
                                 'original_raw_value': {'type': ['number', 'string', 'boolean', 'null'],
                                                        'maxLength': 256},
                                 'original_raw_type': {'oneOf': [{'enum': ['number',
                                                                           'string',
                                                                           'boolean',
                                                                           'null',
                                                                           'nonfinite']},
                                                                 {'type': 'null'}]},
                                 'original_raw_source_ref': {'oneOf': [{'$ref': '#/$defs/EvidenceRef'},
                                                                       {'type': 'null'}]},
                                 'producer_policy_ref': {'$ref': '#/$defs/DigestFact'},
                                 'producer_window': {'$ref': '#/$defs/WindowFact'},
                                 'producer_observation': {'$ref': '#/$defs/ClockInterval'}}},
 'CallerScope': {'type': 'object',
                 'additionalProperties': False,
                 'required': ['bot',
                              'venue',
                              'market_type',
                              'execution_mode',
                              'account_scope',
                              'symbol',
                              'direction',
                              'consumer_policy_ref'],
                 'properties': {'bot': {'$ref': '#/$defs/Bot'},
                                'venue': {'type': 'string',
                                          'minLength': 1,
                                          'maxLength': 64,
                                          'pattern': '^[a-z0-9_-]+$'},
                                'market_type': {'enum': ['spot', 'swap']},
                                'execution_mode': {'$ref': '#/$defs/ExecutionMode'},
                                'account_scope': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                'symbol': {'$ref': '#/$defs/Token'},
                                'direction': {'$ref': '#/$defs/Direction'},
                                'consumer_policy_ref': {'$ref': '#/$defs/DigestFact'}}},
 'FeatureObservationV1': {'type': 'object',
                          'additionalProperties': False,
                          'required': ['schema_version',
                                       'kind',
                                       'entry_id',
                                       'caller_scope',
                                       'feature_schema',
                                       'feature_order',
                                       'features',
                                       'original_feature_record_ref',
                                       'retention_observation_ref',
                                       'feature_observation_sha256'],
                          'properties': {'schema_version': {'const': 1},
                                         'kind': {'const': 'original_entry_feature_observation_v1'},
                                         'entry_id': {'$ref': '#/$defs/Token'},
                                         'caller_scope': {'$ref': '#/$defs/CallerScope'},
                                         'feature_schema': {'$ref': '#/$defs/Token'},
                                         'feature_order': {'type': 'array',
                                                           'items': {'$ref': '#/$defs/Name'},
                                                           'minItems': 1,
                                                           'maxItems': 64,
                                                           'uniqueItems': True},
                                         'features': {'type': 'array',
                                                      'items': {'$ref': '#/$defs/FeatureValue'},
                                                      'minItems': 1,
                                                      'maxItems': 64},
                                         'original_feature_record_ref': {'oneOf': [{'$ref': '#/$defs/EvidenceRef'},
                                                                                   {'type': 'null'}]},
                                         'retention_observation_ref': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                                 {'type': 'null'}]},
                                         'feature_observation_sha256': {'$ref': '#/$defs/Sha256'}}},
 'ModelObservationV1': {'type': 'object',
                        'additionalProperties': False,
                        'required': ['schema_version',
                                     'kind',
                                     'observation_kind',
                                     'subject_report_sha256',
                                     'subject_payload_sha256',
                                     'subject_artifact_sha256',
                                     'subject_activation_event_sha256',
                                     'subject_scope_sha256',
                                     'subject_generation',
                                     'subject_pin_sha256',
                                     'native_effect_ref',
                                     'observed_interval',
                                     'origin_first_ack_status',
                                     'observation_sha256'],
                        'properties': {'schema_version': {'const': 1},
                                       'kind': {'const': 'native_model_observation_v1'},
                                       'observation_kind': {'enum': ['fit_complete',
                                                                     'stage_commit_ack',
                                                                     'activation_commit_ack',
                                                                     'existing_artifact_read',
                                                                     'activation_snapshot_read',
                                                                     'pin_commit_ack',
                                                                     'existing_pin_read']},
                                       'subject_report_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                           {'type': 'null'}]},
                                       'subject_payload_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                            {'type': 'null'}]},
                                       'subject_artifact_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                             {'type': 'null'}]},
                                       'subject_activation_event_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                                     {'type': 'null'}]},
                                       'subject_scope_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                          {'type': 'null'}]},
                                       'subject_generation': {'oneOf': [{'$ref': '#/$defs/PositiveInteger'},
                                                                        {'type': 'null'}]},
                                       'subject_pin_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                        {'type': 'null'}]},
                                       'native_effect_ref': {'oneOf': [{'$ref': '#/$defs/EvidenceRef'},
                                                                       {'type': 'null'}]},
                                       'observed_interval': {'$ref': '#/$defs/ClockInterval'},
                                       'origin_first_ack_status': {'enum': ['observed', 'unknown']},
                                       'observation_sha256': {'$ref': '#/$defs/Sha256'}}},
 'ModelSelection': {'type': 'object',
                    'additionalProperties': False,
                    'required': ['state',
                                 'expected_scope_sha256',
                                 'artifact_sha256',
                                 'contract_sha256',
                                 'activation_generation',
                                 'activation_event_sha256',
                                 'model_read_observation_sha256',
                                 'reason_code'],
                    'properties': {'state': {'enum': ['legacy_unbound', 'bound_snapshot', 'unavailable']},
                                   'expected_scope_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                       {'type': 'null'}]},
                                   'artifact_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                 {'type': 'null'}]},
                                   'contract_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                 {'type': 'null'}]},
                                   'activation_generation': {'oneOf': [{'$ref': '#/$defs/PositiveInteger'},
                                                                       {'type': 'null'}]},
                                   'activation_event_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                         {'type': 'null'}]},
                                   'model_read_observation_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                               {'type': 'null'}]},
                                   'reason_code': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]}}},
 'EntryDecisionContextV1': {'type': 'object',
                            'additionalProperties': False,
                            'required': ['schema_version',
                                         'kind',
                                         'entry_id',
                                         'caller_scope',
                                         'gate_mode',
                                         'integration_mode',
                                         'feature_observation_sha256',
                                         'decision_policy',
                                         'model_selection',
                                         'actual_model_decision_interval',
                                         'context_sha256'],
                            'properties': {'schema_version': {'const': 1},
                                           'kind': {'const': 'entry_model_decision_context_v1'},
                                           'entry_id': {'$ref': '#/$defs/Token'},
                                           'caller_scope': {'$ref': '#/$defs/CallerScope'},
                                           'gate_mode': {'$ref': '#/$defs/GateMode'},
                                           'integration_mode': {'enum': ['legacy_compatible',
                                                                         'bound_observe',
                                                                         'bound_required']},
                                           'feature_observation_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                                    {'type': 'null'}]},
                                           'decision_policy': {'$ref': '#/$defs/DecisionPolicy'},
                                           'model_selection': {'$ref': '#/$defs/ModelSelection'},
                                           'actual_model_decision_interval': {'$ref': '#/$defs/ClockInterval'},
                                           'context_sha256': {'$ref': '#/$defs/Sha256'}}},
 'DecisionCoreV1': {'type': 'object',
                    'additionalProperties': False,
                    'required': ['schema_version',
                                 'kind',
                                 'entry_id',
                                 'context_sha256',
                                 'allowed',
                                 'shadow_allowed',
                                 'expected_net_bps',
                                 'probability_positive',
                                 'model_version',
                                 'reason',
                                 'output_unit',
                                 'label_basis',
                                 'cost_policy',
                                 'availability_status',
                                 'reason_code',
                                 'decision_sha256'],
                    'properties': {'schema_version': {'const': 1},
                                   'kind': {'const': 'expectancy_decision_core_v1'},
                                   'entry_id': {'$ref': '#/$defs/Token'},
                                   'context_sha256': {'$ref': '#/$defs/Sha256'},
                                   'allowed': {'type': 'boolean'},
                                   'shadow_allowed': {'type': 'boolean'},
                                   'expected_net_bps': {'oneOf': [{'$ref': '#/$defs/FiniteNumber'},
                                                                  {'type': 'null'}]},
                                   'probability_positive': {'oneOf': [{'type': 'number',
                                                                       'minimum': 0,
                                                                       'maximum': 1},
                                                                      {'type': 'null'}]},
                                   'model_version': {'$ref': '#/$defs/Token'},
                                   'reason': {'$ref': '#/$defs/Reason'},
                                   'output_unit': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                   'label_basis': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                   'cost_policy': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                   'availability_status': {'enum': ['known',
                                                                    'unavailable',
                                                                    'legacy_unbound']},
                                   'reason_code': {'$ref': '#/$defs/Token'},
                                   'decision_sha256': {'$ref': '#/$defs/Sha256'}}},
 'EntryModelPinCapsuleV1': {'type': 'object',
                            'additionalProperties': False,
                            'required': ['schema_version',
                                         'kind',
                                         'entry_id',
                                         'scope_sha256',
                                         'feature_observation_sha256',
                                         'artifact_sha256',
                                         'contract_sha256',
                                         'activation_generation',
                                         'activation_event_sha256',
                                         'model_read_observation_sha256',
                                         'context_sha256',
                                         'decision_sha256',
                                         'pin_sha256'],
                            'properties': {'schema_version': {'const': 1},
                                           'kind': {'const': 'entry_model_pin_capsule_v1'},
                                           'entry_id': {'$ref': '#/$defs/Token'},
                                           'scope_sha256': {'$ref': '#/$defs/Sha256'},
                                           'feature_observation_sha256': {'$ref': '#/$defs/Sha256'},
                                           'artifact_sha256': {'$ref': '#/$defs/Sha256'},
                                           'contract_sha256': {'$ref': '#/$defs/Sha256'},
                                           'activation_generation': {'$ref': '#/$defs/PositiveInteger'},
                                           'activation_event_sha256': {'$ref': '#/$defs/Sha256'},
                                           'model_read_observation_sha256': {'$ref': '#/$defs/Sha256'},
                                           'context_sha256': {'$ref': '#/$defs/Sha256'},
                                           'decision_sha256': {'$ref': '#/$defs/Sha256'},
                                           'pin_sha256': {'$ref': '#/$defs/Sha256'}}},
 'TaggedDecisionV1': {'type': 'object',
                      'additionalProperties': False,
                      'required': ['schema_version',
                                   'kind',
                                   'allowed',
                                   'shadow_allowed',
                                   'expected_net_bps',
                                   'probability_positive',
                                   'model_version',
                                   'reason',
                                   'entry_id',
                                   'context_sha256',
                                   'decision_sha256',
                                   'artifact_sha256',
                                   'contract_sha256',
                                   'activation_generation',
                                   'activation_event_sha256',
                                   'entry_pin_sha256',
                                   'pin_persistence_observation_sha256',
                                   'output_unit',
                                   'label_basis',
                                   'cost_policy',
                                   'availability_status',
                                   'reason_code'],
                      'properties': {'schema_version': {'const': 1},
                                     'kind': {'const': 'tagged_expectancy_decision_v1'},
                                     'allowed': {'type': 'boolean'},
                                     'shadow_allowed': {'type': 'boolean'},
                                     'expected_net_bps': {'oneOf': [{'$ref': '#/$defs/FiniteNumber'},
                                                                    {'type': 'null'}]},
                                     'probability_positive': {'oneOf': [{'type': 'number',
                                                                         'minimum': 0,
                                                                         'maximum': 1},
                                                                        {'type': 'null'}]},
                                     'model_version': {'$ref': '#/$defs/Token'},
                                     'reason': {'$ref': '#/$defs/Reason'},
                                     'entry_id': {'$ref': '#/$defs/Token'},
                                     'context_sha256': {'$ref': '#/$defs/Sha256'},
                                     'decision_sha256': {'$ref': '#/$defs/Sha256'},
                                     'artifact_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                   {'type': 'null'}]},
                                     'contract_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                   {'type': 'null'}]},
                                     'activation_generation': {'oneOf': [{'$ref': '#/$defs/PositiveInteger'},
                                                                         {'type': 'null'}]},
                                     'activation_event_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                           {'type': 'null'}]},
                                     'entry_pin_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                    {'type': 'null'}]},
                                     'pin_persistence_observation_sha256': {'oneOf': [{'$ref': '#/$defs/Sha256'},
                                                                                      {'type': 'null'}]},
                                     'output_unit': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                     'label_basis': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                     'cost_policy': {'oneOf': [{'$ref': '#/$defs/Token'}, {'type': 'null'}]},
                                     'availability_status': {'enum': ['known',
                                                                      'unavailable',
                                                                      'legacy_unbound']},
                                     'reason_code': {'$ref': '#/$defs/Token'}}},
 'ArtifactCandidateResultV1': {'type': 'object',
                               'additionalProperties': False,
                               'required': ['schema_version',
                                            'kind',
                                            'state',
                                            'artifact',
                                            'unavailable_field_paths',
                                            'reason_codes',
                                            'stage_performed',
                                            'activation_performed',
                                            'runtime_model_changed'],
                               'properties': {'schema_version': {'const': 1},
                                              'kind': {'const': 'artifact_candidate_result_v1'},
                                              'state': {'enum': ['candidate',
                                                                 'incomplete_contract',
                                                                 'no_fitted_model',
                                                                 'invalid_report']},
                                              'artifact': {'oneOf': [{'$ref': '#/$defs/BoundExpectancyArtifactV1'},
                                                                     {'type': 'null'}]},
                                              'unavailable_field_paths': {'type': 'array',
                                                                          'items': {'$ref': '#/$defs/Token'},
                                                                          'minItems': 0,
                                                                          'maxItems': 256},
                                              'reason_codes': {'type': 'array',
                                                               'items': {'$ref': '#/$defs/Token'},
                                                               'minItems': 0,
                                                               'maxItems': 256},
                                              'stage_performed': {'const': False},
                                              'activation_performed': {'const': False},
                                              'runtime_model_changed': {'const': False}}}}


# Additive research DATA schemas. V1 shapes and runtime decision documents stay
# unchanged; parsing credential-domain bytes provides no native authority.
_DEFS['CredentialCaptureScopeV2'] = {
    'type': 'object', 'additionalProperties': False,
    'required': ['scope_version','bot','mode','venue','market_type','account_scope'],
    'properties': {'scope_version': {'const': 2}, 'bot': {'const': 'FUTREND'},
        'mode': {'const': 'LIVE'}, 'market_type': {'const': 'swap'},
        'venue': {'type': 'string', 'minLength': 1, 'maxLength': 32, 'pattern': '[a-z][a-z0-9_]{0,31}'},
        'account_scope': {'$ref': '#/$defs/Sha256'}}}
_DEFS['ScopeV2'] = {
    'type': 'object', 'additionalProperties': False,
    'required': list(_DEFS['CredentialCaptureScopeV2']['required']) +
        ['allowed_directions','settlement_currency','consumer_policy_ref'],
    'properties': dict(_DEFS['CredentialCaptureScopeV2']['properties'],
        allowed_directions={'type': 'array', 'minItems': 1, 'maxItems': 1,
            'items': {'const': 'LONG'}, 'uniqueItems': True},
        settlement_currency={'const': 'USDT'}, consumer_policy_ref={'$ref': '#/$defs/DigestFact'})}
_DEFS['BoundExpectancyArtifactV2'] = dict(_DEFS['BoundExpectancyArtifactV1'],
    properties=dict(_DEFS['BoundExpectancyArtifactV1']['properties'],
        schema_version={'const': 2},kind={'const': 'bound_expectancy_artifact_v2'},
        scope={'$ref': '#/$defs/ScopeV2'}))
_DEFS['ArtifactCandidateResultV2'] = dict(_DEFS['ArtifactCandidateResultV1'],
    properties=dict(_DEFS['ArtifactCandidateResultV1']['properties'],
        schema_version={'const': 2},kind={'const': 'artifact_candidate_result_v2'},
        state={'enum': list(_DEFS['ArtifactCandidateResultV1']['properties']['state']['enum'])+
            ['unavailable_native_qualification']},
        artifact={'oneOf': [{'$ref': '#/$defs/BoundExpectancyArtifactV2'}, {'type': 'null'}]}))


def normalize_original_spot_feature_observation(feature,graph,nodes,*,feature_ref,node_refs):
    """Pure canonical bytes; caller consumes its source-bound original decoder.

    This deterministic DATA projection performs no namespace, SQL or clock IO
    and grants no native provenance, cash basis or model permission.
    """
    from copy import deepcopy
    from trading.original_raw_training import original_spot_feature_domain
    from trading.original_spot_runtime_capture import validate_original_spot_observation
    from trading.spot_upstream_capture import validate_upstream_graph,public_node_link
    validate_original_spot_observation(feature);validate_upstream_graph(graph)
    domain=original_spot_feature_domain(feature['scope'])
    if(feature['kind']!='original_spot_feature_observation_v1'
            or feature['feature_schema']!=domain['feature_schema']
            or tuple(feature['feature_order'])!=domain['feature_order']
            or tuple(item['unit']for item in feature['features'])!=domain['units']):
        raise ValueError('original spot feature domain or units differ')
    by_id={node['node_id']:node for node in nodes}
    for link in graph['nodes']:
        if link['node_id']in by_id and public_node_link(by_id[link['node_id']])!=link:
            raise ValueError('original producer descriptor differs from retained body')
    def unknown(reason):return dict(status='unknown',value=None,evidence_refs=[],reason_code=reason)
    def utc(ms):
        from datetime import datetime,timezone,timedelta
        return(datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=ms)).isoformat(timespec='milliseconds').replace('+00:00','Z')
    def source_rows(node,seen=()):
        if node['node_id']in seen:raise ValueError('cyclic original source window')
        inputs=node['inputs']
        if type(inputs.get('recursive_prefix'))is list:
            period={'15m':900000,'1h':3600000,'4h':14400000}.get(inputs.get('timeframe'))
            return inputs['recursive_prefix'],period
        if type(inputs.get('actual_selected_rows'))is list:
            return inputs['actual_selected_rows'],inputs.get('interval_ms')
        rows=[];period=None
        for dep in node['dependencies']:
            parent=by_id.get(dep['node_id'])
            if parent is None:continue
            if parent['kind']=='trend_daily_source':
                candidate,step=source_rows(parent,(*seen,node['node_id']))
                if candidate:
                    if rows and rows!=candidate:raise ValueError('ambiguous original daily windows')
                    rows,period=candidate,step
        selected=inputs.get('actual_signal_closes',inputs.get('selected_closes'))
        if rows and type(selected)is list:
            if not selected or len(rows)<len(selected):raise ValueError('original producer window is short')
            rows=rows[-len(selected):]
            if [row[4]for row in rows]!=selected:raise ValueError('original producer window/closes differ')
        return rows,period
    projected=[]
    for item in feature['features']:
        deps=graph['feature_dependencies'][item['name']]
        node=by_id.get(deps[0]['node_id'])if len(deps)==1 else None
        evidence=None if node is None else node_refs.get(node['node_id'])
        clock=dict(status='unknown',lower_ms=None,upper_ms=None,monotonic_before_ns=None,
            monotonic_after_ns=None,process_nonce=None,clock_bound_kind=None,
            clock_loaded_manifest_sha256=None,reason_code='original_producer_clock_unknown')
        window=unknown('original_producer_window_unknown');policy=unknown('original_producer_policy_unknown')
        if node is not None and evidence is not None:
            before=node['interval']['before']['clock'];after=node['interval']['after']['clock']
            end=after.get('monotonic_after_ns');upper=(None if end is None or after['status']!='known'else
                after['upper_ms']+(end-after['monotonic_before_ns']+999999)//1000000)
            if(before['status']=='known'and after['status']=='known'and upper is not None
                    and before['process_nonce']==after['process_nonce']
                    and before['clock_loaded_manifest_sha256']==after['clock_loaded_manifest_sha256']):
                clock=dict(after,lower_ms=before['lower_ms'],upper_ms=upper,
                    monotonic_before_ns=before['monotonic_before_ns'],monotonic_after_ns=after['monotonic_after_ns'])
                rows,step=source_rows(node)
                start_ms,end_ms=clock['lower_ms'],clock['upper_ms'];count=None
                policy_id='original_pure_policy_measured_span_v1';timeframe=node['inputs'].get('timeframe')
                if rows:
                    if type(step)is not int or step<=0:raise ValueError('original bar interval missing')
                    if any(type(row)not in(list,tuple)or len(row)<6 or type(row[0])not in(int,float)
                            or int(row[0])!=row[0]for row in rows):raise ValueError('original window timestamps malformed')
                    start_ms,end_ms=int(rows[0][0]),int(rows[-1][0])+step;count=len(rows)
                    if end_ms>clock['upper_ms']:raise ValueError('original bar window ends after producer')
                    policy_id='original_full_consumed_prefix_v1'
                    if timeframe is None and step==86400000:timeframe='1d'
                elif node['kind']=='spot_ticker':
                    start_ms=node['inputs']['ticker_window_start_ms'];end_ms=node['inputs']['ticker_window_end_ms']
                    if type(start_ms)is not int or type(end_ms)is not int or not 0<start_ms<=end_ms<=clock['upper_ms']:
                        raise ValueError('original native ticker window unavailable')
                    policy_id='original_native_ticker_window_v1'
                window=dict(status='known',value=dict(policy_id=policy_id,
                    timeframe=timeframe,lookback_bars=count,
                    producer_window_start_utc=utc(start_ms),producer_window_end_utc=utc(end_ms),
                    settlement_interval_seconds=None),evidence_refs=[deepcopy(evidence)],reason_code=None)
                policy=dict(status='known',value=graph['policy_sha256'],evidence_refs=[deepcopy(evidence)],reason_code=None)
        raw=deepcopy(item['raw_value']);rawtype=item['raw_type'];status=item['raw_status']
        if status=='invalid_nonfinite':raw=None;rawtype='nonfinite'
        elif rawtype not in('number','string','boolean','null'):raw=None;rawtype='null';status='invalid_type'
        if(status not in('known_numeric','known_category','missing','invalid_type','invalid_nonfinite')
                or policy['status']!='known'or not item['policy_known']):status='stale_or_window_unknown'
        projected.append(dict(name=item['name'],unit=item['unit'],derived_scalar=item['derived_scalar'],
            raw_status=status,original_raw_value=raw,original_raw_type=rawtype,
            original_raw_source_ref=deepcopy(evidence),producer_policy_ref=policy,
            producer_window=window,producer_observation=clock))
    scope=feature['scope']
    value=dict(schema_version=1,kind='original_entry_feature_observation_v1',entry_id=feature['entry_id'],
        caller_scope=dict(bot=scope['bot'],venue=scope['venue'],market_type=scope['market_type'],
            execution_mode=scope['mode'],account_scope=scope['account_scope'],symbol=feature['symbol'],
            direction=feature['direction'],consumer_policy_ref=unknown('consumer_profile_not_yet_bound')),
        feature_schema=feature['feature_schema'],feature_order=list(feature['feature_order']),features=projected,
        original_feature_record_ref=deepcopy(feature_ref),retention_observation_ref=feature_ref['witness_sha256'],
        feature_observation_sha256='0'*64)
    value['feature_observation_sha256']=hashlib.sha256(canonical_digest_preimages(value)['feature_observation_sha256']).hexdigest()
    return _canonical(value)
