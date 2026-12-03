"""Closed supplemental feature evidence, linked to an unchanged native schema7.

Content validation and retained links supply no source/account authority. The
capture timestamp observes this new record, not an earlier producer operation.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from trading.expectancy_contract_codec import decode_original_feature_observation
from trading.original_persistence_receipts import CLOCK_KIND, canonical, digest, _token

KIND = 'original_feature_observation_record_v1'
FEATURE_ORDER = ('score', 'spread_bps', 'funding_rate_pct', 'trend_votes', 'realized_vol')
FEATURE_UNITS = ('quality_score_points_0_100', 'price_spread_bps_of_mid',
                 'percentage_points', 'count', 'simple_bar_return_std_ratio')
FLAGS = frozenset(('full_private_io_coverage_verified', 'source_authority_verified',
                  'account_truth_verified', 'original_first_ack_verified', 'promotion_eligible'))
FIELDS = frozenset(('schema_version', 'kind', 'record_id', 'producer_id', 'process_id',
    'scope', 'invocation_id', 'invocation_sha256', 'schema7_link', 'observation',
    'captured_observation', 'producer_evidence')) | FLAGS


def _shape(value, fields, label):
    if type(value) is not dict or set(value) != set(fields):
        raise ValueError('invalid feature evidence ' + label)


def _hex(value):
    return type(value) is str and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _positive(value):
    return type(value) is int and 0 < value < 2**63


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
    _shape(value, ('bot', 'venue', 'market_type', 'mode', 'account_scope'), 'scope')
    if value['bot'] != 'FUTREND' or value['market_type'] != 'swap' or value['mode'] not in ('LIVE', 'SIM'):
        raise ValueError('unsupported original feature scope')
    _token(value['venue']); _token(value['account_scope'], nullable=True)
    if value['venue'] != value['venue'].lower():
        raise ValueError('noncanonical original feature venue')


def validate_original_feature_observation_record(value):
    """Validate a detached primitive envelope, not its own future persistence."""
    _shape(value, FIELDS, 'record')
    # Use the existing total native fact budget before traversing nested input.
    raw = canonical(value)
    value = json.loads(raw)
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != KIND:
        raise ValueError('unsupported feature evidence version')
    if any(value[name] is not False for name in FLAGS):
        raise ValueError('feature evidence cannot grant authority')
    for name in ('record_id', 'producer_id', 'process_id', 'invocation_id'):
        _token(value[name])
    if not _hex(value['invocation_sha256']):
        raise ValueError('invalid feature invocation digest')
    _scope(value['scope'])
    link = value['schema7_link']
    _shape(link, ('request_event_id', 'request_sha256', 'record_sha256', 'ordinal'), 'schema7 link')
    _token(link['request_event_id'])
    if (not _hex(link['request_sha256']) or not _hex(link['record_sha256'])
            or not _positive(link['ordinal']) or link['request_event_id'] == value['record_id']):
        raise ValueError('invalid or circular original feature link')
    captured = value['captured_observation']
    _shape(captured, ('monotonic_ns', 'upper_ms', 'clock_bound_kind'), 'capture clock')
    if captured['monotonic_ns'] is not None and (
            type(captured['monotonic_ns']) is not int or captured['monotonic_ns'] < 0):
        raise ValueError('invalid feature capture monotonic observation')
    if captured['upper_ms'] is None:
        if captured['clock_bound_kind'] is not None:
            raise ValueError('unknown capture time cannot claim an interval')
    elif not _positive(captured['upper_ms']) or captured['clock_bound_kind'] != CLOCK_KIND:
        raise ValueError('invalid feature capture time')
    parsed = decode_original_feature_observation(canonical(value['observation']))
    observed = parsed.to_native()
    if (observed['feature_schema'] != 'original_futrend_preentry_v1'
            or observed['feature_order'] != list(FEATURE_ORDER)
            or [(item['name'],item['unit']) for item in observed['features']] != list(zip(FEATURE_ORDER,FEATURE_UNITS))):
        raise ValueError('original feature vector policy mismatch')
    caller, scope = observed['caller_scope'], value['scope']
    for target, origin in (('bot','bot'),('venue','venue'),('market_type','market_type'),
                           ('execution_mode','mode'),('account_scope','account_scope')):
        if caller[target] != scope[origin]:
            raise ValueError('feature observation scope mismatch')
    if caller['direction'] != 'LONG':
        raise ValueError('original feature producer is LONG only')
    reference = observed['original_feature_record_ref']
    expected = dict(kind='original_native_record', id=link['request_event_id'],
        sha256=link['record_sha256'], witness_sha256=None, namespace_identity_ref_sha256=None)
    if reference != expected or observed['retention_observation_ref'] is not None:
        raise ValueError('feature observation must reference its actual original record without a future witness')
    # The bounded producer projects only the actual operands and policy roles;
    # its per-kind validator is shared with the native serializer. The reader
    # resolves the retained schema7/Schema4 links independently afterwards.
    from trading.original_feature_observation import validate_producer_evidence
    validate_producer_evidence(value['producer_evidence'], observation=observed)
    _validate_feature_evidence_links(observed, value['producer_evidence'])
    return value


def _validate_feature_evidence_links(observed, evidence):
    by_digest = {item['evidence_sha256']: item for item in evidence}
    sources = dict(score=('native_entry_quality','score'), spread_bps=('native_spread','spread_pct'),
        funding_rate_pct=('native_funding','funding_rate_pct'),
        trend_votes=('native_trend_signal','votes'), realized_vol=('native_trend_signal','vol'))
    for item in observed['features']:
        reference = item['original_raw_source_ref']
        if reference is None:
            continue
        source = by_digest.get(reference['sha256'])
        kind, field = sources[item['name']]
        if (source is None or source['kind'] != kind
                or reference != dict(kind='original_native_record', id=source['evidence_id'],
                    sha256=source['evidence_sha256'], witness_sha256=None, namespace_identity_ref_sha256=None)):
            raise ValueError('feature raw reference differs from its actual producer evidence')
        expected = source['outputs'][field]
        if item['name'] == 'spread_bps' and expected is not None:
            if type(expected) not in (int,float):
                raise ValueError('feature spread output is not numeric')
            expected *= 100.
        if item['derived_scalar'] != expected:
            raise ValueError('feature scalar differs from actual native producer result')
        raw = source['inputs']['funding_raw'] if item['name'] == 'funding_rate_pct' else source['outputs'][field]
        # Unsupported/nonfinite leaf representations never become numeric raw
        # values merely because the legacy calculation returned a fallback 0.
        if type(raw) is dict:
            if item['original_raw_value'] is not None or item['raw_status'] == 'known_numeric':
                raise ValueError('feature unsupported raw type cannot claim numeric knownness')
            if raw == {'nonfinite':True} and item['original_raw_type'] != 'nonfinite':
                raise ValueError('feature nonfinite origin was lost')
        elif (canonical(item['original_raw_value']) != canonical(raw)):
            raise ValueError('feature raw value differs from original native operand')
        if item['producer_observation'] != source['observed_interval']:
            raise ValueError('feature producer clock differs from native evidence')
        policy = item['producer_policy_ref']
        if (policy['status'] != 'known' or policy['value'] != source['source_loaded_sha256']
                or policy['evidence_refs'] != [reference]):
            raise ValueError('feature producer policy differs from actual native evidence')
        window = item['producer_window']
        if window['status'] == 'known' and window['evidence_refs'] != [reference]:
            raise ValueError('feature window references another producer')
        if window['status'] == 'known':
            _validate_window(item, source, evidence)


def _utc_ms(value):
    return (datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=value)).isoformat(
        timespec='milliseconds').replace('+00:00','Z')


def _validate_window(item, source, evidence):
    clock = source['observed_interval']
    if clock['status'] != 'known':
        raise ValueError('known feature window lacks original producer time')
    expected = dict(policy_id='native_'+item['name']+'_used_inputs_v1', timeframe=None,
        lookback_bars=None, producer_window_start_utc=_utc_ms(clock['lower_ms']),
        producer_window_end_utc=_utc_ms(clock['upper_ms']), settlement_interval_seconds=None)
    if item['name'] in ('trend_votes','realized_vol'):
        bars = next((entry for entry in evidence if entry['kind'] == 'native_closed_bars'), None)
        if (bars is None or source['inputs']['bars_evidence_sha256'] != bars['evidence_sha256']
                or source['inputs']['closes'] != bars['outputs']['closes']):
            raise ValueError('feature window is not bound to its actual closed bars')
        count = (max(source['inputs']['trend_params'][key] for key in
            ('sma_fast','sma_slow','cross_fast','cross_slow')) if item['name']=='trend_votes'
            else source['inputs']['vol_lookback']+1)
        rows = bars['inputs']['rows'][:len(bars['outputs']['closes'])]
        if type(count) is not int or count <= 0 or len(rows) < count:
            raise ValueError('feature window does not cover original policy lookback')
        start = float(rows[-count][0])
        end = float(rows[-1][0])+bars['inputs']['interval_ms']
        if not start.is_integer() or not end.is_integer() or end > clock['upper_ms']:
            raise ValueError('feature window time differs from actual used bars')
        expected.update(timeframe=bars['inputs']['timeframe'],lookback_bars=count,
            producer_window_start_utc=_utc_ms(int(start)),producer_window_end_utc=_utc_ms(int(end)))
    if item['producer_window']['value'] != expected:
        raise ValueError('feature window differs from original measured policy inputs')


def validate_feature_schema7_link(value, request, request_record_sha256):
    """Check an actual loaded schema7 record, never a reconstructed substitute."""
    from trading.original_service_port_contract import ENTRY_FEATURE_KIND, ENTRY_FEATURE_SERVICE
    if (request.get('kind') != ENTRY_FEATURE_KIND or request.get('schema_version') != 7
            or request.get('phase') != 'request'
            or request['request']['service'] != ENTRY_FEATURE_SERVICE):
        raise ValueError('feature supplement requires an original schema7 request')
    link = value['schema7_link']
    if (link != dict(request_event_id=request['record_id'], request_sha256=request['request']['sha256'],
                     record_sha256=request_record_sha256, ordinal=request['request']['ordinal'])
            or any(value[name] != request[name] for name in
                   ('producer_id','process_id','scope','invocation_id','invocation_sha256'))):
        raise ValueError('feature supplement is bound to another native request')
    observed = value['observation']
    if (observed['entry_id'] != request['request']['state_generation']
            or observed['caller_scope']['symbol'] != request['request']['kwargs']['venue_symbol']):
        raise ValueError('feature supplement entry or symbol differs')
    vector = request['request']['kwargs']['features']
    for item in observed['features']:
        native = vector[item['name']]
        if type(native) is bool or native != item['derived_scalar']:
            raise ValueError('feature supplement changes original derived vector')
    return value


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
