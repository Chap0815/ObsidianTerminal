"""Closed schema3 codec. Validation of bytes never issues native authority."""
from trading.original_persistence_receipts import canonical, digest, MAX_FACT_BYTES

FALSE_FLAGS = dict(source_authority_verified=False, account_truth_verified=False,
                   serving_authorized=False)
_JOURNAL_FLAGS = dict(account_truth_verified=False, source_authority_verified=False,
    owner_write_verified=False, original_caller_qualified=False, serving_authorized=False)
_GENERATION = {'generation_id', 'registration_ref', 'registry_namespace_sha256'}
_SCOPE = {'bot', 'mode', 'venue', 'market_type', 'account_scope'}


def _shape(value, keys):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(value) is not dict or set(value) != set(keys):
        raise ValueError('closed native finance receipt shape required')


def _integer(value, *, positive=False):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if type(value) is not int or not (1 if positive else 0) <= value < 2**63:
        raise ValueError('bounded native finance integer required')


def _text(value, maximum=160, *, nullable=False):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if nullable and value is None:
        return
    if (type(value) is not str or not 0 < len(value) <= maximum
            or value != value.strip() or any(ord(c) < 32 or ord(c) == 127 for c in value)):
        raise ValueError('bounded native finance text required')


def _hex(value, size=64):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    if (type(value) is not str or len(value) != size
            or (value.strip('0123456789abcdef') if type(size) is int
                else any(c not in '0123456789abcdef' for c in value))):
        raise ValueError('canonical native finance digest required')


def _equal(left, right):
    if canonical(left) != canonical(right):
        raise ValueError('native finance receipt subjects differ')


def _generation(value):
    _hex(value['generation_id'], 32)
    _hex(value['registration_ref'])
    _hex(value['registry_namespace_sha256'])


def validate_native_file_identity(value):
    _shape(value, ('volume_id', 'file_id', 'path_sha256', 'namespace_sha256'))
    for key in ('volume_id', 'file_id'):
        item = value[key]
        if (type(item) is not str or not 0 < len(item) <= 64
                or not item.isascii() or not item.isdecimal() or str(int(item)) != item):
            raise ValueError('native file identity required')
    _hex(value['path_sha256']); _hex(value['namespace_sha256'])
    return value


def _scope(value, *, native=False):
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
        validate_credential_capture_scope(value, native=native)
        return
    _shape(value, _SCOPE | ({'symbol', 'entry_id', 'direction'} if native else set()))
    if value['bot'] not in ('SPOT', 'TREND', 'FUTREND', 'FUTURES', 'CROSS') or value['mode'] not in ('LIVE', 'SIM'):
        raise ValueError('native bot/mode required')
    _text(value['venue'], 32, nullable=native)
    if value['venue'] is not None and value['venue'] != value['venue'].lower():
        raise ValueError('canonical native venue required')
    if value['market_type'] not in (('spot', 'swap', None) if native else ('spot', 'swap')):
        raise ValueError('native market type required')
    _text(value['account_scope'], nullable=True)
    if native:
        _text(value['symbol'], 64); _text(value['entry_id'], 64, nullable=True)
        if value['direction'] not in ('LONG', 'SHORT', None):
            raise ValueError('native direction required')


def _clock(value):
    fields = {'status', 'lower_ms', 'upper_ms', 'monotonic_before_ns', 'monotonic_after_ns',
              'process_nonce', 'clock_bound_kind', 'clock_loaded_manifest_sha256', 'reason_code'}
    _shape(value, fields)
    if value['status'] == 'unknown':
        if any(value[key] is not None for key in fields - {'status', 'reason_code'}):
            raise ValueError('unknown native clock must remain unknown')
        _text(value['reason_code'])
    elif value['status'] == 'known':
        for key in ('lower_ms', 'upper_ms'):
            _integer(value[key], positive=True)
        for key in ('monotonic_before_ns', 'monotonic_after_ns'):
            _integer(value[key])
        if (value['lower_ms'] > value['upper_ms']
                or value['monotonic_before_ns'] > value['monotonic_after_ns']
                or value['clock_bound_kind'] != 'exchange_rtt_interval_v1' or value['reason_code'] is not None):
            raise ValueError('invalid native clock interval')
        _hex(value['process_nonce'], 32); _hex(value['clock_loaded_manifest_sha256'])
    else:
        raise ValueError('native clock status required')


def _read_observation(value, *, subject=None, kind='finance_native_read'):
    _shape(value, ('kind', 'subject_sha256', 'monotonic_before_ns', 'monotonic_after_ns',
                   'capture_before', 'capture_after', 'first_commit_ack'))
    if value['kind'] != kind or value['first_commit_ack'] is not False:
        raise ValueError('a later finance read is not an original commit ACK')
    _hex(value['subject_sha256'])
    if subject is not None:
        _equal(value['subject_sha256'], digest(subject))
    _integer(value['monotonic_before_ns']); _integer(value['monotonic_after_ns'])
    if value['monotonic_before_ns'] > value['monotonic_after_ns']:
        raise ValueError('native read interval reversed')
    _clock(value['capture_before']); _clock(value['capture_after'])
    # capture_after is sampled after the SQL/read boundary. Its own sample
    # interval is retained; it is not asserted to fit before that boundary.


def _registration(value):
    _shape(value, _GENERATION | {'kind', 'schema_version', 'database_identity',
        'registry_identity', 'native_read_observation', 'verification_flags'})
    if value['kind'] != 'native_finance_journal_registration_v1' or type(value['schema_version']) is not int or value['schema_version'] != 1:
        raise ValueError('native generation registration required')
    _generation(value)
    validate_native_file_identity(value['database_identity'])
    validate_native_file_identity(value['registry_identity'])
    _equal(value['verification_flags'], _JOURNAL_FLAGS)
    _read_observation(value['native_read_observation'],
        subject={key: value[key] for key in _GENERATION}, kind='finance_registration_read')


def _owner(value, registration, scope, values):
    if type(value) is dict and value.get('kind') in ('native_cross_owner_checkpoint_v1','native_cross_owner_checkpoint_v2'):
        from trading.native_cross_owner_checkpoint import validate_native_cross_owner_checkpoint
        return validate_native_cross_owner_checkpoint(value,registration=registration,scope=scope,values=values)
    if type(value) is dict and value.get('kind')=='native_futures_owner_checkpoint_v1':
        from trading.native_futures_owner_checkpoint import validate_native_futures_owner_checkpoint
        return validate_native_futures_owner_checkpoint(value,registration=registration,scope=scope,values=values)
    if type(value) is dict and value.get('kind') in ('native_spot_owner_checkpoint_v1','native_spot_owner_checkpoint_v2'):
        from trading.native_spot_owner_checkpoint import validate_native_spot_owner_checkpoint
        return validate_native_spot_owner_checkpoint(value,registration=registration,scope=scope,values=values)
    _shape(value, ('schema_version', 'kind', 'scope', 'entry_id', 'symbol', 'direction',
        'generation_id', 'journal_registration_ref', 'database_identity', 'claim', 'intent',
        'claim_policy_loaded_sha256', 'observation', 'verification_flags', 'owner_checkpoint_sha256'))
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != 'native_finance_owner_checkpoint_v1':
        raise ValueError('native current owner read required')
    _scope(value['scope'])
    _equal(value['scope'], {key: scope[key] for key in _SCOPE})
    for key in ('entry_id', 'symbol', 'direction'):
        _equal(value[key], scope[key])
    _equal(value['generation_id'], registration['generation_id'])
    _equal(value['journal_registration_ref'], registration['registration_ref'])
    _equal(value['database_identity'], registration['database_identity'])
    _hex(value['claim_policy_loaded_sha256'])
    _shape(value['claim'], ('bot_name', 'symbol', 'position_type', 'state', 'entry_id', 'extra_json_sha256'))
    _shape(value['intent'], ('intent_id', 'bot_name', 'mode', 'symbol', 'direction',
                           'client_order_id', 'exchange_order_id', 'status', 'created_at', 'updated_at'))
    claim, intent = value['claim'], value['intent']
    if (claim['bot_name'] != scope['bot'] or claim['symbol'] != scope['symbol']
            or claim['entry_id'] != scope['entry_id'] or intent['intent_id'] != scope['entry_id']
            or intent['bot_name'] != scope['bot'] or intent['mode'] != scope['mode']
            or intent['direction'] != scope['direction']):
        raise ValueError('native claim/intent subject mismatch')
    from core.database import _base_symbol, _trade_timestamp_db
    if _base_symbol(intent['symbol']) != scope['symbol']:
        raise ValueError('native intent market mismatch')
    for key in ('created_at', 'updated_at'):
        _equal(_trade_timestamp_db(intent[key], key)[0], intent[key])
    for key in ('client_order_id', 'status'):
        _text(intent[key])
    _text(intent['exchange_order_id'], nullable=True)
    _text(claim['position_type'], 32); _text(claim['state'], 32); _hex(claim['extra_json_sha256'])
    flags = dict(current_claim_read_verified=True, source_authority_verified=False,
        account_truth_verified=False, original_caller_link_verified=False,
        original_first_ack_verified=False, original_owner_write_verified=False,
        cash_label_qualified=False, serving_authorized=False)
    _equal(value['verification_flags'], flags)
    observed = value['observation']
    _shape(observed, ('monotonic_before_ns', 'monotonic_after_ns', 'clock', 'first_ack_verified', 'snapshot_kind'))
    _integer(observed['monotonic_before_ns']); _integer(observed['monotonic_after_ns'])
    if (observed['monotonic_before_ns'] > observed['monotonic_after_ns']
            or observed['first_ack_verified'] is not False
            or observed['snapshot_kind'] != 'original_save_trade_db_transaction'):
        raise ValueError('owner observation must be the original transaction read')
    _clock(observed['clock'])
    _equal(value['owner_checkpoint_sha256'], digest({key: item for key, item in value.items() if key != 'owner_checkpoint_sha256'}))


def validate_native_finance_observation(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _shape(value, ('kind', 'schema_version', 'generation_registration', 'actual_params',
        'native_scope', 'owner_checkpoint', 'frame_manifest_sha256', 'request_frame_id', 'commit_result'))
    if type(value['schema_version']) is not int or value['schema_version'] != 1 or value['kind'] != 'native_finance_commit_observation_v1':
        raise ValueError('native commit observation required')
    from trading.native_finance_journal import _params
    if type(value['actual_params']) is not list:
        raise ValueError('exact native finance operand array required')
    values = _params(tuple(value['actual_params']))
    registration, scope = value['generation_registration'], value['native_scope']
    _registration(registration); _scope(scope, native=True)
    _hex(value['frame_manifest_sha256']); _hex(value['request_frame_id'], 32)
    if (scope['bot'] != values['bot_name'].removesuffix(' (SIM)')
            or scope['mode'] != ('SIM' if values['is_sim'] == 1 else 'LIVE')
            or values['is_sim'] not in (0, 1) or values['is_futures'] not in (0, 1)
            or scope['symbol'] != values['symbol'] or scope['entry_id'] != values['entry_id']):
        raise ValueError('native scope differs from actual SQL operands')
    if scope['market_type'] is not None and (scope['market_type'] == 'swap') != bool(values['is_futures']):
        raise ValueError('native market differs from actual SQL operands')
    if values['position_type'] in ('LONG', 'SHORT') and scope['direction'] is not None and scope['direction'] != values['position_type']:
        raise ValueError('native direction differs from actual SQL operands')
    owner = value['owner_checkpoint']
    if owner is None:
        if any(scope[key] is not None for key in ('venue', 'market_type', 'account_scope', 'direction')):
            raise ValueError('unknown native owner scope cannot be filled from a declaration')
    else:
        _owner(owner, registration, scope, values)
    result = value['commit_result']
    _shape(result, ('state', 'data', 'observation', 'owner_retained', 'commit_status', 'commit_ack_observation'))
    if result['state'] != 'ok' or result['owner_retained'] is not False or result['commit_status'] != 'not_attempted':
        raise ValueError('closed original commit/readback required')
    data = result['data']
    _shape(data, ('generation_id', 'trade_id', 'request_sha256', 'actual_params_sha256',
                  'scope', 'owner_checkpoint_sha256', 'verification_flags'))
    _equal(data['generation_id'], registration['generation_id']); _integer(data['trade_id'], positive=True)
    _equal(data['scope'], scope); _equal(data['verification_flags'], _JOURNAL_FLAGS)
    _equal(data['actual_params_sha256'], digest(value['actual_params']))
    _equal(data['request_sha256'], digest(dict(generation_id=registration['generation_id'], actual_params=value['actual_params'])))
    _equal(data['owner_checkpoint_sha256'], None if owner is None else owner['owner_checkpoint_sha256'])
    subject = {key: data[key] for key in ('generation_id', 'trade_id', 'request_sha256')}
    ack = result['commit_ack_observation']
    _shape(ack, set(subject) | {'kind', 'subject_sha256', 'monotonic_before_ns',
        'monotonic_after_ns', 'monotonic_sampled_ns', 'capture_before', 'capture_after', 'first_ack_verified'})
    if ack['kind'] != 'native_finance_original_commit_ack_v1' or ack['first_ack_verified'] is not True:
        raise ValueError('original sampled commit return required')
    _equal({key: ack[key] for key in subject}, subject); _equal(ack['subject_sha256'], digest(subject))
    for key in ('monotonic_before_ns', 'monotonic_after_ns', 'monotonic_sampled_ns'):
        _integer(ack[key])
    if not ack['monotonic_before_ns'] <= ack['monotonic_after_ns'] <= ack['monotonic_sampled_ns']:
        raise ValueError('original commit sample interval reversed')
    for key in ('capture_before', 'capture_after'):
        _clock(ack[key])
        if ack[key]['status'] == 'known' and not (ack['monotonic_before_ns'] <= ack[key]['monotonic_before_ns'] <= ack[key]['monotonic_after_ns'] <= ack['monotonic_sampled_ns']):
            raise ValueError('original commit clock sample outside complete interval')
    _read_observation(result['observation'], subject={key: item for key, item in data.items() if key != 'verification_flags'})
    if ack['monotonic_sampled_ns'] > result['observation']['monotonic_before_ns']:
        raise ValueError('readback cannot precede original commit return sample')
    if len(canonical(value)) > MAX_FACT_BYTES:
        raise ValueError('native commit observation exceeds its budget')
    return value


def validate_native_finance_receipt_record(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _shape(value, ('schema_version', 'kind', 'record_id', 'operation_id', 'invocation_id',
        'request_sha256', 'source_policy_sha256', 'scope', 'generation', 'producer_id',
        'request_binding', 'observation', 'observation_sha256', 'verification_flags'))
    credential = value['kind'] == 'native_finance_commit_receipt_v2'
    if credential:
        if type(value['schema_version']) is not int or value['schema_version'] != 4:
            raise ValueError('explicit native credential receipt4 required')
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
        validate_credential_capture_scope(value['scope'])
    else:
        if type(value['schema_version']) is not int or value['schema_version'] != 3 or value['kind'] != 'native_finance_commit_receipt_v1':
            raise ValueError('closed native finance receipt schema3 required')
        if type(value['scope']) is dict and 'scope_version' in value['scope']:
            raise ValueError('legacy receipt3 cannot reinterpret credential scope2')
    _hex(value['record_id'], 32)
    for key in ('operation_id', 'invocation_id', 'producer_id'):
        _text(value[key])
    _text(value['generation'], nullable=True)
    _hex(value['request_sha256']); _hex(value['source_policy_sha256']); _scope(value['scope'])
    _equal(value['verification_flags'], FALSE_FLAGS)
    observation = validate_native_finance_observation(value['observation'])
    _equal(value['observation_sha256'], digest(observation))
    binding = value['request_binding']
    _shape(binding, _GENERATION | {'kind', 'request_frame_id', 'actual_params_sha256',
        'frame_loaded_manifest_sha256', 'process_id', 'thread_id', 'verification_flags'})
    if binding['kind'] != 'native_finance_request_frame_v1':
        raise ValueError('original preINSERT request binding required')
    _generation(binding); _integer(binding['process_id'], positive=True); _integer(binding['thread_id'], positive=True)
    for key in _GENERATION:
        _equal(binding[key], observation['generation_registration'][key])
    _equal(binding['request_frame_id'], observation['request_frame_id'])
    _equal(binding['actual_params_sha256'], digest(observation['actual_params']))
    _equal(binding['frame_loaded_manifest_sha256'], observation['frame_manifest_sha256'])
    _equal(binding['verification_flags'], _JOURNAL_FLAGS)
    scope = observation['native_scope']
    if ('scope_version' in scope) is not credential:
        raise ValueError('native observation and persisted receipt versions differ')
    for key in _SCOPE | ({'scope_version'} if credential else set()):
        if scope[key] is not None:
            _equal(scope[key], value['scope'][key])
    if value['generation'] is not None:
        _equal(value['generation'], scope['entry_id'])
    if len(canonical(value)) > MAX_FACT_BYTES:
        raise ValueError('native receipt exceeds its byte budget')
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
