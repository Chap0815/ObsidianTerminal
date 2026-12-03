"""Closed owner-write schema3 data contracts. No parser issues capabilities."""
import math

from trading.original_persistence_receipts import canonical,digest
from trading.native_finance_receipt_contract import (
    FALSE_FLAGS,_shape,_equal,_integer,_text,_hex,_scope,_registration,_clock,_read_observation,
)

_OWNER_FALSE=dict(account_truth_verified=False,source_authority_verified=False,
    entry_fill_verified=False,serving_authorized=False,original_owner_write_verified=False)
_CLAIM_COLUMNS=('bot_name','symbol','buy_price','buy_time','amount','invested_usdt',
    'position_type','leverage','state','extra_json','opened_at')
_RESERVATION_COLUMNS=('reservation_id','intent_id','bot_name','symbol','notional_usdt',
    'mode','status','created_at','expires_at')


def _number(value,*,minimum=0,expected=None):
    if type(value) not in (int,float) or not math.isfinite(value) or value<minimum:
        raise ValueError('finite native owner numeric operand required')
    if expected is not None and value!=expected:raise ValueError('native owner effect differs from SQL literal')


def _timestamp(value):
    from core.database import _trade_timestamp_db
    _equal(_trade_timestamp_db(value,'owner write timestamp')[0],value)


def _claim_extra(raw,opened_at):
    from core.database import _strict_claim_extra_object
    if type(raw) is not str or not 0<len(raw.encode('utf8'))<=8192:
        raise ValueError('bounded original claim metadata required')
    extra=_strict_claim_extra_object(raw)
    required={'entry_id','entry_claim_opened_at','entry_intended_notional'}
    optional={'entry_contract_size','entry_oversize_notional_ceiling','portfolio_reservation_ceiling_usdt'}
    if type(extra) is not dict or not required<=set(extra) or set(extra)-required-optional:
        raise ValueError('closed original claim metadata required')
    _text(extra['entry_id'],64);_timestamp(extra['entry_claim_opened_at'])
    _equal(extra['entry_claim_opened_at'],opened_at)
    _number(extra['entry_intended_notional'])
    if extra['entry_intended_notional']<=0:raise ValueError('positive original intended notional required')
    for key in optional&set(extra):
        _number(extra[key])
        if key!='portfolio_reservation_ceiling_usdt' and extra[key]<=0:
            raise ValueError('positive original claim sizing metadata required')
    return extra


def _claim_params(value):
    if type(value) is not list or len(value)!=9:raise ValueError('exact native claim nine operands required')
    for index,item in enumerate(value):
        if index!=4:_text(item,256)
    if value[0] not in ('SPOT','TREND','FUTREND','FUTURES','CROSS') or value[2] not in ('SPOT','FUTURES','LONG','SHORT') or value[3]!='CLAIMING':
        raise ValueError('native LIVE claiming operands required')
    from core.database import _base_symbol,_literal_symbol_match_params
    _equal(_base_symbol(value[1]),value[1])
    _equal(list(_literal_symbol_match_params(value[1])),value[6:])
    _timestamp(value[5])
    extra=_claim_extra(value[4],value[5])
    if value[2]=='FUTURES' and 'portfolio_reservation_ceiling_usdt' in extra:
        raise ValueError('original generic futures claim cannot declare reservation ceiling')
    return extra['entry_id']


def validate_native_owner_write_observation(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _shape(value,('kind','schema_version','request_frame_id','generation_registration','native_scope',
        'actual_claim_params','actual_reservation_params','claim_request_sha256','reservation_request_sha256',
        'claim_effect','reservation_effect','frame_manifest_sha256','caller_manifest_sha256',
        'commit_ack_observation','read_observation','verification_flags'))
    if value['kind']!='native_owner_write_observation_v1' or type(value['schema_version']) is not int or value['schema_version']!=1:
        raise ValueError('closed original owner-write observation required')
    _hex(value['request_frame_id'],32);_registration(value['generation_registration'])
    for key in ('frame_manifest_sha256','caller_manifest_sha256'):_hex(value[key])
    _equal(value['verification_flags'],dict(_OWNER_FALSE,original_owner_write_verified=True))
    claim=value['actual_claim_params'];entry_id=_claim_params(claim)
    scope=value['native_scope'];_scope(scope,native=True)
    from core.database import _base_symbol
    if (scope['mode']!='LIVE' or scope['bot']!=claim[0] or _base_symbol(scope['symbol'])!=claim[1]
            or scope['entry_id']!=entry_id):
        raise ValueError('owner scope and exact native claim operands differ')
    if scope['market_type'] is not None and (scope['market_type']=='spot')!=(claim[2]=='SPOT'):
        raise ValueError('owner native market differs from claim type')
    if scope['direction'] is not None and ((claim[2] in ('LONG','SHORT') and scope['direction']!=claim[2])
            or claim[2]=='SPOT' and scope['direction']!='LONG'):
        raise ValueError('owner direction differs from native claim type')
    reservation=value['actual_reservation_params']
    if type(reservation) is not list or len(reservation)!=8:raise ValueError('exact native reservation eight operands required')
    _equal(reservation[:4],['res:'+entry_id,entry_id,claim[0],claim[1]])
    _number(reservation[4]);_equal(reservation[5],'LIVE')
    _number(_claim_extra(claim[4],claim[5])['entry_intended_notional'],expected=reservation[4])
    _timestamp(reservation[6]);_timestamp(reservation[7]);_equal(reservation[6],claim[5])
    if reservation[7]<reservation[6]:raise ValueError('native reservation expiration reversed')
    effect=value['claim_effect'];_shape(effect,_CLAIM_COLUMNS)
    for key,actual in (('bot_name',claim[0]),('symbol',claim[1]),('buy_time',''),('position_type',claim[2]),
            ('state','CLAIMING'),('extra_json',claim[4]),('opened_at',claim[5])):_equal(effect[key],actual)
    for key in ('buy_price','amount','invested_usdt'):_number(effect[key],expected=0)
    _number(effect['leverage'],expected=1)
    target=value['reservation_effect'];_shape(target,_RESERVATION_COLUMNS)
    expected=dict(zip(_RESERVATION_COLUMNS,(*reservation[:6],'ACTIVE',*reservation[6:])))
    for key in _RESERVATION_COLUMNS:
        if key=='notional_usdt':_number(target[key],expected=reservation[4])
        else:_equal(target[key],expected[key])
    frame_id=value['request_frame_id'];generation=value['generation_registration']['generation_id']
    _equal(value['claim_request_sha256'],digest(dict(request_frame_id=frame_id,actual_params=claim,native_scope=scope)))
    _equal(value['reservation_request_sha256'],digest(dict(request_frame_id=frame_id,actual_params=reservation)))
    subject=dict(request_frame_id=frame_id,generation_id=generation,
        claim_request_sha256=value['claim_request_sha256'],reservation_request_sha256=value['reservation_request_sha256'])
    ack=value['commit_ack_observation']
    _shape(ack,set(subject)|{'kind','monotonic_before_ns','monotonic_after_ns','monotonic_sampled_ns',
        'capture_before','capture_after','first_ack_verified'})
    if ack['kind']!='native_original_owner_commit_ack_v1' or ack['first_ack_verified'] is not True:
        raise ValueError('original owner COMMIT return sample required')
    _equal({key:ack[key] for key in subject},subject)
    for key in ('monotonic_before_ns','monotonic_after_ns','monotonic_sampled_ns'):_integer(ack[key])
    if not ack['monotonic_before_ns']<=ack['monotonic_after_ns']<=ack['monotonic_sampled_ns']:
        raise ValueError('owner commit monotonic span reversed')
    for key in ('capture_before','capture_after'):
        clock=ack[key];_clock(clock)
        if clock['status']=='known' and not ack['monotonic_before_ns']<=clock['monotonic_before_ns']<=clock['monotonic_after_ns']<=ack['monotonic_sampled_ns']:
            raise ValueError('owner commit clock sample outside complete sample interval')
    _read_observation(value['read_observation'],subject=dict(claim=effect,reservation=target))
    if ack['monotonic_sampled_ns']>value['read_observation']['monotonic_before_ns']:
        raise ValueError('owner later read cannot precede original commit sample')
    canonical(value)
    return value


def validate_native_owner_write_receipt_record(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    _shape(value,('schema_version','kind','record_id','operation_id','invocation_id','request_sha256',
        'source_policy_sha256','scope','generation','producer_id','request_binding','observation',
        'observation_sha256','verification_flags'))
    credential = value['kind'] == 'native_owner_write_receipt_v2'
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
        if type(value['schema_version']) is not int or value['schema_version']!=3 or value['kind']!='native_owner_write_receipt_v1':
            raise ValueError('closed owner-write receipt schema3 required')
        if type(value['scope']) is dict and 'scope_version' in value['scope']:
            raise ValueError('legacy receipt3 cannot reinterpret credential scope2')
    _hex(value['record_id'],32)
    for key in ('operation_id','invocation_id','producer_id'):_text(value[key])
    _text(value['generation'],nullable=True);_hex(value['request_sha256']);_hex(value['source_policy_sha256'])
    _scope(value['scope']);_equal(value['verification_flags'],FALSE_FLAGS)
    observation=validate_native_owner_write_observation(value['observation'])
    _equal(value['observation_sha256'],digest(observation))
    if ('scope_version' in observation['native_scope']) is not credential:
        raise ValueError('native observation and persisted receipt versions differ')
    binding=value['request_binding']
    _shape(binding,('kind','schema_version','request_frame_id','generation_id','actual_claim_params',
        'actual_claim_params_sha256','frame_manifest_sha256','caller_manifest_sha256','verification_flags'))
    if binding['kind']!='native_owner_claim_frame_v1' or type(binding['schema_version']) is not int or binding['schema_version']!=1:
        raise ValueError('original preINSERT owner request binding required')
    _equal(binding['verification_flags'],_OWNER_FALSE)
    for key in ('request_frame_id','frame_manifest_sha256','caller_manifest_sha256'):_equal(binding[key],observation[key])
    _equal(binding['generation_id'],observation['generation_registration']['generation_id'])
    _equal(binding['actual_claim_params'],observation['actual_claim_params'])
    _equal(binding['actual_claim_params_sha256'],digest(observation['actual_claim_params']))
    for key,item in value['scope'].items():
        if observation['native_scope'][key] is not None:_equal(item,observation['native_scope'][key])
    if value['generation'] is not None:_equal(value['generation'],observation['native_scope']['entry_id'])
    canonical(value)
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
