"""Closed FUTREND admin invocation DATA; never an account or fill grant."""
from trading.native_finance_receipt_contract import _shape, _scope, _text, _hex, _equal, FALSE_FLAGS
from trading.original_persistence_receipts import canonical, digest

OBSERVATION_SPECS = {
    'original_futrend_entry_admin_receipt_v1': (
        'trading.original_futrend_admin_capture', 'inspect_original_futrend_admin_observation',
        'validate_original_futrend_admin_observation', 'original_futrend_entry_admin_observation_v1'),
    'original_futrend_entry_admin_receipt_v2': (
        'trading.original_futrend_admin_capture', 'inspect_original_futrend_admin_observation',
        'validate_original_futrend_admin_observation', 'original_futrend_entry_admin_observation_v2'),
}
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,serving_authorized=False,
    setting_verified=False,fill_verified=False,cash_verified=False,finance_verified=False)
_ROLES={'exchange.set_leverage','exchange.contractPrivatePostPositionChangeLeverage'}


def validate_original_futrend_admin_observation(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    credential = value.get('kind') == 'original_futrend_entry_admin_observation_v2' if type(value) is dict else False
    _shape(value,('schema_version','kind','observation_id','scope','entry_id','symbol','direction',
        'invocation_id','client_id_sha256','role','request','request_sha256','outcome','error_kind',
        'monotonic_start_ns','monotonic_end_ns','owner_observation_sha256','source_profiles','verification_flags'))
    if credential:
        if type(value['schema_version']) is not int or value['schema_version'] != 2:
            raise ValueError('explicit credential observation2 required')
    else:
        if type(value['schema_version']) is not int or value['schema_version']!=1 or value['kind']!='original_futrend_entry_admin_observation_v1':
            raise ValueError('exact FUTREND admin observation required')
    _hex(value['observation_id'],32);_scope(value['scope'])
    if credential:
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
        if value['scope']['venue'] != 'mexc':
            raise ValueError('closed FUTREND MEXC credential scope required')
    else:
        if value['scope']!={'bot':'FUTREND','mode':'LIVE','venue':'mexc','market_type':'swap','account_scope':None}:
            raise ValueError('closed FUTREND MEXC scope required')
    _text(value['entry_id'],64);_text(value['symbol'],64);_text(value['invocation_id'],256)
    if value['direction']!='LONG' or type(value['direction']) is not str:
        raise ValueError('original LONG direction required')
    for k in ('client_id_sha256','request_sha256','owner_observation_sha256'):_hex(value[k])
    if type(value['role']) is not str or value['role'] not in _ROLES:raise ValueError('unsupported admin role')
    request=value['request']
    _shape(request,('symbol','direction','margin_mode','leverage','params','retry'))
    if (type(request['symbol']) is not str or request['symbol']!=value['symbol']
            or type(request['direction']) is not str or request['direction']!='LONG'
            or type(request['margin_mode']) is not str or request['margin_mode'] not in ('isolated','cross')
            or type(request['leverage']) is not int or request['leverage']<=0 or request['leverage']>=2**31
            or type(request['retry']) is not int or not 0<=request['retry']<4
            or type(request['params']) is not dict):raise ValueError('original normalized operands required')
    expected={'openType':1 if request['margin_mode']=='isolated' else 2,'positionType':1}
    if value['role']=='exchange.set_leverage':
        if request['params']!=expected or any(type(v) is not int for v in request['params'].values()):
            raise ValueError('unsupported original leverage params')
    else:
        _shape(request['params'],('symbol','leverage','openType','positionType'))
        native=request['params']
        if (type(native['symbol']) is not str or not 0<len(native['symbol'])<=80
                or type(native['leverage']) is not int or native['leverage']!=request['leverage']
                or type(native['openType']) is not int or native['openType']!=expected['openType']
                or type(native['positionType']) is not int or native['positionType']!=1 or request['retry']!=0):
            raise ValueError('unsupported original MEXC native request')
    if value['request_sha256']!=digest(request):raise ValueError('request digest differs')
    if value['outcome'] not in ('returned','raised') or type(value['outcome']) is not str:
        raise ValueError('original call outcome required')
    if (value['outcome']=='returned' and value['error_kind'] is not None or
            value['outcome']=='raised' and value['error_kind'] not in ('ordinary_exception','control_exception')):
        raise ValueError('original call error category differs')
    a=value['monotonic_start_ns'];b=value['monotonic_end_ns']
    if type(a) is not int or type(b) is not int or a<0 or b<a:raise ValueError('original monotonic interval required')
    profiles=value['source_profiles']
    if type(profiles) is not dict or not 1<=len(profiles)<=128:raise ValueError('bounded source profiles required')
    for key,v in profiles.items():_text(key,128);_hex(v)
    _equal(value['verification_flags'],_FLAGS);canonical(value)
    return value


def validate_original_futrend_admin_receipt(value):
    (_native_type, _native_len, _native_any, _native_zip, _native_error,
     _native_getattr, _native_str, _native_bool, _native_entries,
     _native_caller_namespace, _native_builtin_namespace, _native_function_type) = _CREDENTIAL_CALLER_NATIVE
    for _native_name, _native_value in _native_entries:
        if (_native_caller_namespace.get(_native_name, _native_value) is not _native_value
                or _native_builtin_namespace.get(_native_name) is not _native_value):
            raise _native_error('actual credential caller scalar dispatch changed')
    credential = value.get('kind') == 'original_futrend_entry_admin_receipt_v2' if type(value) is dict else False
    _shape(value,('schema_version','kind','record_id','operation_id','invocation_id',
        'request_sha256','source_policy_sha256','scope','generation','producer_id',
        'observation','observation_sha256','verification_flags'))
    if credential:
        if type(value['schema_version']) is not int or value['schema_version'] != 4:
            raise ValueError('explicit credential receipt4 required')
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
        if type(value['schema_version']) is not int or value['schema_version']!=3 or value['kind']!='original_futrend_entry_admin_receipt_v1':
            raise ValueError('exact FUTREND admin receipt required')
        if type(value['scope']) is dict and 'scope_version' in value['scope']:
            raise ValueError('legacy receipt3 cannot reinterpret credential scope2')
    _hex(value['record_id'],32)
    for key in ('operation_id','invocation_id','producer_id'):_text(value[key],256)
    for key in ('request_sha256','source_policy_sha256','observation_sha256'):_hex(value[key])
    _text(value['generation'],256);_scope(value['scope']);_equal(value['verification_flags'],FALSE_FLAGS)
    obs=validate_original_futrend_admin_observation(value['observation'])
    if obs['schema_version'] != (2 if credential else 1):
        raise ValueError('observation and receipt versions differ')
    if (value['scope']!=obs['scope'] or value['generation']!=obs['entry_id']
            or value['invocation_id']!=obs['invocation_id'] or value['observation_sha256']!=digest(obs)):
        raise ValueError('actual FUTREND admin receipt subject differs')
    canonical(value);return value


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
