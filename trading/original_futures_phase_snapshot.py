"""Experimental same-actor PRE/POST source snapshots; no receipt authority.

This B-only review candidate connects to the original native producer.
Only endpoints are compared: changes restored between them are not observed.
"""
import hashlib
import builtins
import io
import inspect
import uuid
from weakref import WeakKeyDictionary, WeakSet
import os
from pathlib import Path
import sys
import threading
import time
import types

_LIMIT = 2 * 1024 * 1024
_TOTAL = 16 * 1024 * 1024
_SEAL = object()
_LIVE = WeakKeyDictionary()
_LIVE_LOCK = threading.RLock()
_MAX_LIVE = 8
_MAX_LIVE_BYTES = 32 * 1024 * 1024
_OPENING = WeakKeyDictionary()
_RETIRED = WeakSet()
_PHASES = WeakKeyDictionary()
_PAIRS = WeakKeyDictionary()


class _Token:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal):
        if seal is not _SEAL:
            raise TypeError('internal phase token required')
        return object.__new__(cls)
    def __reduce__(self):
        raise TypeError('phase token cannot be copied')


class _PhaseReceipt:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal):
        if seal is not _SEAL: raise TypeError('internal phase receipt required')
        return object.__new__(cls)
    def __reduce__(self): raise TypeError('receipt cannot be copied')


class _Pair:
    __slots__ = ('__weakref__',)
    def __new__(cls, seal):
        if seal is not _SEAL: raise TypeError('internal phase pair required')
        return object.__new__(cls)
    def __reduce__(self): raise TypeError('pair cannot be copied')


def _caller(module, role, frame):
    from trading.native_training_qualification import _origin
    function, binding = _origin(module, role)
    if (frame is None or frame.f_code is not function.__code__
            or frame.f_globals is not function.__globals__ or not binding.matches(function)):
        raise ValueError('genuine source-bound phase caller required')


def _guard():
    from trading.native_training_qualification import _origin
    import trading.native_training_qualification as qualification
    if (builtins.type is not _PIN_TYPE or globals().get('type',_PIN_TYPE) is not _PIN_TYPE
            or builtins.vars is not _PIN_VARS or globals().get('vars',_PIN_VARS) is not _PIN_VARS
            or qualification is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.native_training_qualification') is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.loaded_code_identity') is not _PIN_CODEC_MODULE
            or qualification._origin is not _PIN_ORIGIN or qualification._origin.__code__ is not _PIN_ORIGIN_CODE
            or qualification._origin.__globals__ is not _PIN_ORIGIN_GLOBALS
            or type(qualification._origin.__defaults__) is not tuple or len(qualification._origin.__defaults__)!=1
            or qualification._origin.__defaults__[0] is not None or qualification._origin.__kwdefaults__ is not None
            or vars(qualification).get('compile',builtins.compile) is not _PIN_COMPILE
            or qualification._origin_source_check is not _PIN_CHECKER
            or qualification._ORIGIN_SOURCE_CHECK is not _PIN_CHECKER
            or qualification._ORIGIN_SOURCE_CHECK_CODE is not _PIN_CHECKER_CODE
            or qualification._ORIGIN_SOURCE_CHECK_GLOBALS is not _PIN_CHECKER_GLOBALS
            or qualification._origin_source_check.__code__ is not _PIN_CHECKER_CODE
            or qualification._origin_source_check.__globals__ is not _PIN_CHECKER_GLOBALS
            or globals().get('_LIVE') is not _PIN_LIVE or globals().get('_PHASES') is not _PIN_PHASES
            or globals().get('_PAIRS') is not _PIN_PAIRS or globals().get('_LIVE_LOCK') is not _PIN_LOCK
            or globals().get('_OPENING') is not _PIN_OPENING
            or globals().get('_RETIRED') is not _PIN_RETIRED
            or _Token is not _PIN_TOKEN or _PhaseReceipt is not _PIN_RECEIPT or _Pair is not _PIN_PAIR
            or _limits_current is not _PIN_LIMITS_FN or _limits_current.__code__ is not _PIN_LIMITS_CODE
            or _classes_current is not _PIN_CLASSES_FN or _classes_current.__code__ is not _PIN_CLASSES_CODE
            or not _limits_current() or not _classes_current()
            or _market_roster_current is not _PIN_MARKET_ROSTER or _market_roster_current.__code__ is not _PIN_MARKET_ROSTER_CODE
            or not _market_roster_current()
            or os.getpid is not _PIN_GETPID or threading.get_ident is not _PIN_GETIDENT):
        raise ValueError('original phase source or registry changed')
    profiles={}
    for name in ('_Token.__new__','_PhaseReceipt.__new__','_Pair.__new__','_guard','_caller','_read','_read_source','_path_dispatch_current','_phase_file_path','_state','_begin_phase_locked','_read_opening_source','_collect_phase','_actor','_codec_current','_qualification_current','_limits_current','_classes_current','_market_roster_current','participant_phase','_header_bank_policy','_participant_policy','_participant_transport_policy','phase_participant_data','phase_urlencode_code','_header_alias_role','_header_phase_role','header_mapping_source_data','disabled_debug_source_data','transport_debug_source_data','transport_header_source_data','_transport_debug_bank_policy','cookie_clear_source_data','_cookie_clear_bank_policy','_disabled_debug_bank_policy','begin_phase','direct_market_roles','resolve_phase','end_phase','abort_phase','seal_pair','inspect_pair'):
        fn, binding = _origin(__name__, name)
        actual=getattr(globals().get(name.split('.')[0]),name.split('.')[1],None) if '.' in name else globals().get(name)
        if actual is not fn or not binding.matches(fn):
            raise ValueError('original phase helper source changed')
        defaults=fn.__defaults__
        if (fn.__kwdefaults__ is not None or
                (name=='_begin_phase_locked' and (type(defaults) is not tuple or len(defaults)!=2
                    or defaults[0] is not None or defaults[1] is not None)) or
                (name=='direct_market_roles' and (type(defaults)is not tuple or len(defaults)!=1 or defaults[0]is not False))or
                (name not in('_begin_phase_locked','direct_market_roles') and defaults is not None)):
            raise ValueError('original phase helper defaults changed')
        profiles[name]=binding.sha256
    for name, pin, expected, code in _PIN_REGISTRY_HELPERS:
        fn, binding = _origin(__name__, name)
        if (globals().get(name) is not expected or globals().get(pin) is not expected
                or fn is not expected or fn.__code__ is not code
                or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or not binding.matches(fn)):
            raise ValueError('original phase registry helper source changed')
        profiles[name] = binding.sha256
    fn, binding = _origin('trading.native_training_qualification', '_origin_source_check')
    if qualification._origin_source_check is not fn or not binding.matches(fn):
        raise ValueError('original shared source checker changed')
    profiles['qualification._origin_source_check']=binding.sha256
    fn,binding=_origin('trading.native_training_qualification','_origin_loaded_check')
    if qualification._origin_loaded_check is not _PIN_LOADED_CHECK or fn is not _PIN_LOADED_CHECK or not binding.matches(fn):
        raise ValueError('original shared loaded checker changed')
    profiles['qualification._origin_loaded_check']=binding.sha256
    fn,binding=_origin('trading.native_training_qualification','_origin_source_compile')
    if qualification._origin_source_compile is not _PIN_SOURCE_COMPILE or fn is not _PIN_SOURCE_COMPILE or not binding.matches(fn):
        raise ValueError('original shared source compile helper changed')
    profiles['qualification._origin_source_compile']=binding.sha256
    fn,binding=_origin('trading.native_training_qualification','_origin_source_occurrences')
    if qualification._origin_source_occurrences is not _PIN_SOURCE_OCCURRENCES or fn is not _PIN_SOURCE_OCCURRENCES or not binding.matches(fn):
        raise ValueError('original shared source occurrence helper changed')
    profiles['qualification._origin_source_occurrences']=binding.sha256
    origin_fn,origin_binding=_origin('trading.native_training_qualification','_origin')
    if qualification._origin is not origin_fn or not origin_binding.matches(origin_fn):
        raise ValueError('original origin resolver source changed')
    profiles['qualification._origin']=origin_binding.sha256
    for name,expected_code in _PIN_CODEC_CODES:
        fn,binding=_origin('trading.loaded_code_identity',name)
        if fn.__code__ is not expected_code or not binding.matches(fn):raise ValueError('original codec source changed')
        profiles['codec.'+name]=binding.sha256
    if not _codec_current() or not _qualification_current():raise ValueError('original codec or qualification aliases changed')
    for module,name,expected in (('trading.native_training_qualification','_resolve',_PIN_RESOLVE_FN),
                                 ('trading.loaded_code_identity','freeze_function',_PIN_FREEZE_FN),
                                 ('pathlib','Path.resolve',_PIN_RESOLVE),
                                 ('json','dumps',_PIN_JSON_DUMPS),
                                 ('importlib','import_module',_PIN_IMPORT_MODULE),
                                 ('trading.original_persistence_receipts','canonical',_PIN_CANONICAL),
                                 ('trading.original_persistence_receipts','digest',_PIN_DIGEST)):
        fn,binding=_origin(module,name)
        if fn is not expected or not binding.matches(fn):raise ValueError('original phase transitive source changed')
        profiles[module+'.'+name]=binding.sha256
    return profiles


def _codec_current():
    if _PIN_CODEC_CODES is not _CODEC_CODES_ROOT or _PIN_CODEC_GLOBALS is not _CODEC_GLOBALS_ROOT:return False
    module=_PIN_CODEC_MODULE;ns=vars(module);cls=ns.get('_Encoder')
    if (sys.modules.get('trading.loaded_code_identity') is not module or cls is not _PIN_CODEC_CLASS
            or type(cls) is not type or cls.__bases__!=(object,) or cls.__new__ is not object.__new__
            or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):return False
    if any(ns.get(name) is not value for name,value in _PIN_CODEC_GLOBALS):return False
    if _PIN_CODEC_DISPATCH is not _CODEC_DISPATCH_ROOT:return False
    if any(getattr(owner,name,None) is not value for owner,name,value in _PIN_CODEC_DISPATCH):return False
    kw=_PIN_JSON_DUMPS.__kwdefaults__
    expected={'skipkeys':False,'ensure_ascii':True,'check_circular':True,'allow_nan':True,
              'cls':None,'indent':None,'separators':None,'default':None,'sort_keys':False}
    if (type(_PIN_JSON_DUMPS) is not types.FunctionType or _PIN_JSON_DUMPS.__code__ is not _PIN_JSON_CODE
            or _PIN_JSON_DUMPS.__globals__ is not _PIN_JSON_GLOBALS or _PIN_JSON_DUMPS.__defaults__ is not None
            or type(kw) is not dict or len(kw)!=len(expected) or any(type(key) is not str for key in kw)
            or set(kw)!=set(expected) or any(kw[key] is not value for key,value in expected.items())):return False
    for name,value in (('MAX_BYTES',2097152),('MAX_NODES',20000),('MAX_DEPTH',64),('MAX_ITEMS',10000),('MAX_INTEGER_BITS',16384)):
        if type(ns.get(name)) is not int or ns[name]!=value:return False
    for name,code in _PIN_CODEC_CODES:
        if name.startswith('_Encoder.'):
            fn=vars(cls).get(name.split('.')[1])
        else:fn=ns.get(name)
        if (type(fn) is not types.FunctionType or fn.__code__ is not code or fn.__globals__ is not ns
                or fn.__closure__ is not None or type(fn.__module__) is not str or type(fn.__qualname__) is not str
                or fn.__module__!='trading.loaded_code_identity' or fn.__qualname__!=name):return False
        defaults,kw=fn.__defaults__,fn.__kwdefaults__
        if name=='_Encoder.digest':
            if (type(defaults) is not tuple or len(defaults)!=1 or type(defaults[0]) is not int or defaults[0]!=0
                    or type(kw) is not dict or len(kw)!=1 or type(next(iter(kw))) is not str
                    or next(iter(kw))!='code' or next(iter(kw.values())) is not False):return False
        elif name=='_describe':
            if type(defaults) is not tuple or len(defaults)!=1 or defaults[0] is not None or kw is not None:return False
        elif defaults is not None or kw is not None:return False
    # Reuse the original closed codec-dispatch validator itself on every role;
    # an unsupported/foreign dispatch remains fail-closed for this batch path.
    if ns['_prefix_codec_matches']() is not True:return False
    return True


def _qualification_current():
    if _PIN_Q_ALIASES is not _Q_ALIASES_ROOT:return False
    ns=vars(_PIN_QUALIFICATION_MODULE)
    if (ns.get('_origin_loaded_check') is not _PIN_LOADED_CHECK
            or ns.get('_ORIGIN_LOADED_CHECK') is not _PIN_LOADED_CHECK
            or ns.get('_ORIGIN_LOADED_CHECK_CODE') is not _PIN_LOADED_CHECK_CODE
            or ns.get('_ORIGIN_LOADED_CHECK_GLOBALS') is not _PIN_LOADED_CHECK_GLOBALS
            or _PIN_LOADED_CHECK.__code__ is not _PIN_LOADED_CHECK_CODE
            or _PIN_LOADED_CHECK.__globals__ is not _PIN_LOADED_CHECK_GLOBALS
            or _PIN_LOADED_CHECK_GLOBALS is not ns
            or _PIN_LOADED_CHECK.__defaults__ is not None
            or _PIN_LOADED_CHECK.__kwdefaults__ is not None or _PIN_LOADED_CHECK.__closure__ is not None):return False
    if (ns.get('_origin_source_compile')is not _PIN_SOURCE_COMPILE
            or ns.get('_ORIGIN_SOURCE_COMPILE')is not _PIN_SOURCE_COMPILE
            or ns.get('_ORIGIN_SOURCE_COMPILE_CODE')is not _PIN_SOURCE_COMPILE_CODE
            or ns.get('_ORIGIN_SOURCE_COMPILE_GLOBALS')is not _PIN_SOURCE_COMPILE_GLOBALS
            or _PIN_SOURCE_COMPILE.__code__ is not _PIN_SOURCE_COMPILE_CODE
            or _PIN_SOURCE_COMPILE.__globals__ is not _PIN_SOURCE_COMPILE_GLOBALS
            or _PIN_SOURCE_COMPILE_GLOBALS is not ns
            or _PIN_SOURCE_COMPILE.__defaults__ is not None
            or _PIN_SOURCE_COMPILE.__kwdefaults__ is not None or _PIN_SOURCE_COMPILE.__closure__ is not None):return False
    if (ns.get('_origin_source_occurrences')is not _PIN_SOURCE_OCCURRENCES
            or ns.get('_ORIGIN_SOURCE_OCCURRENCES')is not _PIN_SOURCE_OCCURRENCES
            or ns.get('_ORIGIN_SOURCE_OCCURRENCES_CODE')is not _PIN_SOURCE_OCCURRENCES_CODE
            or ns.get('_ORIGIN_SOURCE_OCCURRENCES_GLOBALS')is not _PIN_SOURCE_OCCURRENCES_GLOBALS
            or _PIN_SOURCE_OCCURRENCES.__code__ is not _PIN_SOURCE_OCCURRENCES_CODE
            or _PIN_SOURCE_OCCURRENCES.__globals__ is not _PIN_SOURCE_OCCURRENCES_GLOBALS
            or _PIN_SOURCE_OCCURRENCES_GLOBALS is not ns
            or _PIN_SOURCE_OCCURRENCES.__defaults__ is not None
            or _PIN_SOURCE_OCCURRENCES.__kwdefaults__ is not None or _PIN_SOURCE_OCCURRENCES.__closure__ is not None):return False
    if any(ns.get(name) is not value for name,value in _PIN_Q_ALIASES):return False
    # Compile DATA reuse must not silently skip a changed original dispatcher.
    # The phase path is strict; legacy _origin retains its own effect ordering.
    if (_PIN_SOURCE_COMPILE.__builtins__ is not _PIN_Q_BUILTINS
            or _PIN_LOADED_CHECK.__builtins__ is not _PIN_Q_BUILTINS):return False
    for name, original in (('type',_PIN_TYPE),('len',_PIN_COMPILE_LEN),('str',_PIN_STR),('sum',_PIN_SUM)):
        if ns.get(name,_PIN_Q_BUILTINS.get(name)) is not original:return False
    if (builtins.getattr is not _PIN_GETATTR or ns.get('getattr',builtins.getattr) is not _PIN_GETATTR
            or ns.get('type',builtins.type) is not _PIN_TYPE or ns.get('vars',builtins.vars) is not _PIN_VARS):return False
    if (ns['importlib'].import_module is not _PIN_IMPORT_MODULE
            or _PIN_IMPORT_MODULE.__code__ is not _PIN_IMPORT_MODULE_CODE
            or _PIN_IMPORT_MODULE.__globals__ is not _PIN_IMPORT_MODULE_GLOBALS
            or type(_PIN_IMPORT_MODULE.__defaults__) is not tuple or len(_PIN_IMPORT_MODULE.__defaults__)!=1
            or _PIN_IMPORT_MODULE.__defaults__[0] is not None or _PIN_IMPORT_MODULE.__kwdefaults__ is not None
            or _PIN_IMPORT_MODULE.__closure__ is not None):return False
    for name,value in (('_ORIGIN_INDEX_MAX_NODES',4096),('_ORIGIN_INDEX_MAX_BYTES',4*1024*1024),
                       ('_ORIGIN_INDEX_MAX_NODES_TOTAL',32768)):
        if type(ns.get(name)) is not int or ns[name]!=value:return False
    return True


def _classes_current():
    for cls in (_Token,_PhaseReceipt,_Pair):
        if (type(cls) is not type or cls.__bases__!=(object,) or cls.__hash__ is not object.__hash__
                or cls.__eq__ is not object.__eq__ or cls.__getattribute__ is not object.__getattribute__
                or cls.__setattr__ is not object.__setattr__):return False
    return True


def _limits_current():
    return all(type(value) is int and value==expected for value,expected in (
        (_LIMIT,2*1024*1024),(_TOTAL,16*1024*1024),(_MAX_LIVE,8),(_MAX_LIVE_BYTES,32*1024*1024)))


def _market_roster_current():
    module=sys.modules.get('trading.original_futures_market_capture')
    if module is not _PIN_MARKET_MODULE:return False
    expected_OWN_HEADS=('_transport_header_prepare', '_transport_header_current', '_transport_header_marker', '_transport_header_delegate', '_transport_header_owners', '_transport_header_source_frame', '_transport_response_header_lookup', '_transport_response_header_boundary', '_transport_response_consumer_handoff', '_transport_response_consumer_event', '_market_sort_event')+('_disabled_debug_logger_current', '_transport_debug_source_data', '_transport_debug_prepare', '_transport_debug_current', '_transport_debug_join', '_transport_debug_delegate', '_transport_debug_parent_return', '_transport_debug_reader_current')+('_requests_mapping_source_data','_requests_mapping_prepare','_requests_mapping_parent_current','_requests_mapping_delegate','_requests_mapping_return','_requests_mapping_reader_current')+('_cookie_clear_definitions','_cookie_clear_state','_cookie_clear_prepare','_cookie_clear_event','_cookie_clear_reader_current','_disabled_debug_dict_layout','_disabled_debug_dict_read','_disabled_debug_prepare','_disabled_debug_current','_disabled_debug_event','_disabled_debug_reader_current','_header_mapping_definitions', '_header_store_identity', '_header_mapping_prepare', '_header_mapping_current', '_header_mapping_scope', '_header_mapping_event', '_header_mapping_parent_return', '_header_manifest_native', '_header_mapping_reader_current', '_participant_sdk_names', '_participant_urllib_description', '_participant_urllib_prepare', '_participant_urllib_current', '_participant_urllib_live_description', '_participant_urllib_reader_current', '_participant_adapter_items', '_participant_lease_snapshot', '_participant_lease_current', '_participant_code_index', '_participant_frame_key', '_participant_nonce_boundary', '_participant_scalar', '_participant_bootstrap_current', '_participant_transport_snapshot', '_participant_transport_current', '_participant_begin', '_participant_event', '_participant_qualify')+('_public_data', '_frame_is', '_loaded_row', '_ClassCellBinding.__init__', '_ClassCellBinding.matches', '_native_market_heads', '_native_market_current', '_own_market_current', '_own_market_check_plan', '_native_market_frame_current', '_decoder_heads', '_trace_below', '_raw_members', '_trace_event', '_trace_result_members', '_market_group', '_market_post', '_native_trace_descriptor', '_NativeTrace.__init__', '_NativeTrace.__enter__', '_NativeTrace.__exit__', '_original_head', '_actual_head', '_scope_source_roles', '_ancestor', '_scope_actor', '_current_scan', '_source_profiles', '_ordinary_loss', '_emit_market_node', '_emit_native_node', '_node_reference', '_OptionalNativeTrace.__init__', '_OptionalNativeTrace.__enter__', '_OptionalNativeTrace.__exit__', 'observe_original_futures_public_call', '_PublicCallScope.__init__', '_PublicCallScope.__enter__', '_PublicCallScope.__exit__', 'invoke_original_futures_scan_entry', '_ScanScope.__init__', '_ScanScope.__enter__', '_ScanScope.__exit__', '_ScanScope.retain_timed_out_ticker_clone', '_inert_original_market_scope', '_set_original_market_profile', 'enable_original_futures_startup_market_capture', 'observe_original_futures_catalog', '_CatalogScope.__init__', '_CatalogScope.__enter__', '_CatalogScope.__exit__', '_catalog_snapshot', '_catalog_bootstrap', '_clone_policy_event', '_ticker_clone_selection', '_start_original_futures_startup_clones', 'finish_original_futures_startup_market', '_seal_original_market_clones', '_native_catalogue_receiver_join', '_link_original_futures_catalog', '_nested_code', 'original_futures_screener_gather_limit', 'original_futures_pool_submit', '_invoke_original_futures_pool_task', 'original_futures_indicator_scan_deadline', 'consume_original_futures_pool_result', 'begin_original_futures_indicator_math', 'finish_original_futures_indicator_math', '_worker_policy_event', '_install_worker_clone_observer', '_policy_numeric', '_parent_rows', '_scan_policy_event', '_install_scan_policy_observer', '_close_scan_policy_observer', 'record_original_futures_screener_tickers', 'record_original_futures_regime', 'link_original_futures_market_features', 'original_futures_ticker_data', 'original_futures_ticker_worker', '_TickerWorkerScope.__init__', '_TickerWorkerScope.__enter__', '_TickerWorkerScope.__exit__', '_ticker_cache_policy_event', 'invoke_original_futures_ticker_cache', '_link_original_futures_spread', '_market_json', '_market_profile', '_market_source_ref', 'validate_original_futures_market_source', 'original_futures_market_profiles_current', '_market_reference_dependencies', '_selected_original_clone_copy_event', '_native_identity_encoder_sources', '_native_identity_encoder_current', '_native_frame_binding', '_native_frame_matches', '_immutable_code_membership_graph', '_cached_code_membership', '_diag_new', '_diag_start', '_diag_finish', '_diag_flush')
    expected_OWN_HEADS+=('_native_fragment_codec',)
    actual=vars(module).get('_OWN_HEADS')
    if type(actual) is not tuple:return False
    try:
        fast=(any is _PIN_ANY and type is _PIN_TYPE
              and type(_PIN_ANY) is _PIN_BUILTIN_FUNCTION_TYPE and _PIN_ANY.__module__=='builtins'
              and _PIN_ANY.__name__=='any' and _PIN_ANY.__self__ is builtins
              and _PIN_STOP_ITERATION is StopIteration and _PIN_RUNTIME_ERROR is RuntimeError)
    except NameError:
        fast=False
    if fast:
        for item in actual:
            try: invalid=type(item) is not str
            except _PIN_STOP_ITERATION as exc:
                raise _PIN_RUNTIME_ERROR('generator raised StopIteration') from exc
            if invalid:return False
    else:
        if any(type(item) is not str for item in actual):return False
    if actual!=expected_OWN_HEADS:return False
    expected_SDK_NAMES=('fetch', 'parse_json', 'on_json_response', 'load_markets', 'fetch_markets', 'parse_market', 'set_markets', 'deep_extend', 'fetch_ticker', 'fetch_tickers', 'parse_ticker', 'parse_tickers', 'fetch_ohlcv', 'parse_ohlcv', 'parse_ohlcvs', 'fetch_order_book', 'parse_order_book')
    actual=vars(module).get('_SDK_NAMES')
    if type(actual) is not tuple:return False
    try:
        fast=(any is _PIN_ANY and type is _PIN_TYPE
              and type(_PIN_ANY) is _PIN_BUILTIN_FUNCTION_TYPE and _PIN_ANY.__module__=='builtins'
              and _PIN_ANY.__name__=='any' and _PIN_ANY.__self__ is builtins
              and _PIN_STOP_ITERATION is StopIteration and _PIN_RUNTIME_ERROR is RuntimeError)
    except NameError:
        fast=False
    if fast:
        for item in actual:
            try: invalid=type(item) is not str
            except _PIN_STOP_ITERATION as exc:
                raise _PIN_RUNTIME_ERROR('generator raised StopIteration') from exc
            if invalid:return False
    else:
        if any(type(item) is not str for item in actual):return False
    if actual!=expected_SDK_NAMES:return False
    expected_PARSER_HEADS=('array_concat', 'array_slice', 'common_currency_code', 'convert_expire_date', 'create_expired_option_market', 'create_safe_dictionary', 'extend', 'filter_by_array', 'filter_by_limit', 'filter_by_since_limit', 'group_by', 'in_array', 'index_by', 'index_by_safe', 'is_dictionary', 'is_tick_precision', 'iso8601', 'keysort', 'map_to_safe_map', 'market', 'market_symbols', 'omit_zero', 'parse8601', 'parse_number', 'parse_order_book_bid_ask', 'parse_order_book_bids_asks', 'parse_precision', 'parse_to_numeric', 'precision_from_string', 'safe_bool', 'safe_currency', 'safe_currency_code', 'safe_currency_structure', 'safe_dict', 'safe_dict_2', 'safe_float', 'safe_integer', 'safe_integer_2', 'safe_list', 'safe_market', 'safe_market_structure', 'safe_number', 'safe_number_2', 'safe_string', 'safe_string_2', 'safe_string_lower', 'safe_symbol', 'safe_ticker', 'safe_value', 'safe_value_2', 'sort_by', 'to_array', 'value_is_defined', 'yymmdd', 'number_to_string')
    actual=vars(module).get('_PARSER_HEADS')
    if type(actual) is not tuple:return False
    try:
        fast=(any is _PIN_ANY and type is _PIN_TYPE
              and type(_PIN_ANY) is _PIN_BUILTIN_FUNCTION_TYPE and _PIN_ANY.__module__=='builtins'
              and _PIN_ANY.__name__=='any' and _PIN_ANY.__self__ is builtins
              and _PIN_STOP_ITERATION is StopIteration and _PIN_RUNTIME_ERROR is RuntimeError)
    except NameError:
        fast=False
    if fast:
        for item in actual:
            try: invalid=type(item) is not str
            except _PIN_STOP_ITERATION as exc:
                raise _PIN_RUNTIME_ERROR('generator raised StopIteration') from exc
            if invalid:return False
    else:
        if any(type(item) is not str for item in actual):return False
    if actual!=expected_PARSER_HEADS:return False
    expected_PRECISE_HEADS=('__init__', 'mul', 'div', 'add', 'sub', 'reduce', '__str__', 'string_mul', 'string_div', 'string_add', 'string_sub')
    actual=vars(module).get('_PRECISE_HEADS')
    if type(actual) is not tuple:return False
    try:
        fast=(any is _PIN_ANY and type is _PIN_TYPE
              and type(_PIN_ANY) is _PIN_BUILTIN_FUNCTION_TYPE and _PIN_ANY.__module__=='builtins'
              and _PIN_ANY.__name__=='any' and _PIN_ANY.__self__ is builtins
              and _PIN_STOP_ITERATION is StopIteration and _PIN_RUNTIME_ERROR is RuntimeError)
    except NameError:
        fast=False
    if fast:
        for item in actual:
            try: invalid=type(item) is not str
            except _PIN_STOP_ITERATION as exc:
                raise _PIN_RUNTIME_ERROR('generator raised StopIteration') from exc
            if invalid:return False
    else:
        if any(type(item) is not str for item in actual):return False
    if actual!=expected_PRECISE_HEADS:return False
    return True


def _read(path):
    if (_read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE
            or _read_source.__globals__ is not _PIN_READ_SOURCE_GLOBALS
            or _read_source.__defaults__ is not None or _read_source.__kwdefaults__ is not None
            or _read_source.__closure__ is not None):
        raise ValueError('original source read helper changed')
    return _read_source(path)[0]


def _read_source(path):
    from trading import native_training_qualification as q
    if (Path is not q._ORIGIN_PATH_FACTORY or type(path) is not q._ORIGIN_CANONICAL_PATH_TYPE
            or Path.__dict__.get('open') is not q._ORIGIN_SOURCE_PATH_OPEN
            or q._ORIGIN_SOURCE_PATH_OPEN.__code__ is not q._ORIGIN_SOURCE_PATH_CODE
            or q._ORIGIN_SOURCE_PATH_OPEN.__defaults__ is not q._ORIGIN_SOURCE_PATH_DEFAULTS
            or q._ORIGIN_SOURCE_PATH_OPEN.__kwdefaults__ is not q._ORIGIN_SOURCE_PATH_KWDEFAULTS
            or io is not q._ORIGIN_SOURCE_IO_MODULE or io.open is not q._ORIGIN_SOURCE_IO_OPEN
            or q._ORIGIN_SOURCE_PATH_OPEN.__globals__.get('io') is not io
            or builtins.compile is not _PIN_COMPILE or builtins.type is not _PIN_TYPE
            or builtins.vars is not _PIN_VARS or Path.resolve is not _PIN_RESOLVE
            or Path.resolve.__code__ is not _PIN_RESOLVE_CODE or hashlib.sha256 is not _PIN_SHA256):
        raise ValueError('original bounded source IO dispatch required')
    file_identity = None
    with path.open('rb') as stream:
        if (type(stream) is not q._ORIGIN_SOURCE_BUFFERED or type(stream.raw) is not q._ORIGIN_SOURCE_RAW
                or vars(stream) or any(type(key) is not str or key != 'name' for key in vars(stream.raw))):
            raise ValueError('original bounded source IO stream required')
        data = stream.read(_LIMIT + 1)
        # Optional metadata comes from THIS original bounded-read descriptor.
        # No second open, no caller-provided identity map, no foreign probe.
        try:
            read_identity_ready = (type is _PIN_TYPE and vars is _PIN_VARS and len is _PIN_LEN and len(data) <= _LIMIT
                and os is _PIN_PATH_OS and vars(os).get('fstat') is _PIN_FSTAT
                and type(_PIN_FSTAT) is _PIN_BUILTIN_FUNCTION_TYPE
                and type(stream) is _PIN_READ_BUFFERED and io.BufferedReader is _PIN_READ_BUFFERED
                and io.BufferedReader.fileno is _PIN_FILENO)
            stat_result_type = _PIN_STAT_RESULT
            fstat_function = _PIN_FSTAT
            fileno_method = _PIN_FILENO
        except NameError:
            read_identity_ready = False
        if read_identity_ready:
            try:
                metadata = fstat_function(fileno_method(stream))
                if (type(metadata) is stat_result_type and type(metadata.st_dev) is int
                        and type(metadata.st_ino) is int and metadata.st_dev >= 0 and metadata.st_ino > 0
                        and type(metadata.st_mode) is int and metadata.st_mode & 0o170000 == 0o100000):
                    try:
                        attributes = metadata.st_file_attributes
                    except AttributeError:
                        attributes = 0
                    if type(attributes) is int and not attributes & 0x400:
                        file_identity = (metadata.st_dev, metadata.st_ino)
            except (OSError, ValueError, TypeError, NotImplementedError):
                pass  # Unsupported optional proof leaves the V4 path available.
    if len(data) > _LIMIT:
        raise ValueError('source byte budget exceeded')
    return data, file_identity


def _path_dispatch_current(path):
    canonical_code_path = False
    try:
        if (type is _PIN_TYPE and vars is _PIN_VARS and str is _PIN_STR
                and Path is _PIN_PATH_FACTORY and type(path) is _PIN_CANONICAL_PATH_TYPE
                and type(path).__mro__ is _PIN_CANONICAL_PATH_MRO
                and Path.__mro__ is _PIN_PATH_FACTORY_MRO):
            original_path_dispatch = (_PIN_PATH_DISPATCHES is _PATH_DISPATCHES_ROOT
                                      and _PIN_PATH_METHODS is _PATH_METHODS_ROOT
                                      and _PIN_RESOLVE is _PIN_PATH_METHODS[0][0]
                                      and _PIN_PATH_STR is _PIN_PATH_METHODS[1][0]
                                      and _PIN_PATH_FSPATH is _PIN_PATH_METHODS[2][0]
                                      and _PIN_PATH_NEW is _PIN_PATH_METHODS[3][0]
                                      and _PIN_PATH_INIT is _PIN_PATH_METHODS[4][0]
                                      and _PIN_PATH_BASE_INIT is _PIN_PATH_METHODS[5][0]
                                      and _PIN_PATH_REALPATH is _PIN_PATH_METHODS[6][0]
                                      and _PIN_PATH_EQ is _PIN_PATH_METHODS[7][0]
                                      and _PIN_PATH_SEGMENTS is _PIN_PATH_METHODS[8][0])
            if original_path_dispatch:
                for method_name, expected_method, method_owners in _PIN_PATH_DISPATCHES:
                    method_found = False
                    for path_owner in method_owners:
                        path_namespace = vars(path_owner)
                        if method_name in path_namespace:
                            method_found = True
                            original_path_dispatch = path_namespace[method_name] is expected_method
                            break
                    if not method_found or not original_path_dispatch:
                        original_path_dispatch = False
                        break
            if original_path_dispatch:
                path_globals = _PIN_RESOLVE.__globals__
                original_path_dispatch = (
                    path_globals.get('os') is _PIN_PATH_OS
                    and vars(_PIN_PATH_OS).get('path') is _PIN_PATH_BACKEND
                    and vars(_PIN_PATH_BACKEND).get('realpath') is _PIN_PATH_REALPATH
                    and vars(_PIN_PATH_OS).get('fspath') is _PIN_OS_FSPATH
                    and _PIN_PATH_REALPATH.__globals__.get('os') is _PIN_PATH_OS
                    and path_globals.get('str', _PIN_PATH_FSPATH.__builtins__.get('str')) is _PIN_STR
                    and path_globals.get('super', _PIN_PATH_INIT.__builtins__.get('super')) is _PIN_SUPER
                    and path_globals.get('isinstance', _PIN_PATH_BASE_INIT.__builtins__.get('isinstance')) is _PIN_ISINSTANCE
                    and path_globals.get('object', _PIN_PATH_NEW.__builtins__.get('object')) is _PIN_OBJECT
                    and path_globals.get('type', _PIN_PATH_SEGMENTS.__builtins__.get('type')) is _PIN_TYPE)
            if original_path_dispatch:
                for method, method_code, method_globals, method_defaults, method_closure, method_cells in _PIN_PATH_METHODS:
                    if (method.__code__ is not method_code or method.__globals__ is not method_globals
                            or method.__defaults__ is not method_defaults or method.__closure__ is not method_closure):
                        original_path_dispatch = False
                        break
                    for method_cell, cell_value in method_cells:
                        if method_cell.cell_contents is not cell_value:
                            original_path_dispatch = False
                            break
                    if not original_path_dispatch:
                        break
                    method_kw = method.__kwdefaults__
                    if method is _PIN_PATH_REALPATH:
                        if type(method_kw) is not _PIN_DICT:
                            original_path_dispatch = False
                            break
                        keyword_count = 0
                        for keyword in method_kw:
                            keyword_count += 1
                            if type(keyword) is not _PIN_STR or keyword != 'strict' or method_kw[keyword] is not False:
                                original_path_dispatch = False
                                break
                        if keyword_count != 1:
                            original_path_dispatch = False
                    elif method_kw is not None:
                        original_path_dispatch = False
                    if not original_path_dispatch:
                        break
            if (original_path_dispatch
                    and _PIN_RESOLVE.__code__ is _PIN_RESOLVE_CODE
                    and _PIN_RESOLVE.__globals__ is _PIN_RESOLVE_GLOBALS
                    and _PIN_RESOLVE.__defaults__ is _PIN_RESOLVE_DEFAULTS
                    and _PIN_RESOLVE.__kwdefaults__ is None and _PIN_RESOLVE.__closure__ is None
                    and _PIN_PATH_STR.__code__ is _PIN_PATH_STR_CODE
                    and _PIN_PATH_STR.__globals__ is _PIN_PATH_STR_GLOBALS
                    and _PIN_PATH_STR.__defaults__ is None
                    and _PIN_PATH_STR.__kwdefaults__ is None and _PIN_PATH_STR.__closure__ is None):
                canonical_code_path = True
    except NameError:
        # Missing optional optimization metadata never replaces old errors.
        canonical_code_path = False
    return canonical_code_path


def _phase_file_path(module, function, anchor):
    """Endpoint canonical names plus fresh object identity, never continuity."""
    try:
        ready = (_path_dispatch_current is _PIN_PATH_CURRENT_FN
                 and _path_dispatch_current.__code__ is _PIN_PATH_CURRENT_CODE
                 and _path_dispatch_current.__globals__ is _PIN_PATH_CURRENT_GLOBALS
                 and _path_dispatch_current.__defaults__ is None
                 and _path_dispatch_current.__kwdefaults__ is None
                 and _path_dispatch_current.__closure__ is None)
    except NameError:
        ready = False
    try:
        stat_identity_ready = (ready and len is _PIN_LEN and type(anchor) is tuple and len(anchor) == 5
            and anchor[0] is module and type(anchor[1]) is str and type(anchor[2]) is str
            and type(anchor[3]) is tuple and len(anchor[3]) == 2
            and type(anchor[3][0]) is int and type(anchor[3][1]) is int
            and anchor[3][0] >= 0 and anchor[3][1] > 0 and len(anchor[1]) <= 4096 and len(anchor[2]) <= 4096
            and module.__file__ == anchor[1] == anchor[2]
            and function.__code__.co_filename == anchor[2]
            and _path_dispatch_current(anchor[4])
            and os is _PIN_PATH_OS and vars(os).get('stat') is _PIN_STAT
            and type(_PIN_STAT) is _PIN_BUILTIN_FUNCTION_TYPE)
        stat_result_type = _PIN_STAT_RESULT
        stat_function = _PIN_STAT
    except NameError:
        stat_identity_ready = False
    if stat_identity_ready:
        try:
            metadata = stat_function(anchor[2], follow_symlinks=False)
        except (FileNotFoundError, NotADirectoryError):
            raise  # A proven missing source cannot use BEGIN bytes as presence.
        except (OSError, ValueError, TypeError, NotImplementedError):
            metadata = None
        if (type(metadata) is stat_result_type and type(metadata.st_dev) is int
                and type(metadata.st_ino) is int and metadata.st_dev >= 0 and metadata.st_ino > 0
                and type(metadata.st_mode) is int):
            if (metadata.st_dev, metadata.st_ino) != anchor[3] or metadata.st_mode & 0o170000 != 0o100000:
                raise ValueError('source file object identity changed')
            try:
                attributes = metadata.st_file_attributes
            except AttributeError:
                attributes = 0
            if type(attributes) is int and not attributes & 0x400:
                return anchor[4], True
    path = Path(module.__file__).resolve(strict=True)
    return path, ready and _path_dispatch_current(path)


def _actor():
    return os.getpid(), threading.get_ident()


def _registry_call(operation, *args):
    lock = _PIN_LOCK
    qualification = _PIN_QUALIFICATION_MODULE
    deadline = qualification._ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    depth = lock._recursion_count()
    try:
        if deadline is None:
            lock.acquire()
        else:
            if time.monotonic is not _PIN_MONOTONIC:
                raise ValueError('original phase deadline clock changed')
            remaining = deadline - _PIN_MONOTONIC()
            if (remaining <= 0 or not lock.acquire(timeout=min(remaining, threading.TIMEOUT_MAX))
                    or _PIN_MONOTONIC() >= deadline):
                raise qualification.OriginalQuoteSourceDeadlineExpired('original phase registry deadline expired')
        return operation(*args)
    finally:
        # An interrupt can arrive after native acquire and before its return.
        if lock._recursion_count() > depth:
            lock.release()


def _retire_phase(token):
    # The caller owns the token. Revoke it before trying the shared lock.
    _PIN_RETIRED.add(token)
    lock = _PIN_LOCK
    depth = lock._recursion_count()
    try:
        if lock.acquire(blocking=False):
            _PIN_OPENING.pop(token, None)
            _PIN_LIVE.pop(token, None)
    finally:
        if lock._recursion_count() > depth:
            lock.release()


def _reap_retired_phases():
    # Called under the registry lock before applying the count or byte limit.
    for registry in (_PIN_OPENING, _PIN_LIVE):
        for token in tuple(registry):
            if token in _PIN_RETIRED:
                registry.pop(token, None)


def _owns_live_phase(token):
    # Only for cancellation. The owning actor is fixed at publication and
    # no other actor can publish or remove this token while it is active.
    if type(token) is not _PIN_TOKEN or token in _PIN_RETIRED:
        return False
    state = _PIN_LIVE.get(token)
    return state is not None and state['actor'] == _actor()


def _state(token):
    if _registry_call is not _PIN_REGISTRY_CALL or _registry_call.__code__ is not _PIN_REGISTRY_CODE:
        raise ValueError('source registry guard changed')
    if type(token) is not _Token:
        raise ValueError('original phase token required')
    if token in _PIN_RETIRED:
        raise ValueError('open same-actor source phase required')
    state = _PIN_REGISTRY_CALL(_PIN_LIVE.get, token)
    if state is None or state['actor'] != _actor() or token in _PIN_RETIRED:
        raise ValueError('open same-actor source phase required')
    return state


def _header_alias_role(module_name,name):
    """Closed Mapping aliases and explicit original disabled-debug roles."""
    if type(module_name)is not str or type(name)is not str:
        raise ValueError('native header source role required')
    if module_name=='urllib3.connectionpool'and name in('HTTPConnectionPool._get_conn','HTTPSConnectionPool._new_conn','HTTPConnectionPool._make_request'):
        module=sys.modules.get(module_name)
        if type(module)is not types.ModuleType or any(type(key)is not str for key in vars(module)):raise ValueError('native original HTTPS pool module required')
        owner_name,member=name.split('.');owner=vars(module).get(owner_name)
        if type(owner)is not type or any(type(key)is not str for key in vars(owner)):raise ValueError('native original HTTPS pool class required')
        function=vars(owner).get(member)
        if(type(function)is not types.FunctionType or type(function.__module__)is not str or type(function.__qualname__)is not str
                or type(function.__name__)is not str or function.__module__!=module_name or function.__qualname__!=name
                or function.__name__!=member or function.__globals__ is not vars(module)or function.__closure__ is not None):
            raise ValueError('native original HTTPS pool function required')
        return module,function
    if module_name=='logging'and name in('Logger.debug','Logger.isEnabledFor','Logger.getEffectiveLevel','_acquireLock','_releaseLock','Manager.disable'):
        module=sys.modules.get('logging')
        if type(module)is not types.ModuleType or any(type(key)is not str for key in vars(module)):
            raise ValueError('native original logging module required')
        if type(vars(module).get('__file__'))is not str or not 0<len(vars(module)['__file__'])<=4096:
            raise ValueError('native original logging source path required')
        if '.'in name:
            owner_name,member=name.split('.');owner=vars(module).get(owner_name)
            if type(owner)is not type or any(type(key)is not str for key in vars(owner)):
                raise ValueError('native original logging role class required')
            function=vars(owner).get(member)
            if name=='Manager.disable':
                if(builtins.property is not _PIN_PROPERTY or globals().get('property',_PIN_PROPERTY)is not _PIN_PROPERTY
                        or type(function)is not _PIN_PROPERTY):raise ValueError('exact original logging disable property required')
                function=function.fget
        else:function=vars(module).get(name)
        if(type(function)is not types.FunctionType or type(function.__module__)is not str
                or type(function.__qualname__)is not str or type(function.__name__)is not str
                or function.__module__!='logging'or function.__qualname__!=name
                or function.__name__!=name.rsplit('.',1)[-1]or function.__globals__ is not vars(module)
                or function.__defaults__ is not None or function.__kwdefaults__ is not None or function.__closure__ is not None):
            raise ValueError('native original disabled logging function required')
        return module,function
    if(module_name,name)==('http.cookiejar','CookieJar.clear'):
        module=sys.modules.get(module_name)
        if(type(module)is not types.ModuleType or any(type(key)is not str for key in vars(module))
                or type(vars(module).get('__file__'))is not str or not 0<len(vars(module)['__file__'])<=4096):raise ValueError('native original cookie source module required')
        owner=vars(module).get('CookieJar')
        if type(owner)is not type or any(type(key)is not str for key in vars(owner)):raise ValueError('native original CookieJar owner required')
        function=vars(owner).get('clear')
        if(type(function)is not types.FunctionType or type(function.__module__)is not str or type(function.__qualname__)is not str
                or type(function.__name__)is not str or function.__module__!='http.cookiejar'or function.__qualname__!='CookieJar.clear'
                or function.__name__!='clear'or function.__globals__ is not vars(module)or function.__closure__ is not None):
            raise ValueError('native original CookieJar.clear head required')
        return module,function
    mapping=module_name=='_collections_abc'
    structures=module_name=='requests.structures'and name in('CaseInsensitiveDict.__iter__','CaseInsensitiveDict.__getitem__')
    parent=module_name=='ccxt.base.exchange'and name=='Exchange.prepare_request_headers'
    if not mapping and not structures and not parent:return None
    if mapping and name not in('Mapping.keys','MappingView.__init__','KeysView.__iter__'):
        raise ValueError('role outside closed session-header Mapping protocol')
    module=sys.modules.get(module_name);public=sys.modules.get('collections.abc')
    abc_module=sys.modules.get('abc')
    if(type(module)is not types.ModuleType or(mapping and type(public)is not types.ModuleType)
            or abc_module is not _PIN_HEADER_ABC_MODULE or type(abc_module)is not types.ModuleType
            or vars(abc_module).get('ABCMeta')is not _PIN_HEADER_ABC_META
            or type(_PIN_HEADER_ABC_META)is not type
            or _PIN_HEADER_ABC_META.__getattribute__ is not type.__getattribute__
            or _PIN_HEADER_ABC_META.__call__ is not type.__call__):
        raise ValueError('original frozen Mapping modules/metaclass required')
    namespace=vars(module);class_name,method_name=name.split('.')
    if type(namespace.get('__file__'))is not str or not 0<len(namespace['__file__'])<=4096:
        raise ValueError('native defining Mapping source path required')
    cls=namespace.get(class_name)
    if(type(cls)is not(type if parent else _PIN_HEADER_ABC_META)
            or(mapping and vars(public).get(class_name)is not cls)):
        raise ValueError('same original Mapping class/facade alias required')
    function=vars(cls).get(method_name)
    if(type(function)is not types.FunctionType or type(function.__module__)is not str
            or type(function.__qualname__)is not str or type(function.__name__)is not str
            or function.__module__!=('collections.abc'if mapping else module_name)or function.__qualname__!=name
            or function.__name__!=method_name or function.__globals__ is not namespace
            or function.__closure__ is not None):
        raise ValueError('native closed Mapping source function required')
    return module,function


def _header_phase_role(module_name,name):
    alias=_PIN_HEADER_ALIAS
    if(_header_alias_role is not alias or alias.__code__ is not _PIN_HEADER_ALIAS_CODE
            or alias.__globals__ is not globals()or alias.__defaults__ is not None
            or alias.__kwdefaults__ is not None or alias.__closure__ is not None):
        raise ValueError('original header alias source dispatch changed')
    value=alias(module_name,name)
    return _PIN_RESOLVE_FN(module_name,name)if value is None else value


def header_mapping_source_data(token):
    """Closed header-protocol Source DATA; a None token is reader-only.

    The ordinary codec still describes the real functions twice. Only the
    defining frozen-module/facade mapping is specialized, never a wrapper.
    """
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:
        raise ValueError('original header source guard changed')
    _guard()
    if not _codec_current()or not _qualification_current():
        raise ValueError('original header source/codec dispatch required')
    state=None if token is None else _state(token)
    if state is not None and state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
        raise ValueError('header protocol requires explicit participant source phase')
    cache={};rows={};sources={}
    specs=(('_collections_abc','Mapping.keys'),('_collections_abc','MappingView.__init__'),
        ('_collections_abc','KeysView.__iter__'),
        ('requests.structures','CaseInsensitiveDict.__iter__'),
        ('requests.structures','CaseInsensitiveDict.__getitem__'),
        ('ccxt.base.exchange','Exchange.prepare_request_headers'))
    for module_name,name in specs:
        if(_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
                or _header_phase_role.__globals__ is not globals()):
            raise ValueError('original header source role resolver changed')
        module,function=_PIN_HEADER_ROLE(module_name,name)
        expected_module='collections.abc'if module_name=='_collections_abc'else module_name
        if(type(function)is not types.FunctionType or type(function.__module__)is not str
                or type(function.__qualname__)is not str or type(function.__name__)is not str
                or function.__module__!=expected_module or function.__qualname__!=name
                or function.__name__!=name.rsplit('.',1)[1]or function.__globals__ is not vars(module)
                or function.__closure__ is not None):
            raise ValueError('native original header protocol callable required')
        defaults=function.__defaults__
        if(function.__kwdefaults__ is not None
                or (module_name=='ccxt.base.exchange'and(type(defaults)is not tuple or len(defaults)!=1 or defaults[0]is not None))
                or (module_name!='ccxt.base.exchange'and defaults is not None)):
            raise ValueError('original header protocol declared defaults required')
        path=Path(module.__file__).resolve(strict=True)
        filename=function.__code__.co_filename
        if(type(filename)is not str or not(module_name=='_collections_abc'and filename=='<frozen _collections_abc>')
                and Path(filename).resolve(strict=True)!=path):
            raise ValueError('header callable code is outside its defining source')
        if state is not None:
            if(module_name,name)not in state['role_paths']or state['modules'].get(module_name)!=(module,path):
                raise ValueError('header source role outside genuine phase')
            raw,root=state['files'][path];source_key=state['compile_data'][path][1];compiled=state['compiled']
        else:
            raw,_file_identity=_PIN_READ_SOURCE_FN(path)
            source_key,root=_PIN_SOURCE_COMPILE(path,raw,cache);compiled=cache
        source_function,binding=_PIN_LOADED_CHECK(expected_module,name,module,function,path,
            source_key,root,compiled,_PIN_FREEZE_FN,name)
        if source_function is not function or not binding.matches(function):
            raise ValueError('actual header protocol body/defaults differ from original source')
        key=module_name+':'+name
        rows[key]=dict(function=function,binding=binding,source_module=module_name,qualname=name)
        sources[module_name]=dict(module=module_name,source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
            source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
        if state is not None:state['seen'].add((module_name,name))
        if module_name=='ccxt.base.exchange':
            needle=b'            headers.update(self.session.headers)'
            lines=raw.replace(b'\r\n',b'\n').splitlines()
            positions=[index+1 for index,line in enumerate(lines)if line==needle]
            codes=_PIN_SOURCE_OCCURRENCES(source_key,root,name)
            if len(positions)!=1 or len(codes)!=1 or type(codes[0])is not types.CodeType:
                raise ValueError('unique original session-header update callsite required')
            ranges=tuple((start,end)for start,end,line in codes[0].co_lines()if line==positions[0])
            if not ranges or function.__code__.co_code!=codes[0].co_code:
                raise ValueError('original session-header callsite Code-PC differs')
    private=sys.modules.get('_collections_abc');public=sys.modules.get('collections.abc')
    if type(private)is not types.ModuleType or type(public)is not types.ModuleType:
        raise ValueError('actual Mapping facade modules required')
    if type(vars(public).get('__file__'))is not str or not 0<len(vars(public)['__file__'])<=4096:
        raise ValueError('native Mapping facade file metadata required')
    facade_path=Path(vars(public)['__file__']).resolve(strict=True)
    if state is not None:
        if state['modules'].get('collections.abc')!=(public,facade_path):
            raise ValueError('Mapping facade missing from genuine source phase')
        facade_raw=state['files'][facade_path][0]
    else:facade_raw,_file_identity=_PIN_READ_SOURCE_FN(facade_path)
    facade_body=b'from _collections_abc import *\nfrom _collections_abc import __all__\nfrom _collections_abc import _CallableGenericAlias'
    if facade_raw.replace(b'\r\n',b'\n').strip()!=facade_body:
        raise ValueError('closed original Mapping facade source required')
    sources['collections.abc']=dict(module='collections.abc',source_path_sha256=hashlib.sha256(str(facade_path).encode()).hexdigest(),
        source_bytes_sha256=hashlib.sha256(facade_raw).hexdigest(),byte_count=len(facade_raw))
    factory=rows['requests.structures:CaseInsensitiveDict.__iter__']['function']
    generators=[code for code in factory.__code__.co_consts if type(code)is types.CodeType
        and code.co_name=='<genexpr>'and code.co_qualname=='CaseInsensitiveDict.__iter__.<locals>.<genexpr>']
    if len(generators)!=1 or generators[0].co_freevars:
        raise ValueError('unique closed source-born header iterator Code required')
    encoder=_PIN_CODEC_CLASS();generator_sha256=encoder.digest(generators[0],code=True).hex()
    manifest=dict(kind='closed_original_session_header_mapping_v3',schema_version=1,
        roles={key:dict(source_module=row['source_module'],qualname=row['qualname'],manifest=row['binding'].manifest,
            manifest_sha256=row['binding'].sha256)for key,row in rows.items()},sources=sources,
        generator=dict(module='requests.structures',qualname=generators[0].co_qualname,
            factory='requests.structures:CaseInsensitiveDict.__iter__',code_sha256=generator_sha256),
        callsite=dict(module='ccxt.base.exchange',qualname='Exchange.prepare_request_headers',
            source_role='ccxt.base.exchange:Exchange.prepare_request_headers',pc_ranges=[list(item)for item in ranges]),
        global_dependencies_verified=False,owner_state_verified=False,source_authority_verified=False)
    return dict(rows=rows,manifest=manifest,generator_code=generators[0],pc_ranges=ranges,
        private_module=private,facade_module=public,abc_module=_PIN_HEADER_ABC_MODULE,abc_meta=_PIN_HEADER_ABC_META)


def disabled_debug_source_data(token):
    """One disabled SDK debug chain; never a general logging/property grant."""
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('logging source guard changed')
    _guard()
    if not _codec_current()or not _qualification_current():raise ValueError('original logging source codec required')
    state=None if token is None else _state(token)
    if state is not None and state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
        raise ValueError('explicit logging participant phase required')
    specs=(('logging','Logger.debug'),('logging','Logger.isEnabledFor'),('logging','Logger.getEffectiveLevel'),
        ('logging','_acquireLock'),('logging','_releaseLock'),('logging','Manager.disable'),('ccxt.base.exchange','Exchange.fetch'))
    rows={};sources={};cache={}
    for module_name,name in specs:
        if(_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
                or _header_phase_role.__globals__ is not globals()):raise ValueError('logging role dispatch changed')
        module,function=_PIN_HEADER_ROLE(module_name,name)
        if(type(function)is not types.FunctionType or type(function.__module__)is not str
                or type(function.__qualname__)is not str or type(function.__name__)is not str
                or function.__module__!=module_name or function.__qualname__!=name
                or function.__name__!=name.rsplit('.',1)[-1]or function.__globals__ is not vars(module)
                or function.__closure__ is not None or function.__kwdefaults__ is not None):raise ValueError('native logging callable required')
        if module_name=='logging'and function.__defaults__ is not None:raise ValueError('original logging defaults required')
        path=Path(module.__file__).resolve(strict=True)
        if type(function.__code__.co_filename)is not str or Path(function.__code__.co_filename).resolve(strict=True)!=path:
            raise ValueError('logging callable outside defining source')
        if state is not None:
            if(module_name,name)not in state['role_paths']or state['modules'].get(module_name)!=(module,path):
                raise ValueError('logging role lacks genuine source endpoint')
            raw,root=state['files'][path];key=state['compile_data'][path][1];compiled=state['compiled']
        else:
            raw,_identity=_PIN_READ_SOURCE_FN(path);key,root=_PIN_SOURCE_COMPILE(path,raw,cache);compiled=cache
        if(module_name,name)==('logging','Manager.disable'):
            lines=raw.replace(b'\r\n',b'\n').splitlines()
            needle=[b'    @property',b'    def disable(self):',b'        return self._disable']
            positions=[i+1 for i in range(len(lines)-2)if lines[i:i+3]==needle]
            codes=_PIN_SOURCE_OCCURRENCES(key,root,name)
            selected=[code for code in codes if len(positions)==1 and code.co_firstlineno==positions[0]
                and code.co_argcount==1 and code.co_varnames==('self',)and not code.co_freevars]
            if len(codes)!=2 or len(selected)!=1:raise ValueError('exact source-decorated logging getter required')
            counterpart=types.FunctionType(selected[0],vars(module),function.__name__)
            binding=_PIN_FREEZE_FN(function)
            if binding.manifest['code_sha256']!=_PIN_FREEZE_FN(counterpart).manifest['code_sha256']:
                raise ValueError('actual logging getter differs from source')
        else:
            original,binding=_PIN_LOADED_CHECK(module_name,name,module,function,path,key,root,compiled,_PIN_FREEZE_FN,name)
            if original is not function:raise ValueError('logging source alias differs')
        if not binding.matches(function):raise ValueError('logging callable changed after description')
        rows[module_name+':'+name]=dict(function=function,binding=binding)
        sources[module_name]=dict(module=module_name,source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
            source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
        if state is not None:state['seen'].add((module_name,name))
        if module_name=='ccxt.base.exchange':
            lines=raw.replace(b'\r\n',b'\n').splitlines()
            codes=_PIN_SOURCE_OCCURRENCES(key,root,name)
            if len(codes)!=1 or codes[0].co_code!=function.__code__.co_code:
                raise ValueError('unique original SDK fetch source Code required')
            method_lines={line for _start,_end,line in codes[0].co_lines()if line is not None}
            positions={i+1 for i,line in enumerate(lines)
                if i+1 in method_lines and line.lstrip().startswith(b'self.logger.debug(')}
            if len(positions)!=2:
                raise ValueError('two original SDK debug callsites required')
            ranges=tuple((a,b)for a,b,line in codes[0].co_lines()if line in positions)
            if not ranges:raise ValueError('original SDK logging Source-PC required')
    manifest=dict(kind='closed_original_disabled_sdk_debug_v3',schema_version=1,
        roles={key:dict(manifest=row['binding'].manifest,manifest_sha256=row['binding'].sha256)for key,row in rows.items()},
        sources=sources,pc_ranges=[list(item)for item in ranges],
        global_dependencies_verified=False,owner_state_verified=False,source_authority_verified=False)
    return dict(rows=rows,manifest=manifest,pc_ranges=ranges,module=sys.modules['logging'])


def transport_debug_source_data(token):
    """Three HTTPS debug parents as transport-class Code DATA, not callables.

    _make_request's timeout token never enters freeze_function or a surrogate.
    Actual default tuple/member identities are retained privately and checked
    live; no individual descendant/default/global authority is issued.
    """
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('transport logging source guard changed')
    _guard()
    if not _codec_current()or not _qualification_current():raise ValueError('original transport logging codec required')
    state=None if token is None else _state(token)
    if state is not None and state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
        raise ValueError('explicit transport logging source phase required')
    rows={};sources={};cache={};parents={}
    specs=(('HTTPConnectionPool','_get_conn'),('HTTPSConnectionPool','_new_conn'),('HTTPConnectionPool','_make_request'))
    module_name='urllib3.connectionpool'
    for owner_name,name in specs:
        qualname=owner_name+'.'+name
        if _header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE:
            raise ValueError('transport logging source role dispatch changed')
        module,function=_PIN_HEADER_ROLE(module_name,qualname);namespace=vars(module)
        if(type(module)is not types.ModuleType or any(type(key)is not str for key in namespace)
                or type(namespace.get(owner_name))is not type or type(function)is not types.FunctionType
                or type(function.__module__)is not str or type(function.__qualname__)is not str
                or type(function.__name__)is not str or function.__module__!=module_name
                or function.__qualname__!=qualname or function.__name__!=name
                or function.__globals__ is not namespace or function.__closure__ is not None
                or function.__kwdefaults__ is not None or type(module.__file__)is not str
                or type(function.__code__.co_filename)is not str):raise ValueError('native exact transport logging parent required')
        code=function.__code__
        path=Path(module.__file__).resolve(strict=True)
        if Path(code.co_filename).resolve(strict=True)!=path:raise ValueError('transport parent outside original source')
        if state is not None:
            if state['modules'].get(module_name)!=(module,path)or(module_name,qualname)not in state['role_paths']:
                raise ValueError('transport logging parent lacks original source endpoint')
            raw,root=state['files'][path];source_key=state['compile_data'][path][1]
        else:
            raw,_identity=_PIN_READ_SOURCE_FN(path);source_key,root=_PIN_SOURCE_COMPILE(path,raw,cache)
        codes=_PIN_SOURCE_OCCURRENCES(source_key,root,qualname)
        if(len(codes)!=1 or type(codes[0])is not types.CodeType
                or type(code.co_firstlineno)is not int
                or code.co_firstlineno!=codes[0].co_firstlineno):raise ValueError('one source-bound transport parent Code required')
        # The existing immutable Code encoder does not describe a Callable or
        # its defaults. Fresh original source Code and actual Code must agree.
        code_sha=_PIN_CODEC_CLASS().digest(code,code=True).hex()
        if code_sha!=_PIN_CODEC_CLASS().digest(codes[0],code=True).hex():raise ValueError('transport parent differs from original Code')
        defaults=function.__defaults__;sentinel=namespace.get('_DEFAULT_TIMEOUT')
        expected=(None,)if name=='_get_conn'else None if name=='_new_conn'else(None,None,None,sentinel,False,None,True,True,True)
        if(expected is None and defaults is not None or expected is not None and
                (type(defaults)is not tuple or len(defaults)!=len(expected)or any(a is not b for a,b in zip(defaults,expected)))):
            raise ValueError('exact original transport parent default references required')
        lines=raw.replace(b'\r\n',b'\n').splitlines();method_lines={line for _a,_b,line in codes[0].co_lines()if line is not None}
        positions={i+1 for i,line in enumerate(lines)if i+1 in method_lines and line.lstrip().startswith(b'log.debug(')}
        if len(positions)!=1:raise ValueError('one original HTTPS parent debug call required')
        ranges=tuple((a,b)for a,b,line in codes[0].co_lines()if line in positions and a<b)
        if not ranges:raise ValueError('original HTTPS debug Source-PC required')
        rows[qualname]=dict(function=function,code=code,namespace=namespace,owner=namespace[owner_name],name=name,
            defaults=defaults,default_refs=()if defaults is None else tuple(defaults),sentinel=sentinel,ranges=ranges,
            filename=code.co_filename)
        parents[qualname]=dict(code_sha256=code_sha,pc_ranges=[list(pair)for pair in ranges])
        sources[module_name]=dict(module=module_name,source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
            source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
    manifest=dict(kind='closed_original_HTTPS_disabled_debug_parent_Code_DATA_v1',schema_version=1,
        parents=parents,
        sources=sources,descendant_global_dependencies_verified=False,descendant_defaults_verified=False,
        individual_descendant_qualification=False,source_authority_verified=False)
    for row in rows.values():
        function=row['function']
        if (function.__code__ is not row['code'] or function.__defaults__ is not row['defaults']
                or function.__kwdefaults__ is not None or vars(row['owner']).get(row['name']) is not function):
            raise ValueError('transport parent changed before publication')
    if state is not None:
        state['data_seen'].update((module_name,qualname)for qualname in rows)
    return dict(module=module,namespace=namespace,rows=rows,manifest=manifest)


def transport_header_source_data(*, consumer):
    """Private source coordinates for the exact Requests-to-HTTPS header handoff."""
    if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE):
        raise ValueError('original transport header source guard changed')
    _guard()
    if not _codec_current() or not _qualification_current():
        raise ValueError('original transport header source codec changed')
    abc = sys.modules.get('abc')
    public = sys.modules.get('collections.abc')
    meta = _PIN_HEADER_ABC_META
    if (abc is not _PIN_HEADER_ABC_MODULE or type(abc) is not types.ModuleType
            or vars(abc).get('ABCMeta') is not meta or type(meta) is not type
            or meta.__getattribute__ is not type.__getattribute__ or meta.__call__ is not type.__call__
            or type(public) is not types.ModuleType):
        raise ValueError('original transport header Mapping metaclass and facade required')
    # The source compiler and the observed frame use the same pinned interpreter.
    # A source-born no-value return gives the actual two-byte word without a magic opcode.
    reference = (lambda: None).__code__
    return_word = reference.co_code[-2:]
    if reference.co_consts != (None,) or len(reference.co_code) != 4 or return_word[1] != 0:
        raise ValueError('original no-value return instruction differs')
    specs = (
        ('urlopen', 'urllib3.connectionpool', 'HTTPConnectionPool', 'urlopen',
         (b'headers = headers.copy()', b'response = self._make_request(')),
        ('make_request', 'urllib3.connectionpool', 'HTTPConnectionPool', '_make_request',
         (b'conn.request(',)),
        ('pinned_request', 'config.native_tls_policy', '_PinnedHTTPSConnection', 'request',
         (b'return super().request(*args,**kwargs)',)),
        ('request', 'urllib3.connection', 'HTTPConnection', 'request',
         (b'header_keys = frozenset(to_str(k.lower()) for k in headers)', b'for header, value in headers.items():')),
        ('copy', 'requests.structures', 'CaseInsensitiveDict', 'copy', ()),
        ('items', '_collections_abc', 'Mapping', 'items', ()),
        ('items_iter', '_collections_abc', 'ItemsView', '__iter__', ()),
        ('adapter_send', 'requests.adapters', 'HTTPAdapter', 'send',
         (b'return self.build_response(request, resp)',)),
        ('build_response', 'requests.adapters', 'HTTPAdapter', 'build_response',
         (b'response.encoding = get_encoding_from_headers(response.headers)', b'return response')),
        ('session_send', 'requests.sessions', 'Session', 'send',
         (b'r = adapter.send(request, **kwargs)', b'history = [resp for resp in gen]',
          b'r._next = next(', b'return r')),
        ('redirects', 'requests.sessions', 'SessionRedirectMixin', 'resolve_redirects',
         (b'url = self.get_redirect_target(resp)',)),
        ('redirect_target', 'requests.sessions', 'SessionRedirectMixin', 'get_redirect_target',
         (b'if resp.is_redirect:', b'location = resp.headers["location"]')),
        ('redirect_property', 'requests.models', 'Response', 'is_redirect',
         (b'return "location" in self.headers and self.status_code in REDIRECT_STATI',)),
        ('encoding', 'requests.utils', None, 'get_encoding_from_headers',
         (b'content_type = headers.get("content-type")',)),
        ('mapping_get', '_collections_abc', 'Mapping', 'get', (b'return self[key]',)),
        ('mapping_contains', '_collections_abc', 'Mapping', '__contains__', (b'self[key]',)),
    )
    if consumer:
        specs += (
            ('pinned_session_send', 'config.native_tls_policy', '_PinnedSession', 'send',
             (b'return super().send(request,**kwargs)',)),
            ('session_request', 'requests.sessions', 'Session', 'request',
             (b'resp = self.send(prep, **send_kwargs)', b'return resp')),
            ('exchange_fetch', 'ccxt.base.exchange', 'Exchange', 'fetch',
             (b'response = self.session.request(',
              b'http_response = self.on_rest_response(http_status_code, http_status_text, url, method, headers, response.text, request_headers, request_body)',
              b'response.raise_for_status()', b'return json_response')),
            ('response_text', 'requests.models', 'Response', 'text', ()),
            ('response_status', 'requests.models', 'Response', 'raise_for_status', ()),
            ('exchange_fetch2', 'ccxt.base.exchange', 'Exchange', 'fetch2',
             (b"response = self.fetch(request['url'], request['method'], request['headers'], request['body'])",)),
            ('raw_response_closed', 'urllib3.response', 'HTTPResponse', 'closed', ()),
            ('market_sort_by', 'ccxt.base.exchange', 'Exchange', 'sort_by',
             (b'return sorted(array, key=lambda k: k[key] if k[key] is not None else default, reverse=descending)',)),
            ('market_set_markets', 'ccxt.base.exchange', 'Exchange', 'set_markets',
             (b"marketValues = self.sort_by(self.to_array(markets), 'spot', True, True)",
              b"baseCurrencies = self.sort_by(baseCurrencies, 'code', False, '')",
              b"quoteCurrencies = self.sort_by(quoteCurrencies, 'code', False, '')",
              b"sortedCurrencies = self.sort_by(resultingCurrencies, 'code')")),
            ('market_load_markets', 'ccxt.base.exchange', 'Exchange', 'load_markets',
             (b'return self.set_markets(markets, currencies)',)),
            ('market_parse_ohlcvs', 'ccxt.base.exchange', 'Exchange', 'parse_ohlcvs',
             (b'sorted = self.sort_by(results, 0)',)),
            ('market_parse_order_book', 'ccxt.base.exchange', 'Exchange', 'parse_order_book',
             (b"'bids': self.sort_by(bids, 0, True),",
              b"'asks': self.sort_by(asks, 0),")),
        )
    rows = {}
    cache = {}
    raw_by_path = {}
    lines_by_path = {}
    sort_calls = {
        'market_sort_by': (b'sorted(', (32,)),
        'market_set_markets': (b'self.sort_by(', (108, 1742, 1782, 2428)),
        'market_load_markets': (b'self.set_markets(', (346,)),
        'market_parse_ohlcvs': (b'self.sort_by(', (156,)),
        'market_parse_order_book': (b'self.sort_by(', (180, 214)),
    }
    for key, module_name, owner_name, member, markers in specs:
        module = sys.modules.get(module_name)
        namespace = vars(module) if type(module) is types.ModuleType else {}
        owner = module if owner_name is None else namespace.get(owner_name)
        mapping = module_name == '_collections_abc'
        owner_meta = types.ModuleType if owner_name is None else meta if mapping or key in ('copy', 'raw_response_closed') else type
        if (type(owner) is not owner_meta
                or (mapping and (public is module or vars(public).get(owner_name) is not owner))):
            raise ValueError('exact original transport header owner and facade required')
        slot = vars(owner).get(member)
        if key in ('response_text', 'response_status') and (owner.__bases__ != (object,)
                or owner.__getattribute__ is not object.__getattribute__
                or owner.__setattr__ is not object.__setattr__):
            raise ValueError('exact original Response attribute owner required')
        owner_bridge = None
        if key == 'raw_response_closed':
            io_module = sys.modules.get('io')
            io_owner = vars(io_module).get('IOBase') if type(io_module) is types.ModuleType else None
            raw_base = namespace.get('BaseHTTPResponse')
            if (namespace.get('io') is not io_module or type(io_owner) is not meta
                    or type(raw_base) is not meta or owner.__bases__ != (raw_base,)
                    or raw_base.__bases__ != (io_owner,)
                    or owner.__getattribute__ is not object.__getattribute__
                    or owner.__setattr__ is not object.__setattr__):
                raise ValueError('exact original urllib3 IOBase response owner required')
            owner_bridge = (io_module, io_owner, raw_base)
        if key in ('redirect_property', 'response_text', 'raw_response_closed'):
            if (builtins.property is not _PIN_PROPERTY or type(slot) is not _PIN_PROPERTY
                    or slot.fset is not None or slot.fdel is not None):
                raise ValueError('exact original Response property required')
            function = slot.fget
        elif key == 'market_sort_by':
            if (builtins.staticmethod is not _PIN_STATICMETHOD or type(slot) is not _PIN_STATICMETHOD
                    or _PIN_STATICMETHOD.__flags__ & ((1 << 8) | (1 << 9)) != (1 << 8)):
                raise ValueError('exact original CCXT sort_by static descriptor required')
            function = slot.__func__
        else:
            function = slot
        expected_module = 'collections.abc' if mapping else module_name
        qualname = member if owner_name is None else owner_name + '.' + member
        if (type(function) is not types.FunctionType or type(function.__name__) is not str
                or type(function.__qualname__) is not str or type(function.__module__) is not str
                or function.__name__ != member or function.__qualname__ != qualname
                or function.__module__ != expected_module or function.__globals__ is not namespace
                or type(namespace.get('__name__')) is not str or namespace['__name__'] != expected_module
                or type(namespace.get('__file__')) is not str or type(function.__code__.co_filename) is not str):
            raise ValueError('exact native transport header callable required')
        closure = function.__closure__
        if key in ('pinned_request', 'pinned_session_send'):
            if (function.__code__.co_freevars != ('__class__',) or type(closure) is not tuple
                    or len(closure) != 1 or closure[0].cell_contents is not owner):
                raise ValueError('exact original TLS class cell required')
        elif closure is not None:
            raise ValueError('unexpected native transport header closure')
        path = Path(namespace['__file__']).resolve(strict=True)
        filename = function.__code__.co_filename
        if not (module_name == '_collections_abc' and filename == '<frozen _collections_abc>'):
            if Path(filename).resolve(strict=True) != path:
                raise ValueError('transport header callable source path changed')
        if path not in raw_by_path:
            raw, _identity = _PIN_READ_SOURCE_FN(path)
            source_key, source_root = _PIN_SOURCE_COMPILE(path, raw, cache)
            raw_by_path[path] = (raw, source_key, source_root)
        raw, source_key, source_root = raw_by_path[path]
        codes = _PIN_SOURCE_OCCURRENCES(source_key, source_root, qualname)
        if len(codes) != 1 or type(codes[0]) is not types.CodeType:
            raise ValueError('unique original transport header Code required')
        loaded = function.__code__
        if filename == '<frozen _collections_abc>':
            actual, binding = _PIN_LOADED_CHECK(expected_module, qualname, module, function, path,
                                               source_key, source_root, cache, _PIN_FREEZE_FN, qualname)
            if actual is not function or not binding.matches(function):
                raise ValueError('frozen transport mapping Code differs from original source')
        elif (_PIN_CODEC_CLASS().digest(loaded, code=True) != _PIN_CODEC_CLASS().digest(codes[0], code=True)
                or loaded.co_firstlineno != codes[0].co_firstlineno):
            raise ValueError('transport header Code differs from original source')
        ranges = []
        key_generator = None
        if markers:
            lines = lines_by_path.get(path)
            if lines is None:
                lines = raw.replace(b'\r\n', b'\n').splitlines()
                lines_by_path[path] = lines
            line_count = lines.__len__()
            method_lines = {line for _, _, line in codes[0].co_lines()
                            if line is not None and 1 <= line <= line_count}
            ordered_lines = [line for line in method_lines]
            ordered_lines.sort()
            method_markers = [(line, lines[line - 1].split(b'#', 1)[0].strip())
                              for line in ordered_lines]
        for ordinal, marker in enumerate(markers):
            positions = [line for line, spelling in method_markers if spelling == marker]
            if len(positions) != (2 if key == 'redirects' else 1):
                raise ValueError('exact original transport header Source-PC required')
            code = codes[0]
            if key == 'exchange_fetch2':
                # Keep exactly the original CALL span, including its cache words.
                line = positions[0]
                content = lines[line - 1].rstrip()
                column = content.index(b'self.fetch(')
                ranges.append(tuple((2 * pc, 2 * pc + 2) for pc, span in enumerate(code.co_positions())
                                    if span == (line, line, column, len(content))))
            elif key in sort_calls:
                prefix, pcs = sort_calls[key]
                pc = pcs[ordinal]
                line = positions[0]
                content = lines[line - 1].rstrip()
                span = (line, line, content.index(prefix), len(content.rstrip(b',')))
                positions_by_pc = tuple(code.co_positions())
                if positions_by_pc[pc // 2:pc // 2 + 4] != (span,) * 4:
                    raise ValueError('exact original CCXT sort CALL Source-PC required')
                ranges.append(((pc, pc + 8),))
            elif key == 'exchange_fetch' and marker == markers[1]:
                # Only the original attribute-load span can invoke the text getter.
                line = positions[0]
                column = lines[line - 1].index(b'response.text')
                ranges.append(tuple((2 * pc, 2 * pc + 2) for pc, span in enumerate(code.co_positions())
                                    if span == (line, line, column, column + len(b'response.text'))))
            else:
                ranges.append(tuple((a, b) for a, b, line in code.co_lines()
                                    if line in positions and a < b))
            if key == 'request' and marker == markers[0]:
                generators = [code for code in loaded.co_consts
                              if type(code) is types.CodeType and code.co_name == '<genexpr>'
                              and code.co_firstlineno == positions[0]]
                if len(generators) != 1:
                    raise ValueError('unique original urllib3 header-key generator required')
                key_generator = generators[0]
            if not ranges[-1]:
                raise ValueError('original transport header Source-PC absent')
        return_pcs = ()
        if key == 'market_sort_by':
            nested = [[child for child in parent.co_consts if type(child) is types.CodeType
                       and child.co_qualname == 'Exchange.sort_by.<locals>.<lambda>']
                      for parent in (codes[0], loaded)]
            if any(len(items) != 1 for items in nested):
                raise ValueError('unique original CCXT sort-key Code required')
            expected, key_generator = nested[0][0], nested[1][0]
            if (key_generator.co_firstlineno != expected.co_firstlineno
                    or key_generator.co_freevars != ('default', 'key')
                    or key_generator.co_argcount != 1 or key_generator.co_varnames != ('k',)
                    or _PIN_CODEC_CLASS().digest(key_generator, code=True) != _PIN_CODEC_CLASS().digest(expected, code=True)):
                raise ValueError('original CCXT sort-key Code differs from source')
            return_pcs = (40, 22, 26)
        elif key == 'request':
            code = codes[0]
            if not code.co_consts or code.co_consts[0] is not None:
                raise ValueError('original request no-value return constant required')
            return_pcs = tuple(pc for pc in range(0, len(code.co_code), 2)
                               if code.co_code[pc:pc + 2] == return_word)
            if not return_pcs:
                raise ValueError('normal original request return Source-PC required')
        elif key == 'response_status':
            code = codes[0]
            none_slots = tuple(i for i, value in enumerate(code.co_consts) if value is None)
            return_pcs = tuple(pc for pc in range(0, len(code.co_code), 2)
                               if code.co_code[pc] == return_word[0] and code.co_code[pc + 1] in none_slots)
            if len(none_slots) != 1 or len(return_pcs) != 1:
                raise ValueError('normal original Response status return Source-PC required')
        defaults = function.__defaults__
        sentinel = namespace.get('_DEFAULT_TIMEOUT')
        expected_defaults = {
            'urlopen': (None, None, None, True, True, sentinel, None, None, False, None, True, True),
            'make_request': (None, None, None, sentinel, False, None, True, True, True),
            'request': (None, None),
            'adapter_send': (False, None, True, None, None),
            'session_request': (None, None, None, None, None, None, None, True, None, None, None, None, None, None),
            'exchange_fetch': ('GET', None, None),
            'redirects': (False, None, True, None, None, False),
            'mapping_get': (None,),
            'market_sort_by': (False, 0),
            'market_set_markets': (None,),
            'market_parse_ohlcvs': (None, '1m', None, None, False),
            'market_parse_order_book': (None, 'bids', 'asks', 0, 1, 2),
        }.get(key)
        if key == 'market_load_markets':
            if (type(defaults) is not tuple or len(defaults) != 2 or defaults[0] is not False
                    or type(defaults[1]) is not dict or defaults[1]):
                raise ValueError('exact original CCXT load_markets defaults required')
            expected_defaults = defaults
        if key == 'exchange_fetch2':
            if (type(defaults) is not tuple or len(defaults) != 6
                    or type(defaults[0]) is not str or defaults[0] != 'public'
                    or type(defaults[1]) is not str or defaults[1] != 'GET'
                    or type(defaults[2]) is not dict or defaults[2]
                    or defaults[3] is not None or defaults[4] is not None
                    or type(defaults[5]) is not dict or defaults[5]):
                raise ValueError('exact original ccxt fetch2 defaults required')
            expected_defaults = defaults
        expected_keywords = dict(chunked=False, preload_content=True, decode_content=True,
                                 enforce_content_length=True) if key == 'request' else None
        keywords = function.__kwdefaults__
        if ((expected_defaults is None and defaults is not None)
                or (expected_defaults is not None and (type(defaults) is not tuple
                    or len(defaults) != len(expected_defaults)
                    or any(a is not b for a, b in zip(defaults, expected_defaults))))
                or (expected_keywords is None and keywords is not None)
                or (expected_keywords is not None and (type(keywords) is not dict
                    or set(keywords) != set(expected_keywords)
                    or any(keywords[name] is not value for name, value in expected_keywords.items())))):
            raise ValueError('original transport header defaults changed')
        # The frozen implementation advertises the public module label;
        # its defining globals still belong to the private registry slot.
        rows[key] = dict(module=module, module_key=module_name, module_label=expected_module,
                         facade=public if mapping else None, namespace=namespace,
                         owner=owner, owner_name=owner_name, owner_bridge=owner_bridge,
                         member=member, slot=slot, function=function,
                         code=loaded, closure=closure, defaults=defaults, keywords=keywords,
                         keyword_refs=tuple(expected_keywords.items()) if expected_keywords else (),
                         sentinel=sentinel, ranges=tuple(ranges), key_generator=key_generator,
                         return_pcs=return_pcs, source_sha256=hashlib.sha256(raw).hexdigest())
    return rows


def _transport_debug_bank_policy(value,first,second):
    """Explicit transport logging v4; old SDK and old boundary kinds stay exact."""
    from trading import original_futures_market_capture as market
    from trading.native_training_qualification import _origin
    if(type(value)is not dict or any(type(key)is not str for key in dict.__iter__(value))or set(value)!={'kind','parent','counts','parent_counts','calls','returns','complete_calls',
            'same_frame_call_return_join','original_pool_adapter_join_verified','individual_descendant_qualification','source_authority_verified'}
            or type(value['kind'])is not str or value['kind']!='original_owned_HTTPS_disabled_debug_class_v1'
            or value['same_frame_call_return_join']is not True or value['original_pool_adapter_join_verified']is not True
            or value['individual_descendant_qualification']is not False or value['source_authority_verified']is not False):
        raise ValueError('exact original transport logging class observation required')
    allowed={'Logger.debug','Logger.isEnabledFor','Logger.getEffectiveLevel','_acquireLock','_releaseLock','Manager.disable'}
    counts=value['counts']
    if(type(counts)is not dict or any(type(key)is not str or key not in allowed for key in counts)
            or any(type(value[key])is not int or not 0<=value[key]<=8192*128 for key in('calls','returns','complete_calls'))
            or value['calls']!=value['returns']):raise ValueError('closed transport logging occurrence totals required')
    observed=0
    for count in counts.values():
        if(type(count)is not dict or any(type(key)is not str for key in dict.__iter__(count))or set(count)!={'call','return_count'}or type(count['call'])is not int
                or type(count['return_count'])is not int or not 0<count['call']==count['return_count']<=8192*128):
            raise ValueError('balanced actual transport logging occurrences required')
        observed+=count['call']
    if observed!=value['calls']or counts.get('Logger.debug',{}).get('call',0)!=value['complete_calls']:
        raise ValueError('transport logging complete count differs')
    role_calls={role:count['call']for role,count in counts.items()}
    complete=value['complete_calls'];misses=role_calls.get('_acquireLock',0)
    if(role_calls.get('Logger.debug',0)!=complete or role_calls.get('Logger.isEnabledFor',0)!=complete
            or role_calls.get('_releaseLock',0)!=misses or role_calls.get('Manager.disable',0)!=misses
            or not 0<=role_calls.get('Logger.getEffectiveLevel',0)<=misses<=complete):
        raise ValueError('complete original HTTPS disabled logging occurrence counts required')
    parents=value['parent_counts'];allowed_parents={'HTTPConnectionPool._get_conn','HTTPSConnectionPool._new_conn','HTTPConnectionPool._make_request'}
    if(type(parents)is not dict or any(type(key)is not str or key not in allowed_parents for key in parents)):
        raise ValueError('closed original HTTPS logging parent counts required')
    total=0
    for count in parents.values():
        if(type(count)is not dict or any(type(key)is not str for key in dict.__iter__(count))or set(count)!={'call','return_count'}or type(count['call'])is not int
                or type(count['return_count'])is not int or not 0<count['call']==count['return_count']<=8192*128):
            raise ValueError('same-frame original HTTPS debug parent required')
        total+=count['call']
    if total!=value['complete_calls']:raise ValueError('HTTPS parent count differs from debug roots')
    parent=value['parent'];head=vars(market).get('_transport_debug_reader_current')
    if(type(head)is not types.FunctionType or type(head.__name__)is not str or type(head.__module__)is not str
            or type(head.__qualname__)is not str or head.__name__!='_transport_debug_reader_current'
            or head.__module__!='trading.original_futures_market_capture'or head.__qualname__!='_transport_debug_reader_current'
            or head.__globals__ is not vars(market)):raise ValueError('native transport logging reader required')
    reader,binding=_origin('trading.original_futures_market_capture','_transport_debug_reader_current')
    if reader is not head or not reader(parent)or not binding.matches(reader):raise ValueError('fresh transport logging Source-PC reader required')
    for phase in(first,second):
        entries=[entry for entry in phase['entries']if entry['module']=='urllib3.connectionpool']
        source=parent['sources']['urllib3.connectionpool']
        if(len(entries)!=1 or source!=dict(module='urllib3.connectionpool',source_path_sha256=entries[0]['source_path_sha256'],
                source_bytes_sha256=entries[0]['start_bytes_sha256'],byte_count=entries[0]['byte_count'])
                or entries[0]['start_bytes_sha256']!=entries[0]['end_bytes_sha256']):raise ValueError('transport logging source differs from genuine endpoint')
    return value


def cookie_clear_source_data(token):
    """Only original SDK -> own Session jar clear-all, never cookie contents."""
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('cookie source guard changed')
    _guard()
    if not _codec_current()or not _qualification_current():raise ValueError('original cookie source codec required')
    state=None if token is None else _state(token)
    if state is not None and state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
        raise ValueError('explicit cookie-clear participant source phase required')
    rows={};sources={};cache={}
    for module_name,name in(('http.cookiejar','CookieJar.clear'),('ccxt.base.exchange','Exchange.fetch')):
        if(_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
                or _header_phase_role.__globals__ is not globals()):raise ValueError('cookie source role dispatch changed')
        module,function=_PIN_HEADER_ROLE(module_name,name)
        if(type(module)is not types.ModuleType or type(vars(module).get('__file__'))is not str
                or type(function)is not types.FunctionType or type(function.__module__)is not str
                or type(function.__qualname__)is not str or type(function.__name__)is not str
                or function.__module__!=module_name or function.__qualname__!=name or function.__name__!=name.rsplit('.',1)[-1]
                or function.__globals__ is not vars(module)or function.__closure__ is not None or function.__kwdefaults__ is not None):
            raise ValueError('native original cookie-clear callable required')
        if module_name=='http.cookiejar'and(type(function.__defaults__)is not tuple or len(function.__defaults__)!=3
                or any(value is not None for value in function.__defaults__)):raise ValueError('original clear-all defaults required')
        path=Path(module.__file__).resolve(strict=True)
        if type(function.__code__.co_filename)is not str or Path(function.__code__.co_filename).resolve(strict=True)!=path:
            raise ValueError('cookie callable outside defining source')
        if state is not None:
            if(module_name,name)not in state['role_paths']or state['modules'].get(module_name)!=(module,path):
                raise ValueError('cookie role lacks genuine source endpoint')
            raw,root=state['files'][path];key=state['compile_data'][path][1];compiled=state['compiled']
        else:
            raw,_identity=_PIN_READ_SOURCE_FN(path);key,root=_PIN_SOURCE_COMPILE(path,raw,cache);compiled=cache
        original,binding=_PIN_LOADED_CHECK(module_name,name,module,function,path,key,root,compiled,_PIN_FREEZE_FN,name)
        if original is not function or not binding.matches(function):raise ValueError('original cookie function changed')
        rows[module_name+':'+name]=dict(function=function,binding=binding)
        sources[module_name]=dict(module=module_name,source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
            source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
        if state is not None:state['seen'].add((module_name,name))
        if module_name=='ccxt.base.exchange':
            codes=_PIN_SOURCE_OCCURRENCES(key,root,name)
            if len(codes)!=1 or codes[0].co_code!=function.__code__.co_code:raise ValueError('unique original SDK fetch source required')
            lines=raw.replace(b'\r\n',b'\n').splitlines();method_lines={line for _a,_b,line in codes[0].co_lines()if line is not None}
            positions={i+1 for i,line in enumerate(lines)if i+1 in method_lines and line.strip()==b'self.session.cookies.clear()'}
            if len(positions)!=1:raise ValueError('unique original SDK no-argument cookie clear callsite required')
            ranges=tuple((a,b)for a,b,line in codes[0].co_lines()if line in positions)
            if not ranges:raise ValueError('original SDK clear-all Source-PC required')
    requests_module=sys.modules.get('requests.cookies')
    if(type(requests_module)is not types.ModuleType or any(type(key)is not str for key in vars(requests_module))
            or type(vars(requests_module).get('__file__'))is not str or not 0<len(vars(requests_module)['__file__'])<=4096):
        raise ValueError('native Requests cookie class source module required')
    path=Path(vars(requests_module)['__file__']).resolve(strict=True)
    if state is not None:
        if state['modules'].get('requests.cookies')!=(requests_module,path):raise ValueError('Requests jar class missing genuine source endpoint')
        raw=state['files'][path][0]
    else:raw,_identity=_PIN_READ_SOURCE_FN(path)
    sources['requests.cookies']=dict(module='requests.cookies',source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
        source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
    manifest=dict(kind='closed_original_sdk_cookie_clear_all_v3',schema_version=1,
        roles={key:dict(manifest=row['binding'].manifest,manifest_sha256=row['binding'].sha256)for key,row in rows.items()},
        sources=sources,pc_ranges=[list(item)for item in ranges],arguments_all_none=True,
        global_dependencies_verified=False,owner_state_verified=False,source_authority_verified=False)
    return dict(rows=rows,manifest=manifest,pc_ranges=ranges,requests_module=requests_module,http_module=sys.modules['http.cookiejar'])


def direct_market_roles(exchange,participants=False):
    """Derive only direct group/SDK roles; other readers stay legacy.

    The caller binds this preflight to the source-checked phase implementation.
    No returned role list itself grants source or receipt authority.
    """
    from trading import original_futures_market_capture as market
    if not _market_roster_current():raise ValueError('original market source roster changed')
    from trading.original_futures_public_capture import _source_receiver
    from trading.native_training_qualification import _origin
    receiver_fn,receiver_binding=_origin('trading.original_futures_public_capture','_source_receiver')
    if _source_receiver is not receiver_fn or not receiver_binding.matches(receiver_fn):
        raise ValueError('original source receiver alias required')
    receiver, _local, _generation, _resolver, _resolver_sha = _source_receiver(exchange)
    roles = [(market.__name__, name) for name in market._OWN_HEADS]
    roles.extend((('trading.original_persistence_receipts','canonical'),
        ('trading.original_persistence_receipts','digest'),
        ('trading.original_futures_runtime_capture','_sample'),
        ('trading.original_futures_runtime_capture','_interval'),
        ('trading.original_futures_runtime_capture','_leaf'),
        ('trading.original_futures_public_capture','_source_receiver'),
        ('trading.original_futures_public_capture','_market_source_transport'),
        ('bot_utils.funding_schedule','_bitget_transport_role'),
        ('ccxt.base.exchange','Exchange.safe_market')))
    if type(participants)is not bool:raise ValueError('explicit participant roster option required')
    if participants:
        shape,shape_binding=_origin('trading.original_futures_market_capture','_participant_sdk_names')
        if market._participant_sdk_names is not shape or not shape_binding.matches(shape):raise ValueError('original participant metadata closure required')
        names=shape(receiver)
    else:names=market._SDK_NAMES+market._PARSER_HEADS
    for name in names:
        actual = getattr(receiver, name, None)
        function = actual.__func__ if type(actual) is types.MethodType else actual
        if type(actual) is types.MethodType and actual.__self__ is not receiver:
            raise ValueError('original SDK receiver required')
        if type(function) is not types.FunctionType:
            raise ValueError('original SDK function required')
        role = (function.__module__, function.__qualname__)
        if role == ('ccxt.binance', 'binance.safe_market'):
            continue  # original class-cell resolver remains legacy
        if role[0] not in ('ccxt.base.exchange','ccxt.binance','ccxt.binanceusdm',
                           'ccxt.base.decimal_to_precision'):
            raise ValueError('closed original SDK cohort required')
        roles.append(role)
    if participants:
        roles.extend(('urllib3.connectionpool',name)for name in('HTTPConnectionPool._get_conn','HTTPSConnectionPool._new_conn','HTTPConnectionPool._make_request'))
        roles.append(('http.cookiejar','CookieJar.clear'))
        roles.extend(('logging',name)for name in('Logger.debug','Logger.isEnabledFor','Logger.getEffectiveLevel','_acquireLock','_releaseLock','Manager.disable'))
        roles.extend(('urllib.parse',name)for name in('urlencode','quote_plus','quote','quote_from_bytes'))
        roles.extend(('_collections_abc',name)for name in('Mapping.keys','MappingView.__init__','KeysView.__iter__'))
        roles.extend(('requests.structures','CaseInsensitiveDict.'+name)for name in('__iter__','__getitem__'))
        roles.append(('ccxt.base.exchange','Exchange.fetch2'))
        roles.append(('ccxt.base.types','Entry.__get__'))
        roles.extend((module,name)for module,name in(
            ('config.exchange_config','_maybe_refresh_exchange_clock'),('config.exchange_config','resync_time_difference'),
            ('config.exchange_config','is_clock_skew_error'),('bot_utils.api_budget','try_consume_api_call'),
            ('bot_utils.api_budget','record_api_error')))
    roles.extend(('ccxt.base.precise', 'Precise.' + name) for name in market._PRECISE_HEADS)
    return tuple(dict.fromkeys(roles))



def phase_urlencode_code(token):
    """One source-default expression; no surrogate or shared-codec exception."""
    if not _qualification_current():raise ValueError('original source qualifier changed')
    function=phase_participant_data(token,'urllib.parse','urlencode')
    state=_state(token);path=state['role_paths'][('urllib.parse','urlencode')]
    raw,root=state['files'][path];bound=state['compile_data'][path]
    signature=b"def urlencode(query, doseq=False, safe='', encoding=None, errors=None,\n              quote_via=quote_plus):"
    normalized=raw.replace(b'\r\n',b'\n')
    if normalized.count(signature)!=1:raise ValueError('original urlencode source default expression required')
    matches=_PIN_SOURCE_OCCURRENCES(bound[1],root,'urlencode')
    if len(matches)!=1 or type(matches[0])is not types.CodeType or matches[0].co_freevars:
        raise ValueError('unique original urlencode source code required')
    lines=normalized.splitlines()
    if b'\n'.join(lines[matches[0].co_firstlineno-1:matches[0].co_firstlineno+1])!=signature:
        raise ValueError('urlencode source signature belongs to another occurrence')
    state.setdefault('special_code_roles',set()).add(('urllib.parse','urlencode'))
    reference=dict(module='urllib.parse',source_path_sha256=hashlib.sha256(str(path).encode()).hexdigest(),
        source_bytes_sha256=hashlib.sha256(raw).hexdigest(),byte_count=len(raw))
    return function,matches[0],reference


def participant_phase(token):
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('source guard changed')
    state=_state(token)
    _caller('trading.original_futures_market_capture',
        '_NativeTrace.__enter__'if state['phase']=='PRE'else'_market_post',inspect.currentframe().f_back)
    if state['seen']or state.get('participant_policy')is not None:raise ValueError('participant mode must precede all resolution')
    state['participant_policy']='phase_endpoint_executed_participants_v2';state['data_seen']=set()


def _header_bank_policy(bank,first,second):
    """Join this closed header source catalogue to both genuine endpoints."""
    from trading import original_futures_market_capture as market
    from trading.native_training_qualification import _origin
    from trading.original_runtime_capture import _loaded_manifest
    head=vars(market).get('_header_manifest_native')
    if(type(head)is not types.FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_market_capture'
            or head.__qualname__!='_header_manifest_native'or head.__name__!='_header_manifest_native'
            or head.__globals__ is not vars(market)):
        raise ValueError('native header manifest validator required')
    validator,binding=_origin('trading.original_futures_market_capture','_header_manifest_native')
    if validator is not head or not validator(bank)or not binding.matches(validator):
        raise ValueError('closed native header manifest tree required')
    if(set(bank)!=set(('kind','schema_version','roles','sources','generator','callsite',
            'global_dependencies_verified','owner_state_verified','source_authority_verified'))
            or bank.get('kind')!='closed_original_session_header_mapping_v3'
            or type(bank.get('schema_version'))is not int or bank['schema_version']!=1
            or any(bank.get(key)is not False for key in('global_dependencies_verified','owner_state_verified','source_authority_verified'))):
        raise ValueError('closed source-only header protocol manifest required')
    specs=(('_collections_abc','Mapping.keys'),('_collections_abc','MappingView.__init__'),
        ('_collections_abc','KeysView.__iter__'),
        ('requests.structures','CaseInsensitiveDict.__iter__'),('requests.structures','CaseInsensitiveDict.__getitem__'),
        ('ccxt.base.exchange','Exchange.prepare_request_headers'))
    if type(bank['roles'])is not dict or set(bank['roles'])!={module+':'+name for module,name in specs}:
        raise ValueError('exact complete header Mapping role bank required')
    if type(bank['sources'])is not dict or set(bank['sources'])!={'_collections_abc','collections.abc','requests.structures','ccxt.base.exchange'}:
        raise ValueError('defining Mapping/facade/SDK source catalogue required')
    for module,name in specs:
        row=bank['roles'][module+':'+name]
        expected='collections.abc'if module=='_collections_abc'else module
        if(type(row)is not dict or set(row)!={'source_module','qualname','manifest','manifest_sha256'}
                or row['source_module']!=module or row['qualname']!=name
                or _loaded_manifest(row['manifest'])!=row['manifest_sha256']
                or row['manifest']['callable_role']!={'module':expected,'qualname':name}):
            raise ValueError('original header method double-description manifest required')
        for phase in(first,second):
            if [module,name]not in phase.get('qualified_roles',[]):
                raise ValueError('header method lacks original PRE/POST source qualification')
    for module,source in bank['sources'].items():
        if type(source)is not dict or set(source)!={'module','source_path_sha256','source_bytes_sha256','byte_count'}or source['module']!=module:
            raise ValueError('exact header source reference required')
        for phase in(first,second):
            entries=[entry for entry in phase['entries']if entry['module']==module]
            if(len(entries)!=1 or source!=dict(module=module,source_path_sha256=entries[0]['source_path_sha256'],
                    source_bytes_sha256=entries[0]['start_bytes_sha256'],byte_count=entries[0]['byte_count'])
                    or entries[0]['start_bytes_sha256']!=entries[0]['end_bytes_sha256']):
                raise ValueError('header source reference differs from genuine source endpoint')
            if module=='collections.abc'and(phase.get('source_only_modules')not in(['collections.abc'],['collections.abc','requests.cookies'])or entries[0]['roles']):
                raise ValueError('exact source-only facade endpoint required')
    generator=bank['generator'];callsite=bank['callsite']
    if(type(generator)is not dict or set(generator)!={'module','qualname','factory','code_sha256'}
            or generator['module']!='requests.structures'or generator['qualname']!='CaseInsensitiveDict.__iter__.<locals>.<genexpr>'
            or generator['factory']!='requests.structures:CaseInsensitiveDict.__iter__'
            or type(generator['code_sha256'])is not str or len(generator['code_sha256'])!=64
            or any(char not in'0123456789abcdef'for char in generator['code_sha256'])):
        raise ValueError('exact source-born original header iterator required')
    if(type(callsite)is not dict or set(callsite)!={'module','qualname','source_role','pc_ranges'}
            or callsite['module']!='ccxt.base.exchange'or callsite['qualname']!='Exchange.prepare_request_headers'
            or callsite['source_role']!='ccxt.base.exchange:Exchange.prepare_request_headers'
            or type(callsite['pc_ranges'])is not list or not 0<len(callsite['pc_ranges'])<=128
            or any(type(item)is not list or len(item)!=2 or any(type(value)is not int for value in item)
                or not 0<=item[0]<item[1]<=1048576 for item in callsite['pc_ranges'])):
        raise ValueError('source-compiled exact original session.headers update PC required')
    return bank


def _disabled_debug_bank_policy(bank,first,second):
    from trading import original_futures_market_capture as market
    from trading.native_training_qualification import _origin
    from trading.original_runtime_capture import _loaded_manifest
    head=vars(market).get('_header_manifest_native')
    if(type(head)is not types.FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_market_capture'
            or head.__qualname__!='_header_manifest_native'or head.__name__!='_header_manifest_native'
            or head.__globals__ is not vars(market)):raise ValueError('native logging manifest validator required')
    validator,binding=_origin('trading.original_futures_market_capture','_header_manifest_native')
    if validator is not head or not validator(bank)or not binding.matches(validator):raise ValueError('closed native logging manifest required')
    if(set(bank)!={'kind','schema_version','roles','sources','pc_ranges','global_dependencies_verified','owner_state_verified','source_authority_verified'}
            or bank['kind']!='closed_original_disabled_sdk_debug_v3'or type(bank['schema_version'])is not int or bank['schema_version']!=1
            or any(bank[key]is not False for key in('global_dependencies_verified','owner_state_verified','source_authority_verified'))):
        raise ValueError('exact disabled SDK debug source bank required')
    specs=('Logger.debug','Logger.isEnabledFor','Logger.getEffectiveLevel','_acquireLock','_releaseLock','Manager.disable')
    expected={'logging:'+name for name in specs}|{'ccxt.base.exchange:Exchange.fetch'}
    if type(bank['roles'])is not dict or set(bank['roles'])!=expected:raise ValueError('complete exact disabled logging role bank required')
    for key,row in bank['roles'].items():
        module,name=key.split(':',1)
        if(type(row)is not dict or set(row)!={'manifest','manifest_sha256'}
                or _loaded_manifest(row['manifest'])!=row['manifest_sha256']
                or row['manifest']['callable_role']!={'module':module,'qualname':name}):raise ValueError('original logging double description required')
        if any([module,name]not in phase['qualified_roles']for phase in(first,second)):
            raise ValueError('logging role lacks genuine PRE/POST source qualifier')
    if type(bank['sources'])is not dict or set(bank['sources'])!={'logging','ccxt.base.exchange'}:raise ValueError('exact logging/SDK source references required')
    for module,source in bank['sources'].items():
        for phase in(first,second):
            entries=[entry for entry in phase['entries']if entry['module']==module]
            if(len(entries)!=1 or source!=dict(module=module,source_path_sha256=entries[0]['source_path_sha256'],
                    source_bytes_sha256=entries[0]['start_bytes_sha256'],byte_count=entries[0]['byte_count'])
                    or entries[0]['start_bytes_sha256']!=entries[0]['end_bytes_sha256']):raise ValueError('logging source reference differs from genuine endpoint')
    if(type(bank['pc_ranges'])is not list or not 0<len(bank['pc_ranges'])<=128
            or any(type(item)is not list or len(item)!=2 or any(type(value)is not int for value in item)
                or not 0<=item[0]<item[1]<=1048576 for item in bank['pc_ranges'])):raise ValueError('source-compiled SDK debug PCs required')
    return bank


def _cookie_clear_bank_policy(bank,first,second):
    from trading import original_futures_market_capture as market
    from trading.native_training_qualification import _origin
    from trading.original_runtime_capture import _loaded_manifest
    head=vars(market).get('_header_manifest_native')
    if(type(head)is not types.FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_market_capture'
            or head.__qualname__!='_header_manifest_native'or head.__name__!='_header_manifest_native'
            or head.__globals__ is not vars(market)):raise ValueError('native cookie manifest validator required')
    validator,binding=_origin('trading.original_futures_market_capture','_header_manifest_native')
    if validator is not head or not validator(bank)or not binding.matches(validator):raise ValueError('bounded native cookie manifest required')
    if(set(bank)!={'kind','schema_version','roles','sources','pc_ranges','arguments_all_none','global_dependencies_verified','owner_state_verified','source_authority_verified'}
            or bank['kind']!='closed_original_sdk_cookie_clear_all_v3'or type(bank['schema_version'])is not int or bank['schema_version']!=1
            or bank['arguments_all_none']is not True or any(bank[key]is not False for key in('global_dependencies_verified','owner_state_verified','source_authority_verified'))):
        raise ValueError('exact SDK clear-all source bank required')
    if type(bank['roles'])is not dict or set(bank['roles'])!={'http.cookiejar:CookieJar.clear','ccxt.base.exchange:Exchange.fetch'}:
        raise ValueError('exact SDK/clear-all role bank required')
    for key,row in bank['roles'].items():
        module,name=key.split(':',1)
        if(type(row)is not dict or set(row)!={'manifest','manifest_sha256'}or _loaded_manifest(row['manifest'])!=row['manifest_sha256']
                or row['manifest']['callable_role']!={'module':module,'qualname':name}
                or any([module,name]not in phase['qualified_roles']for phase in(first,second))):
            raise ValueError('clear-all role lacks original PRE/POST description/source')
    if type(bank['sources'])is not dict or set(bank['sources'])!={'http.cookiejar','ccxt.base.exchange','requests.cookies'}:
        raise ValueError('exact jar class/SDK/source catalogue required')
    for module,source in bank['sources'].items():
        for phase in(first,second):
            entries=[entry for entry in phase['entries']if entry['module']==module]
            if(len(entries)!=1 or source!=dict(module=module,source_path_sha256=entries[0]['source_path_sha256'],
                    source_bytes_sha256=entries[0]['start_bytes_sha256'],byte_count=entries[0]['byte_count'])
                    or entries[0]['start_bytes_sha256']!=entries[0]['end_bytes_sha256']):raise ValueError('jar source reference differs from genuine endpoint')
            if module=='requests.cookies'and(phase.get('source_only_modules')!=['collections.abc','requests.cookies']or entries[0]['roles']):
                raise ValueError('exact Requests class-source-only endpoint required')
    if(type(bank['pc_ranges'])is not list or not 0<len(bank['pc_ranges'])<=128
            or any(type(item)is not list or len(item)!=2 or any(type(value)is not int for value in item)
                or not 0<=item[0]<item[1]<=1048576 for item in bank['pc_ranges'])):raise ValueError('original SDK clear Source-PC required')
    return bank


def _participant_transport_policy(boundary,transport,first,second,market,digest):
    """Validate transport delegation within the original participant checks."""
    old_boundary_keys=set(('kind','direct_descendant_calls','named_bank_profiles_sha256',
        'named_targets_and_own_receivers_prepost_verified','descendant_global_dependencies_verified','descendant_defaults_verified'))
    new_boundary_kind='unchanged_original_named_transport_bank_with_request_mapping_v2'
    uri_boundary_kind='unchanged_original_named_transport_bank_with_request_shared_protocol_v3'
    debug_boundary_kind='unchanged_original_named_transport_bank_with_shared_debug_v4'
    if(type(boundary)is not dict or any(type(key)is not str for key in dict.__iter__(boundary))or type(boundary.get('kind'))is not str
            or boundary['kind']not in('unchanged_original_named_transport_bank_v1',new_boundary_kind,uri_boundary_kind,debug_boundary_kind)
            or set(boundary)!=(old_boundary_keys|{'shared_header_mapping'}if boundary['kind']==new_boundary_kind else
                old_boundary_keys|{'shared_protocol_roles'}if boundary['kind']==uri_boundary_kind else
                old_boundary_keys|{'shared_protocol_roles','transport_disabled_debug'}if boundary['kind']==debug_boundary_kind else old_boundary_keys)
            or type(boundary.get('direct_descendant_calls'))is not int
            or not 0<=boundary['direct_descendant_calls']<=8192*128
            or boundary.get('named_bank_profiles_sha256')!=digest(transport)
            or boundary.get('named_targets_and_own_receivers_prepost_verified')is not True
            or boundary.get('descendant_global_dependencies_verified')is not False
            or boundary.get('descendant_defaults_verified')is not False):
        raise ValueError('exact unchanged transport class boundary required')
    if boundary['kind']==debug_boundary_kind:_transport_debug_bank_policy(boundary['transport_disabled_debug'],first,second)
    if boundary['kind']in(new_boundary_kind,uri_boundary_kind,debug_boundary_kind):
        uri_variant=boundary['kind']in(uri_boundary_kind,debug_boundary_kind)
        shared=boundary['shared_protocol_roles'if uri_variant else'shared_header_mapping']
        if(type(shared)is not dict or any(type(key)is not str for key in dict.__iter__(shared))or set(shared)!={'kind','parent','counts','calls','returns','same_frame_call_return_join',
                'original_parent_own_session_verified','individual_descendant_qualification','source_authority_verified'}
                or type(shared.get('kind'))is not str or shared['kind']!=('original_owned_prepare_request_shared_protocol_class_v2'if uri_variant else'original_owned_prepare_request_shared_mapping_class_v1')
                or shared['same_frame_call_return_join']is not True or shared['original_parent_own_session_verified']is not True
                or shared['individual_descendant_qualification']is not False or shared['source_authority_verified']is not False
                or type(shared['calls'])is not int or type(shared['returns'])is not int
                or not 0<=shared['calls']==shared['returns']<=8192*128):
            raise ValueError('closed Requests shared-role class observation required')
        parent=shared['parent'];counts=shared['counts']
        # Native-only structure before fresh Source/helper dispatch. This does
        # not claim individual Mapping.items/helper/global/default qualification.
        from trading.native_training_qualification import _origin
        head=vars(market).get('_header_manifest_native')
        if(type(head)is not types.FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                or type(head.__name__)is not str or head.__module__!='trading.original_futures_market_capture'
                or head.__qualname__!='_header_manifest_native'or head.__name__!='_header_manifest_native'
                or head.__globals__ is not vars(market)):raise ValueError('native Requests observation shape guard required')
        validator,vbinding=_origin('trading.original_futures_market_capture','_header_manifest_native')
        if validator is not head or not validator(parent)or not vbinding.matches(validator):raise ValueError('native Requests parent manifest required')
        if(set(parent)!={'kind','module','qualname','parent_profile_sha256','source_sha256','pc_ranges',
                'descendant_global_dependencies_verified','descendant_defaults_verified','source_authority_verified'}
                or parent['kind']!='closed_original_requests_header_parent_v3'or parent['module']!='requests.sessions'
                or parent['qualname']!='Session.prepare_request'or parent['parent_profile_sha256']!=transport.get('session.prepare_request')
                or parent['source_sha256']!=transport.get('whole_source.requests.sessions')
                or any(parent[key]is not False for key in('descendant_global_dependencies_verified','descendant_defaults_verified','source_authority_verified'))):
            raise ValueError('Requests parent differs from the unchanged named transport bank')
        ranges=parent['pc_ranges']
        if(type(ranges)is not list or not 0<len(ranges)<=128 or any(type(pair)is not list or len(pair)!=2
                or any(type(n)is not int for n in pair)or not 0<=pair[0]<pair[1]<=1048576 for pair in ranges)):
            raise ValueError('closed original Requests Source-PC ranges required')
        allowed={'_collections_abc:Mapping.keys','_collections_abc:MappingView.__init__','_collections_abc:KeysView.__iter__',
            'requests.structures:CaseInsensitiveDict.__iter__','requests.structures:CaseInsensitiveDict.__getitem__','header_genexpr'}
        if uri_variant:allowed.update('urllib.'+name for name in('urlencode','quote_plus','quote','quote_from_bytes'))
        if(type(counts)is not dict or len(counts)>len(allowed)or any(type(key)is not str or key not in allowed for key in dict.__iter__(counts))):
            raise ValueError('closed shared Requests role counts required')
        observed=0
        for count in counts.values():
            if(type(count)is not dict or any(type(key)is not str for key in dict.__iter__(count))or set(count)!={'call','return_count'}or type(count['call'])is not int
                    or type(count['return_count'])is not int or not 0<count['call']==count['return_count']<=8192*128):
                raise ValueError('same-frame shared Requests CALL/RETURN counts required')
            observed+=count['call']
        if observed!=shared['calls']:raise ValueError('shared Requests observation total differs')
        head=vars(market).get('_requests_mapping_reader_current')
        if(type(head)is not types.FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                or type(head.__name__)is not str or head.__module__!='trading.original_futures_market_capture'
                or head.__qualname__!='_requests_mapping_reader_current'or head.__name__!='_requests_mapping_reader_current'
                or head.__globals__ is not vars(market)):raise ValueError('native Requests parent reader required')
        reader,rbinding=_origin('trading.original_futures_market_capture','_requests_mapping_reader_current')
        if reader is not head or not reader(parent)or not rbinding.matches(reader):raise ValueError('fresh original Requests parent/Source-PC reader join required')


def _participant_policy(facts,first,second):
    from trading.original_persistence_receipts import digest
    from trading import original_futures_market_capture as market
    value=facts.get('participants')
    if(type(value)is not dict or value.get('kind')!='phase_endpoint_executed_participants_v2'
            or value.get('same_frame_call_return_join')is not True
            or value.get('full_double_description_outside_callback')is not True
            or value.get('actual_occurrence_own_tls_slot_checks')is not True
            or value.get('suppressed_bootstrap_qualified')is not True
            or value.get('between_endpoints_unchanged_verified')is not False
            or value.get('successful_check_cache_used')is not False
            or value.get('source_authority_verified')is not False
            or type(value.get('event_count'))is not int or not 0<value['event_count']<=8192*128
            or type(value.get('event_chain_sha256'))is not str or len(value['event_chain_sha256'])!=64):
        raise ValueError('complete original participant proof required')
    qualified=value.get('qualified');bootstrap=value.get('bootstrap')
    if(type(qualified)is not dict or not 0<len(qualified)<=512
            or type(bootstrap)is not dict or not 0<len(bootstrap)<=512):
        raise ValueError('original participant/bootstrap roster missing')
    profiles=value.get('bootstrap_profiles');source=facts.get('source_profiles')
    decoder=facts.get('native_json_decoding');transport=facts.get('transport_profiles')
    helper_keys=set(market._OWN_HEADS)|{'persistence.canonical','persistence.digest','runtime.sample',
        'runtime.interval','runtime.leaf','native.receiver','native.transport'}
    if(type(source)is not dict or set(source)!=helper_keys or type(decoder)is not dict
            or type(transport)is not dict or not transport or type(profiles)is not dict
            or set(profiles)!=set(('source','decoder','transport','urllib','header_mapping','disabled_debug','cookie_clear'))
            or profiles['source']!=source or profiles['decoder']!=decoder.get('loaded_prepost')
            or profiles['transport']!=transport):
        raise ValueError('complete unchanged source/decoder/transport bootstrap classes required')
    cookie_bank=_cookie_clear_bank_policy(profiles['cookie_clear'],first,second)
    cookie_observed=value.get('cookie_clear_observations')
    if(type(cookie_observed)is not dict or set(cookie_observed)!={'complete_calls','arguments_all_none','fresh_empty_dictionary_return_verified','source_authority_verified'}
            or type(cookie_observed['complete_calls'])is not int or not 0<=cookie_observed['complete_calls']<=8192*128
            or cookie_observed['arguments_all_none']is not True or cookie_observed['fresh_empty_dictionary_return_verified']is not True
            or cookie_observed['source_authority_verified']is not False):raise ValueError('actual SDK clear-all observations required')
    logging_bank=_disabled_debug_bank_policy(profiles['disabled_debug'],first,second)
    logging_observed=value.get('disabled_debug_observations')
    if(type(logging_observed)is not dict or set(logging_observed)!={'complete_calls','native_disabled_returns_verified','source_authority_verified'}
            or type(logging_observed['complete_calls'])is not int or not 0<=logging_observed['complete_calls']<=8192*128
            or logging_observed['native_disabled_returns_verified']is not True or logging_observed['source_authority_verified']is not False):
        raise ValueError('actual disabled SDK debug observations required')
    header_bank=_header_bank_policy(profiles['header_mapping'],first,second)
    header_observations=value.get('header_mapping_observations')
    if(type(header_observations)is not dict or set(header_observations)!={'complete_conversions','consumed_keys',
            'actual_own_session_headers_store_verified','actual_view_iterator_return_join','source_authority_verified'}
            or any(type(header_observations[key])is not int or not 0<=header_observations[key]<=8192*128
                for key in('complete_conversions','consumed_keys'))
            or header_observations['actual_own_session_headers_store_verified']is not True
            or header_observations['actual_view_iterator_return_join']is not True
            or header_observations['source_authority_verified']is not False):
        raise ValueError('closed actual header consumption observations required')
    covered={(entry['module'],name)for entry in first['entries']for name in entry['roles']}
    for row in source.values():
        if(type(row)is not dict or type(row.get('module'))is not str or type(row.get('qualname'))is not str
                or(row['module'],row['qualname'])not in covered):
            raise ValueError('source bootstrap role missing genuine source phase')
    helper=_PIN_PARTICIPANT_TRANSPORT
    if (_participant_transport_policy is not helper or helper.__code__ is not _PIN_PARTICIPANT_TRANSPORT_CODE
            or helper.__globals__ is not _PIN_PARTICIPANT_TRANSPORT_GLOBALS or helper.__defaults__ is not None
            or helper.__kwdefaults__ is not None or helper.__closure__ is not None):
        raise ValueError('original participant transport policy changed')
    helper(value.get('transport_class_delegation'),transport,first,second,market,digest)
    total=0;roles=set()
    for key,row in qualified.items():
        if(type(key)is not str or type(row)is not dict or type(row.get('calls'))is not int
                or type(row.get('returns'))is not int or not 0<row['calls']==row['returns']
                or type(row.get('module'))is not str or type(row.get('qualname'))is not str):
            raise ValueError('actual participant occurrence mismatch')
        total+=2*row['calls'];role=(row['module'],row['qualname']);roles.add(role)
        proof=row.get('proof')
        if type(proof)is not dict:raise ValueError('original participant qualification missing')
        if proof.get('kind')=='original_double_description_participant_v1':
            # Loaded manifest validation is delegated below through the same
            # original runtime contract; no DATA-only hash becomes authority.
            from trading.original_runtime_capture import _loaded_manifest
            if _loaded_manifest(proof.get('manifest'))!=proof.get('manifest_sha256'):
                raise ValueError('actual participant manifest mismatch')
        elif proof.get('kind')=='closed_original_urllib_urlencode_default_ref_v3':
            from trading.original_runtime_capture import _loaded_manifest
            from trading.original_persistence_receipts import digest
            manifest=proof.get('manifest')
            if(type(manifest)is not dict or set(manifest)!=set(('kind','schema_version','callable_role','python',
                    'code_sha256','source_reference','primitive_defaults','default_reference','kwdefaults_absent','closure_absent',
                    'global_dependencies_verified','owner_state_verified','source_authority_verified'))
                    or manifest.get('kind')!='closed_original_urllib_urlencode_default_ref_v3'
                    or type(manifest.get('schema_version'))is not int or manifest['schema_version']!=1
                    or manifest.get('callable_role')!={'module':'urllib.parse','qualname':'urlencode'}
                    or manifest.get('primitive_defaults')!=[False,'',None,None]
                    or type(manifest['primitive_defaults'][0])is not bool
                    or manifest.get('kwdefaults_absent')is not True or manifest.get('closure_absent')is not True
                    or manifest.get('global_dependencies_verified')is not False
                    or manifest.get('owner_state_verified')is not False or manifest.get('source_authority_verified')is not False
                    or type(manifest.get('code_sha256'))is not str or len(manifest['code_sha256'])!=64
                    or digest(manifest)!=proof.get('manifest_sha256')
                    or proof.get('entry_return_manifest_sha256')!=proof['manifest_sha256']):
                raise ValueError('complete exact urllib default-reference proof required')
            reference=manifest.get('default_reference')
            if(type(reference)is not dict or set(reference)!=set(('module','qualname','manifest_sha256','manifest'))
                    or reference.get('module')!='urllib.parse'or reference.get('qualname')!='quote_plus'
                    or _loaded_manifest(reference.get('manifest'))!=reference.get('manifest_sha256')
                    or reference['manifest']['callable_role']!={'module':'urllib.parse','qualname':'quote_plus'}
                    or reference['manifest']['python']!=manifest['python']):
                raise ValueError('original quote_plus referenced default proof required')
            if role!=('urllib.parse','urlencode')or any(['urllib.parse','urlencode']not in phase.get('special_code_roles',[])for phase in(first,second)):
                raise ValueError('urlencode original source/default-expression phase join missing')
            source_reference=manifest.get('source_reference')
            if(type(source_reference)is not dict or set(source_reference)!=set(('module','source_path_sha256','source_bytes_sha256','byte_count'))):
                raise ValueError('closed original urllib source reference required')
            for phase in(first,second):
                entries=[entry for entry in phase['entries']if entry['module']=='urllib.parse']
                if(len(entries)!=1 or source_reference!=dict(module='urllib.parse',
                        source_path_sha256=entries[0]['source_path_sha256'],
                        source_bytes_sha256=entries[0]['start_bytes_sha256'],byte_count=entries[0]['byte_count'])):
                    raise ValueError('urlencode exact source reference differs from genuine phase')
        elif proof.get('kind')=='original_closed_transport_prepost_binding_v1':
            if proof.get('profiles_sha256')!=digest(transport):raise ValueError('unchanged original transport proof differs')
            if 'closed_family'in proof:
                family=proof['closed_family'];hashes=proof.get('defaults_sha256')
                if(type(family)is not str or family not in('entry','nonce')
                        or proof.get('actual_receiver_cell_join')is not True
                        or proof.get('pre_call_return_post_defaults_verified')is not True
                        or type(hashes)is not list or len(hashes)!=2
                        or any(type(value)is not str or len(value)!=64
                            or any(char not in'0123456789abcdef'for char in value)for value in hashes)):
                    raise ValueError('original closed Entry/nonce occurrence proof missing')
        elif proof.get('kind')=='closed_original_sdk_cookie_clear_all_participant_v3':
            if(role!=('http.cookiejar','CookieJar.clear')or proof.get('bank_sha256')!=digest(cookie_bank)
                    or type(proof.get('complete_calls'))is not int or not 0<proof['complete_calls']==cookie_observed['complete_calls']==row['calls']
                    or proof.get('actual_sdk_own_jar_parent_join')is not True or proof.get('arguments_all_none')is not True
                    or proof.get('fresh_empty_dictionary_return_verified')is not True or proof.get('source_authority_verified')is not False):
                raise ValueError('actual original SDK no-argument cookie clear-all proof required')
        elif proof.get('kind')=='closed_original_disabled_sdk_debug_participant_v3':
            logging_role=proof.get('role')
            if(type(logging_role)is not str or 'logging:'+logging_role not in logging_bank['roles']
                    or role!=('logging',logging_role)or proof.get('bank_sha256')!=digest(logging_bank)
                    or type(proof.get('disabled_debug_returns'))is not int
                    or not 0<proof['disabled_debug_returns']==logging_observed['complete_calls']
                    or proof.get('actual_sdk_logger_parent_join')is not True or proof.get('native_disabled_returns_verified')is not True
                    or proof.get('source_authority_verified')is not False):raise ValueError('closed actual disabled SDK debug proof required')
        elif proof.get('kind')=='closed_original_session_header_participant_v3':
            header_role=proof.get('role')
            if type(header_role)is not str:raise ValueError('native closed header role required')
            expected=header_bank['roles'].get(header_role)
            if header_role=='header_genexpr':
                expected_role=('requests.structures','CaseInsensitiveDict.__iter__.<locals>.<genexpr>')
            elif expected is not None:
                expected_role=(expected['manifest']['callable_role']['module'],expected['qualname'])
            else:raise ValueError('role outside exact closed header Mapping protocol')
            if(role!=expected_role or header_role=='ccxt.base.exchange:Exchange.prepare_request_headers'
                    or proof.get('bank_sha256')!=digest(header_bank)
                    or type(proof.get('complete_conversions'))is not int
                    or not 0<proof['complete_conversions']==header_observations['complete_conversions']
                    or proof.get('actual_own_receiver_view_iterator_join')is not True
                    or proof.get('pre_call_return_post_verified')is not True
                    or proof.get('source_authority_verified')is not False or proof.get('owner_state_verified')is not False):
                raise ValueError('actual complete original own header Mapping proof required')
        elif proof.get('kind')not in ('closed_original_classcell_binding_v1','closed_original_native_whitespace_decoder_v1'):
            raise ValueError('unsupported participant qualification kind')
    if total!=value['event_count']:raise ValueError('participant occurrence ledger incomplete')
    header_rows=[row for row in qualified.values()if row['proof']['kind']=='closed_original_session_header_participant_v3']
    headers={row['proof']['role']:row for row in header_rows}
    if len(headers)!=len(header_rows):raise ValueError('duplicate header role proof')
    complete=header_observations['complete_conversions'];consumed=header_observations['consumed_keys']
    expected_counts={'_collections_abc:Mapping.keys':complete,'_collections_abc:MappingView.__init__':complete,
        'requests.structures:CaseInsensitiveDict.__iter__':complete,
        '_collections_abc:KeysView.__iter__':consumed+complete,'header_genexpr':consumed+complete,
        'requests.structures:CaseInsensitiveDict.__getitem__':consumed}
    if complete:
        if any((headers.get(role,{}).get('calls',0)!=count)for role,count in expected_counts.items()):
            raise ValueError('complete original header iterator/lookup occurrence counts required')
    elif headers or consumed:raise ValueError('header evidence without actual original conversion')
    cookie_rows=[row for row in qualified.values()if row['proof']['kind']=='closed_original_sdk_cookie_clear_all_participant_v3']
    if len(cookie_rows)!=(1 if cookie_observed['complete_calls']else 0):raise ValueError('unique actual cookie clear-all role required')
    log_rows=[row for row in qualified.values()if row['proof']['kind']=='closed_original_disabled_sdk_debug_participant_v3']
    log_counts={row['proof']['role']:row['calls']for row in log_rows}
    if len(log_counts)!=len(log_rows):raise ValueError('duplicate disabled logging role')
    complete=logging_observed['complete_calls'];misses=log_counts.get('_acquireLock',0)
    if(log_counts.get('Logger.debug',0)!=complete or log_counts.get('Logger.isEnabledFor',0)!=complete
            or log_counts.get('_releaseLock',0)!=misses or log_counts.get('Manager.disable',0)!=misses
            or not 0<=log_counts.get('Logger.getEffectiveLevel',0)<=misses<=complete):
        raise ValueError('actual complete disabled logging occurrence counts required')
    groups=value.get('closed_code_groups')
    if type(groups)is not list or len(groups)>32:raise ValueError('bounded closed code groups required')
    group_keys=set()
    for group in groups:
        if type(group)is not dict or set(group)!=set(('family','candidate_keys','observed_keys')):
            raise ValueError('closed code group shape differs')
        family=group['family'];keys=group['candidate_keys'];observed=group['observed_keys']
        if(type(family)is not str or family not in('entry','nonce')or type(keys)is not list or not 2<=len(keys)<=16
                or any(type(key)is not str or key not in bootstrap for key in keys)
                or len(set(keys))!=len(keys)or group_keys.intersection(keys)
                or type(observed)is not list or any(type(key)is not str for key in observed)
                or observed!=[key for key in keys if key in qualified]):
            raise ValueError('closed code group candidate/occurrence binding differs')
        expected=(('ccxt.base.types','Entry.__init__.<locals>.unbound_method')if family=='entry'else
            ('config.exchange_config','_install_nonce_selfheal.<locals>._fetch2_selfheal'))
        if any((bootstrap[key]['module'],bootstrap[key]['qualname'])!=expected for key in keys):
            raise ValueError('shared Code belongs to another family')
        group_keys.update(keys)
    for phase in (first,second):
        if phase.get('participant_policy')!='phase_endpoint_executed_participants_v2':
            raise ValueError('participant policy differs between genuine source endpoints')
    post_qualified={tuple(role)for role in second['qualified_roles']}
    for row in qualified.values():
        role=(row['module'],row['qualname'])
        if row['proof']['kind']=='original_double_description_participant_v1'and(row['module'].startswith('ccxt.')or row['module']=='urllib.parse')and role not in post_qualified:
            raise ValueError('actual SDK participant missing original POST source qualifier')
    return value


def begin_phase(phase, roles):
    if type(phase) is not str or phase not in ('PRE','POST'):raise ValueError('known source phase required')
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('source guard changed')
    guard_profiles=_guard()
    frame=inspect.currentframe().f_back
    _caller('trading.original_futures_market_capture', '_NativeTrace.__enter__' if phase == 'PRE' else '_market_post', frame)
    if phase == 'PRE':
        manager_frame=frame.f_back; outer=manager_frame.f_back if manager_frame else None
        _caller('trading.original_futures_market_capture','_OptionalNativeTrace.__enter__',manager_frame)
        manager=manager_frame.f_locals.get('self');native=frame.f_locals.get('self')
        if manager is None or manager.inner is not native or manager.owner is not native.owner or outer is None:
            raise ValueError('actual original native phase manager required')
        return _begin_phase_locked(phase, roles, guard_profiles, pre_scope=(outer, manager, native))
    else:
        outer=frame.f_back
        _caller('trading.original_futures_market_capture','_NativeTrace.__exit__',outer)
        native=outer.f_locals.get('self') if outer else None
        if (native is None or native.state is not frame.f_locals.get('state')
                or native.state.get('owner') is not native.owner):
            raise ValueError('same original native POST state required')
    return _begin_phase_locked(phase, roles, guard_profiles)


def _begin_phase_locked(phase, roles, guard_profiles=None, pre_scope=None):
    token = _Token(_SEAL)
    if (_OPENING is not _PIN_OPENING or _LIVE is not _PIN_LIVE or _LIVE_LOCK is not _PIN_LOCK
            or _collect_phase is not _PIN_COLLECT_PHASE
            or _collect_phase.__code__ is not _PIN_COLLECT_PHASE_CODE
            or _collect_phase.__globals__ is not globals() or _collect_phase.__defaults__ is not None
            or _collect_phase.__kwdefaults__ is not None or _collect_phase.__closure__ is not None):
        raise ValueError('original opening source phase bindings changed')
    admitted = collected = False

    def register():
        nonlocal admitted
        _PIN_REAP_RETIRED()
        if len(_PIN_LIVE)+len(_PIN_OPENING)>=_MAX_LIVE:
            raise ValueError('live source phase budget exceeded')
        admitted = True
        _PIN_OPENING[token]=0

    try:
        _PIN_REGISTRY_CALL(register)
        result = _PIN_COLLECT_PHASE(token,phase,roles,guard_profiles,pre_scope)
        collected = True
        return result
    finally:
        if admitted and not collected:
            # The collector can publish before an interrupted return.
            _PIN_RETIRE_PHASE(token)


def _read_opening_source(token,path,check_source_time):
    if (_read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE
            or _read_source.__globals__ is not _PIN_READ_SOURCE_GLOBALS
            or _read_source.__defaults__ is not None or _read_source.__kwdefaults__ is not None
            or _read_source.__closure__ is not None):
        raise ValueError('original source read helper changed')
    # Reserve the largest single read (including the overflow byte) before
    # releasing the lock. Replace it with the observed byte count before compile.
    check_source_time()
    limit=_LIMIT+1

    def reserve():
        _PIN_REAP_RETIRED()
        current=_PIN_OPENING[token]
        if sum(row['total'] for row in _PIN_LIVE.values())+sum(_PIN_OPENING.values())+limit>_MAX_LIVE_BYTES:
            raise ValueError('live source phase budget exceeded')
        _PIN_OPENING[token]=current+limit
        return current

    current = _PIN_REGISTRY_CALL(reserve)
    check_source_time()
    raw,identity=_PIN_READ_SOURCE_FN(path)
    check_source_time()
    total=current+len(raw)
    if total>_TOTAL:
        raise ValueError('source total byte budget exceeded')
    _PIN_REGISTRY_CALL(_PIN_OPENING.__setitem__, token, total)
    return raw,identity


def _collect_phase(token,phase,roles,guard_profiles,pre_scope):
    if (_read_opening_source is not _PIN_OPENING_SOURCE
            or _read_opening_source.__code__ is not _PIN_OPENING_SOURCE_CODE
            or _read_opening_source.__globals__ is not globals() or _read_opening_source.__defaults__ is not None
            or _read_opening_source.__kwdefaults__ is not None or _read_opening_source.__closure__ is not None):
        raise ValueError('original opening source reader changed')
    if type(phase) is not str or phase not in ('PRE','POST'):
        raise ValueError('known source phase required')
    if (type(roles) is not tuple or not 1 <= len(roles) <= 512
            or any(type(row) is not tuple or len(row) != 2
                   or any(type(item) is not str or not item or len(item) > 512 for item in row)
                   for row in roles) or len(set(roles)) != len(roles)):
        raise ValueError('bounded exact unique role roster required')
    from trading.native_training_qualification import _resolve
    files, role_paths, modules, source_paths, identities, total = {}, {}, {}, {}, {}, 0
    compiled, compile_data = {}, {}
    qualification = _PIN_QUALIFICATION_MODULE
    deadline = qualification._ORIGINAL_QUOTE_SOURCE_DEADLINE.get()

    def check_source_time():
        if deadline is not None:
            if time.monotonic is not _PIN_MONOTONIC:
                raise ValueError('original phase deadline clock changed')
            if _PIN_MONOTONIC() >= deadline:
                raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')

    def check_bound_source(function, *args):
        if deadline is None:
            return function(*args)
        check_source_time()
        lock = qualification._ORIGIN_SOURCE_COMPILES_LOCK
        depth = lock._recursion_count()
        try:
            remaining = deadline - _PIN_MONOTONIC()
            if remaining <= 0 or not lock.acquire(timeout=min(remaining, threading.TIMEOUT_MAX)):
                raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')
            check_source_time()
            result = function(*args)
        finally:
            # An interrupt can arrive after the native acquisition has gained a level.
            if lock._recursion_count() > depth:
                lock.release()
        check_source_time()
        return result

    # Authenticate the PRE scope from the same fresh Market-file read used by
    # the phase. No other module is resolved and no token is published first.
    scope_roles = ()
    scope_matches = 0
    if pre_scope is not None:
        scope_roles = tuple(('trading.original_futures_market_capture', name) for name in (
            '_PublicCallScope.__enter__', '_CatalogScope.__enter__',
        ))
        if phase != 'PRE' or any(role not in roles for role in scope_roles):
            raise ValueError('original PRE source scope roles required')
    ordered_roles = scope_roles + tuple(role for role in roles if role not in scope_roles) if scope_roles else roles
    for index, (module_name, name) in enumerate(ordered_roles):
        check_source_time()
        if (_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
                or _header_phase_role.__globals__ is not globals()):
            raise ValueError('original header role source dispatch changed')
        module, function = _PIN_HEADER_ROLE(module_name, name)
        if (type(function) is not types.FunctionType or type(function.__module__) is not str
            or type(function.__qualname__) is not str or type(function.__name__) is not str
            or function.__module__ != ('collections.abc'if module_name=='_collections_abc'else module_name)
                or function.__qualname__ != name or function.__globals__ is not vars(module)):
            raise ValueError('source role mismatch')
        if type(module.__file__) is not str or type(function.__code__.co_filename) is not str:
            raise ValueError('exact native source paths required')
        path_dispatch = False
        try:
            path_helper_ready = (_phase_file_path is _PIN_FILE_PATH_FN
                and _phase_file_path.__code__ is _PIN_FILE_PATH_CODE
                and _phase_file_path.__globals__ is _PIN_FILE_PATH_GLOBALS
                and _phase_file_path.__defaults__ is None and _phase_file_path.__kwdefaults__ is None
                and _phase_file_path.__closure__ is None)
        except NameError:
            path_helper_ready = False
        if path_helper_ready:
            path, path_dispatch = _phase_file_path(module, function, source_paths.get(module_name))
        else:
            path = Path(module.__file__).resolve(strict=True)
        canonical_code_path = (path_dispatch and type(function.__code__.co_filename) is str
                               and function.__code__.co_filename == str(path))
        if (not canonical_code_path and not(module_name=='_collections_abc'and function.__code__.co_filename=='<frozen _collections_abc>')
                and Path(function.__code__.co_filename).resolve(strict=True) != path):
            raise ValueError('source path mismatch')
        canonical_spelling = function.__code__.co_filename if canonical_code_path else None
        existing = modules.get(module_name)
        if existing is not None and existing != (module, path):
            raise ValueError('source phase module identity changed')
        modules[module_name] = (module, path)
        role_paths[(module_name, name)] = path
        if path not in files:
            if len(files) == 64:
                raise ValueError('source file budget exceeded')
            if (_read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE
                    or _read_source.__globals__ is not _PIN_READ_SOURCE_GLOBALS
                    or _read_source.__defaults__ is not None or _read_source.__kwdefaults__ is not None
                    or _read_source.__closure__ is not None):
                raise ValueError('original source read helper changed')
            raw, file_identity = _PIN_OPENING_SOURCE(token, path, check_source_time)
            identities[path] = file_identity
            total += len(raw)
            if total > _TOTAL:
                raise ValueError('source total byte budget exceeded')
            # One hash/compile lookup for these exact freshly read bytes.
            # The caller's mutable compiled map remains only an assertion.
            if (_qualification_current is not _PIN_Q_CHECK or _qualification_current.__code__ is not _PIN_Q_CHECK_CODE
                    or _qualification_current.__globals__ is not globals()
                    or _qualification_current.__defaults__ is not None or _qualification_current.__kwdefaults__ is not None
                    or _qualification_current.__closure__ is not None or not _qualification_current()
                    or vars(_PIN_QUALIFICATION_MODULE).get('compile',builtins.compile) is not _PIN_COMPILE
                    or type(raw) is not bytes):
                raise ValueError('original phase compile dispatch required')
            source_key, root = check_bound_source(_PIN_SOURCE_COMPILE, path, raw, compiled)
            if (type(source_key) is not tuple or len(source_key)!=3
                    or source_key[0] is not path or type(source_key[1]) is not str or len(source_key[1])!=64
                    or type(source_key[2]) is not int or source_key[2]!=sys.flags.optimize
                    or type(root) is not types.CodeType or root.co_filename!=str(path)
                    or compiled.get(path) is not root):
                raise ValueError('original phase compile DATA required')
            files[path] = (raw, root)
            compile_data[path] = (raw, source_key, root)
        if index < len(scope_roles):
            outer, manager, native = pre_scope
            if (_codec_current is not _PIN_CODEC_CHECK
                    or _codec_current.__code__ is not _PIN_CODEC_CHECK_CODE
                    or _qualification_current is not _PIN_Q_CHECK
                    or _qualification_current.__code__ is not _PIN_Q_CHECK_CODE
                    or not _codec_current() or not _qualification_current()):
                raise ValueError('original PRE scope loaded checker changed')
            freeze = vars(_PIN_CODEC_MODULE).get('freeze_function')
            if (freeze is not _PIN_FREEZE_FN or freeze.__code__ is not _PIN_FREEZE_CODE
                    or freeze.__globals__ is not _PIN_FREEZE_GLOBALS or freeze.__defaults__ is not None
                    or freeze.__closure__ is not None):
                raise ValueError('original PRE scope freeze function changed')
            defaults = freeze.__kwdefaults__
            if (type(defaults) is not dict or len(defaults) != 1
                    or type(next(iter(defaults))) is not str or next(iter(defaults)) != '_code_prefixes'
                    or next(iter(defaults.values())) is not None):
                raise ValueError('original PRE scope freeze defaults changed')
            _, source_key, root = compile_data[path]
            fn, binding = check_bound_source(
                _PIN_LOADED_CHECK, module_name, name, module, function, path, source_key,
                root, compiled, freeze, name,
            )
            if outer.f_code is fn.__code__ and outer.f_globals is fn.__globals__ and binding.matches(fn):
                scope_matches += 1
            if index + 1 == len(scope_roles):
                if scope_matches != 1:
                    raise ValueError('actual original native scope required')
                owner = outer.f_locals.get('self')
                if (owner is None or owner.manager is not manager
                        or owner.owner is not native.owner or owner.exchange is not native.exchange):
                    raise ValueError('actual original native scope required')
        file_identity = identities.get(path)
        if (file_identity is not None and canonical_spelling is not None
                and len is _PIN_LEN and len(canonical_spelling) <= 4096
                and type(module.__file__) is str and module.__file__ == canonical_spelling):
            source_paths[module_name] = (module, module.__file__, canonical_spelling, file_identity, path)
    source_only_modules=()
    if any(module_name=='_collections_abc'for module_name,_name in roles):
        check_source_time()
        # An alias facade is a real source file, not a fictitious function.
        # Register it before the existing per-phase/live-byte admission.
        facade=sys.modules.get('collections.abc')
        if(type(facade)is not types.ModuleType or type(vars(facade).get('__file__'))is not str
                or not 0<len(vars(facade)['__file__'])<=4096):
            raise ValueError('native Mapping facade source path required')
        facade_path=Path(vars(facade)['__file__']).resolve(strict=True)
        if facade_path not in files:
            if len(files)>=64 or _read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE:
                raise ValueError('bounded original facade source reader required')
            raw,identity=_PIN_OPENING_SOURCE(token,facade_path,check_source_time)
            if not _qualification_current():raise ValueError('original facade source compiler changed')
            source_key,root=check_bound_source(_PIN_SOURCE_COMPILE,facade_path,raw,compiled)
            total+=len(raw)
            if total>_TOTAL:raise ValueError('source total byte budget exceeded')
            files[facade_path]=(raw,root);identities[facade_path]=identity
            compile_data[facade_path]=(raw,source_key,root)
        modules['collections.abc']=(facade,facade_path);source_only_modules=('collections.abc',)
    if any(module_name=='http.cookiejar'for module_name,_name in roles):
        check_source_time()
        jar_module=sys.modules.get('requests.cookies')
        if(type(jar_module)is not types.ModuleType or any(type(key)is not str for key in vars(jar_module))or type(vars(jar_module).get('__file__'))is not str
                or not 0<len(vars(jar_module)['__file__'])<=4096):raise ValueError('native Requests jar class source path required')
        jar_path=Path(vars(jar_module)['__file__']).resolve(strict=True)
        if jar_path not in files:
            if(len(files)>=64 or _read_source is not _PIN_READ_SOURCE_FN or _read_source.__code__ is not _PIN_READ_SOURCE_CODE
                    or _read_source.__globals__ is not _PIN_READ_SOURCE_GLOBALS or _read_source.__defaults__ is not None
                    or _read_source.__kwdefaults__ is not None or _read_source.__closure__ is not None or not _qualification_current()):
                raise ValueError('bounded original Requests class-source reader required')
            raw,identity=_PIN_OPENING_SOURCE(token,jar_path,check_source_time)
            source_key,root=check_bound_source(_PIN_SOURCE_COMPILE,jar_path,raw,compiled)
            total+=len(raw)
            if total>_TOTAL:raise ValueError('source total byte budget exceeded')
            files[jar_path]=(raw,root);identities[jar_path]=identity;compile_data[jar_path]=(raw,source_key,root)
        modules['requests.cookies']=(jar_module,jar_path);source_only_modules=source_only_modules+('requests.cookies',)
    if types.MappingProxyType is not _PIN_MAPPING_PROXY:
        raise ValueError('original immutable phase path map required')
    check_source_time()
    def publish():
        if _PIN_OPENING.get(token)!=total:
            raise ValueError('original opening source phase charge differs')
        state = dict(actor=_actor(), phase=phase, roles=roles, role_paths=role_paths,
                            files=files, modules=modules, source_paths=types.MappingProxyType(source_paths), total=total, seen=set(), guard_profiles=guard_profiles,
                            compiled=compiled, compile_data=types.MappingProxyType(compile_data),
                            source_only_modules=source_only_modules)
        check_source_time()
        _PIN_LIVE[token] = state
        del _PIN_OPENING[token]
    _PIN_REGISTRY_CALL(publish)
    return token


def resolve_phase(token, module_name, name):
    if (builtins.type is not _PIN_TYPE or globals().get('type',_PIN_TYPE) is not _PIN_TYPE
            or builtins.vars is not _PIN_VARS or globals().get('vars',_PIN_VARS) is not _PIN_VARS
            or _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _state is not _PIN_STATE_FN or _state.__code__ is not _PIN_STATE_CODE
            or _actor is not _PIN_ACTOR_FN or _actor.__code__ is not _PIN_ACTOR_CODE
            or _codec_current is not _PIN_CODEC_CHECK or _codec_current.__code__ is not _PIN_CODEC_CHECK_CODE
            or _qualification_current is not _PIN_Q_CHECK or _qualification_current.__code__ is not _PIN_Q_CHECK_CODE
            or _classes_current is not _PIN_CLASSES_FN or _classes_current.__code__ is not _PIN_CLASSES_CODE
            or not _classes_current() or _LIVE is not _PIN_LIVE or _LIVE_LOCK is not _PIN_LOCK):
        raise ValueError('source guard changed')
    state = _state(token)
    if type(module_name) is not str or type(name) is not str:raise ValueError('exact native source role required')
    if (_limits_current is not _PIN_LIMITS_FN or _limits_current.__code__ is not _PIN_LIMITS_CODE
            or not _limits_current() or not _codec_current() or not _qualification_current()
            or _market_roster_current is not _PIN_MARKET_ROSTER or _market_roster_current.__code__ is not _PIN_MARKET_ROSTER_CODE
            or not _market_roster_current()):
        raise ValueError('original phase limits, codec or qualification aliases changed')
    role = (module_name, name)
    if role not in state['role_paths']:
        raise ValueError('role outside original source phase')
    from trading.native_training_qualification import _resolve, _origin_source_check
    import trading.native_training_qualification as qualification
    from trading.loaded_code_identity import freeze_function
    kwargs=freeze_function.__kwdefaults__
    if (qualification is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.native_training_qualification') is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.loaded_code_identity') is not _PIN_CODEC_MODULE
            or _resolve is not _PIN_RESOLVE_FN or _resolve.__code__ is not _PIN_RESOLVE_FN_CODE
            or _resolve.__globals__ is not _PIN_RESOLVE_FN_GLOBALS or _resolve.__defaults__ is not None
            or _resolve.__kwdefaults__ is not None or freeze_function is not _PIN_FREEZE_FN
            or freeze_function.__code__ is not _PIN_FREEZE_CODE or freeze_function.__globals__ is not _PIN_FREEZE_GLOBALS
            or freeze_function.__defaults__ is not None or type(kwargs) is not dict or len(kwargs)!=1
            or type(next(iter(kwargs))) is not str or next(iter(kwargs))!='_code_prefixes'
            or next(iter(kwargs.values())) is not None):
        raise ValueError('original phase resolve or codec defaults changed')
    if (vars(qualification).get('compile',builtins.compile) is not _PIN_COMPILE
            or _origin_source_check is not _PIN_CHECKER or qualification._ORIGIN_SOURCE_CHECK is not _PIN_CHECKER
            or qualification._ORIGIN_SOURCE_CHECK_CODE is not _PIN_CHECKER_CODE
            or qualification._ORIGIN_SOURCE_CHECK_GLOBALS is not _PIN_CHECKER_GLOBALS
            or _origin_source_check.__code__ is not _PIN_CHECKER_CODE
            or _origin_source_check.__globals__ is not _PIN_CHECKER_GLOBALS
            or _origin_source_check.__defaults__ is not None or _origin_source_check.__kwdefaults__ is not None):
        raise ValueError('original shared source checker changed')
    if (_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
            or _header_phase_role.__globals__ is not globals()):
        raise ValueError('original header role source dispatch changed')
    module, function = _PIN_HEADER_ROLE(module_name, name)
    if (type(function) is not types.FunctionType or type(function.__module__) is not str
            or type(function.__qualname__) is not str or type(function.__name__) is not str
            or function.__module__ != ('collections.abc'if module_name=='_collections_abc'else module_name)
            or function.__qualname__ != name or function.__globals__ is not vars(module)):
        raise ValueError('native training function origin mismatch')
    if type(module.__file__) is not str or type(function.__code__.co_filename) is not str:
        raise ValueError('exact native source paths required')
    path_dispatch = False
    try:
        path_helper_ready = (_phase_file_path is _PIN_FILE_PATH_FN
            and _phase_file_path.__code__ is _PIN_FILE_PATH_CODE
            and _phase_file_path.__globals__ is _PIN_FILE_PATH_GLOBALS
            and _phase_file_path.__defaults__ is None and _phase_file_path.__kwdefaults__ is None
            and _phase_file_path.__closure__ is None)
    except NameError:
        path_helper_ready = False
    if path_helper_ready:
        owned_paths = state.get('source_paths')
        anchor = owned_paths.get(module_name) if type(owned_paths) is _PIN_MAPPING_PROXY else None
        path, path_dispatch = _phase_file_path(module, function, anchor)
    else:
        path = Path(module.__file__).resolve(strict=True)
    if state['modules'].get(module_name) != (module,path) or path != state['role_paths'][role]:
        raise ValueError('native training code is outside its defining source')
    canonical_code_path = (path_dispatch and type(function.__code__.co_filename) is str
                           and function.__code__.co_filename == str(path))
    if (not canonical_code_path and not(module_name=='_collections_abc'and function.__code__.co_filename=='<frozen _collections_abc>')
                and Path(function.__code__.co_filename).resolve(strict=True) != path):
        raise ValueError('native training code is outside its defining source')
    raw, root = state['files'][path]
    owned_compile = state.get('compile_data')
    bound = owned_compile.get(path) if type(owned_compile) is _PIN_MAPPING_PROXY else None
    if (type(bound) is not tuple or len(bound)!=3 or bound[0] is not raw or bound[2] is not root
            or type(raw) is not bytes or type(root) is not types.CodeType
            or state['compiled'].get(path) is not root):
        raise ValueError('source phase compile data changed')
    source_key = bound[1]
    if (type(source_key) is not tuple or len(source_key)!=3 or source_key[0] != path
            or type(source_key[1]) is not str or len(source_key[1])!=64
            or type(source_key[2]) is not int or source_key[2]!=sys.flags.optimize):
        raise ValueError('source phase compile key changed')
    # Fresh alias/body/default checks precede this new callee at every role.
    loaded_check = _PIN_LOADED_CHECK
    if (qualification._origin_loaded_check is not loaded_check
            or qualification._ORIGIN_LOADED_CHECK is not loaded_check
            or loaded_check.__code__ is not _PIN_LOADED_CHECK_CODE
            or loaded_check.__globals__ is not _PIN_LOADED_CHECK_GLOBALS
            or loaded_check.__globals__ is not vars(qualification)
            or loaded_check.__defaults__ is not None or loaded_check.__kwdefaults__ is not None
            or loaded_check.__closure__ is not None):
        raise ValueError('original shared loaded checker changed')
    args = (module_name, name, module, function, path, source_key,
            root, state['compiled'], freeze_function, name.removesuffix('.__wrapped__'))
    deadline = qualification._ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if deadline is None:
        result = loaded_check(*args)
    else:
        if time.monotonic is not _PIN_MONOTONIC:
            raise ValueError('original phase deadline clock changed')
        lock = qualification._ORIGIN_SOURCE_COMPILES_LOCK
        depth = lock._recursion_count()
        try:
            remaining = deadline - _PIN_MONOTONIC()
            if remaining <= 0 or not lock.acquire(timeout=min(remaining, threading.TIMEOUT_MAX)):
                raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')
            if _PIN_MONOTONIC() >= deadline:
                raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')
            result = loaded_check(*args)
        finally:
            if lock._recursion_count() > depth:
                lock.release()
        if _PIN_MONOTONIC() >= deadline:
            raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')
    if state['compiled'].get(path) is not root:
        raise ValueError('source phase compile data changed during loaded check')
    state['seen'].add(role)
    return result


def phase_participant_data(token, module_name, name):
    if (builtins.type is not _PIN_TYPE or globals().get('type',_PIN_TYPE) is not _PIN_TYPE
            or builtins.vars is not _PIN_VARS or globals().get('vars',_PIN_VARS) is not _PIN_VARS
            or _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _state is not _PIN_STATE_FN or _state.__code__ is not _PIN_STATE_CODE
            or _actor is not _PIN_ACTOR_FN or _actor.__code__ is not _PIN_ACTOR_CODE
            or _codec_current is not _PIN_CODEC_CHECK or _codec_current.__code__ is not _PIN_CODEC_CHECK_CODE
            or _qualification_current is not _PIN_Q_CHECK or _qualification_current.__code__ is not _PIN_Q_CHECK_CODE
            or _classes_current is not _PIN_CLASSES_FN or _classes_current.__code__ is not _PIN_CLASSES_CODE
            or not _classes_current() or _LIVE is not _PIN_LIVE or _LIVE_LOCK is not _PIN_LOCK):
        raise ValueError('source guard changed')
    state = _state(token)
    if type(module_name) is not str or type(name) is not str:raise ValueError('exact native source role required')
    if (_limits_current is not _PIN_LIMITS_FN or _limits_current.__code__ is not _PIN_LIMITS_CODE
            or not _limits_current() or not _codec_current() or not _qualification_current()
            or _market_roster_current is not _PIN_MARKET_ROSTER or _market_roster_current.__code__ is not _PIN_MARKET_ROSTER_CODE
            or not _market_roster_current()):
        raise ValueError('original phase limits, codec or qualification aliases changed')
    role = (module_name, name)
    if role not in state['role_paths']:
        raise ValueError('role outside original source phase')
    from trading.native_training_qualification import _resolve, _origin_source_check
    import trading.native_training_qualification as qualification
    from trading.loaded_code_identity import freeze_function
    kwargs=freeze_function.__kwdefaults__
    if (qualification is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.native_training_qualification') is not _PIN_QUALIFICATION_MODULE
            or sys.modules.get('trading.loaded_code_identity') is not _PIN_CODEC_MODULE
            or _resolve is not _PIN_RESOLVE_FN or _resolve.__code__ is not _PIN_RESOLVE_FN_CODE
            or _resolve.__globals__ is not _PIN_RESOLVE_FN_GLOBALS or _resolve.__defaults__ is not None
            or _resolve.__kwdefaults__ is not None or freeze_function is not _PIN_FREEZE_FN
            or freeze_function.__code__ is not _PIN_FREEZE_CODE or freeze_function.__globals__ is not _PIN_FREEZE_GLOBALS
            or freeze_function.__defaults__ is not None or type(kwargs) is not dict or len(kwargs)!=1
            or type(next(iter(kwargs))) is not str or next(iter(kwargs))!='_code_prefixes'
            or next(iter(kwargs.values())) is not None):
        raise ValueError('original phase resolve or codec defaults changed')
    if (vars(qualification).get('compile',builtins.compile) is not _PIN_COMPILE
            or _origin_source_check is not _PIN_CHECKER or qualification._ORIGIN_SOURCE_CHECK is not _PIN_CHECKER
            or qualification._ORIGIN_SOURCE_CHECK_CODE is not _PIN_CHECKER_CODE
            or qualification._ORIGIN_SOURCE_CHECK_GLOBALS is not _PIN_CHECKER_GLOBALS
            or _origin_source_check.__code__ is not _PIN_CHECKER_CODE
            or _origin_source_check.__globals__ is not _PIN_CHECKER_GLOBALS
            or _origin_source_check.__defaults__ is not None or _origin_source_check.__kwdefaults__ is not None):
        raise ValueError('original shared source checker changed')
    if (_header_phase_role is not _PIN_HEADER_ROLE or _header_phase_role.__code__ is not _PIN_HEADER_ROLE_CODE
            or _header_phase_role.__globals__ is not globals()):
        raise ValueError('original header role source dispatch changed')
    module, function = _PIN_HEADER_ROLE(module_name, name)
    if (type(function) is not types.FunctionType or type(function.__module__) is not str
            or type(function.__qualname__) is not str or type(function.__name__) is not str
            or function.__module__ != ('collections.abc'if module_name=='_collections_abc'else module_name)
            or function.__qualname__ != name or function.__globals__ is not vars(module)):
        raise ValueError('native training function origin mismatch')
    if type(module.__file__) is not str or type(function.__code__.co_filename) is not str:
        raise ValueError('exact native source paths required')
    path_dispatch = False
    try:
        path_helper_ready = (_phase_file_path is _PIN_FILE_PATH_FN
            and _phase_file_path.__code__ is _PIN_FILE_PATH_CODE
            and _phase_file_path.__globals__ is _PIN_FILE_PATH_GLOBALS
            and _phase_file_path.__defaults__ is None and _phase_file_path.__kwdefaults__ is None
            and _phase_file_path.__closure__ is None)
    except NameError:
        path_helper_ready = False
    if path_helper_ready:
        owned_paths = state.get('source_paths')
        anchor = owned_paths.get(module_name) if type(owned_paths) is _PIN_MAPPING_PROXY else None
        path, path_dispatch = _phase_file_path(module, function, anchor)
    else:
        path = Path(module.__file__).resolve(strict=True)
    if state['modules'].get(module_name) != (module,path) or path != state['role_paths'][role]:
        raise ValueError('native training code is outside its defining source')
    canonical_code_path = (path_dispatch and type(function.__code__.co_filename) is str
                           and function.__code__.co_filename == str(path))
    if (not canonical_code_path and not(module_name=='_collections_abc'and function.__code__.co_filename=='<frozen _collections_abc>')
                and Path(function.__code__.co_filename).resolve(strict=True) != path):
        raise ValueError('native training code is outside its defining source')
    raw, root = state['files'][path]
    owned_compile = state.get('compile_data')
    bound = owned_compile.get(path) if type(owned_compile) is _PIN_MAPPING_PROXY else None
    if (type(bound) is not tuple or len(bound)!=3 or bound[0] is not raw or bound[2] is not root
            or type(raw) is not bytes or type(root) is not types.CodeType
            or state['compiled'].get(path) is not root):
        raise ValueError('source phase compile data changed')
    source_key = bound[1]
    if (type(source_key) is not tuple or len(source_key)!=3 or source_key[0] != path
            or type(source_key[1]) is not str or len(source_key[1])!=64
            or type(source_key[2]) is not int or source_key[2]!=sys.flags.optimize):
        raise ValueError('source phase compile key changed')
    if state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
        raise ValueError('DATA resolution requires explicit participant source phase')
    state['data_seen'].add(role)
    return function


def end_phase(token):
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('source guard changed')
    state = None
    try:
        state = _state(token)
        current_guards=_guard()
        if current_guards!=state['guard_profiles']:raise ValueError('phase guard source profiles changed')
        _caller('trading.original_futures_market_capture', '_NativeTrace.__enter__' if state['phase'] == 'PRE' else '_market_post', inspect.currentframe().f_back)
        qualification = _PIN_QUALIFICATION_MODULE
        deadline = qualification._ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if deadline is not None and time.monotonic is not _PIN_MONOTONIC:
            raise ValueError('original phase deadline clock changed')

        def check_source_time():
            if deadline is not None and _PIN_MONOTONIC() >= deadline:
                raise qualification.OriginalQuoteSourceDeadlineExpired('original quote source proof deadline expired')

        coverage=state['seen']|state.get('data_seen',set())
        if state.get('source_only_modules')and state.get('participant_policy')!='phase_endpoint_executed_participants_v2':
            raise ValueError('header facade source is V3 participant-only')
        if coverage!=set(state['roles'])or state.get('participant_policy')is None and state['seen']!=set(state['roles']):
            raise ValueError('source phase role roster incomplete')
        for name, (module, path) in state['modules'].items():
            check_source_time()
            if (sys.modules.get(name) is not module or type(module)is not types.ModuleType or type(module.__file__) is not str
                    or Path(module.__file__).resolve(strict=True) != path):
                raise ValueError('source phase module or file mapping changed')
        source_entries = {}
        for path, (before, root) in state['files'].items():
            check_source_time()
            if state['compiled'].get(path) is not root:
                raise ValueError('source phase compile data changed')
            after = _read(path)
            if before != after:
                raise ValueError('source changed across phase endpoints')
            check_source_time()
            # The endpoint bytes matched. Both digests describe these swept bytes.
            source_entries[path] = (hashlib.sha256(str(path).encode()).hexdigest(),
                                    hashlib.sha256(before).hexdigest(), len(before))
        from trading.original_persistence_receipts import canonical, digest
        if canonical is not _PIN_CANONICAL or digest is not _PIN_DIGEST:raise ValueError('original phase canonical dispatch changed')
        policy_entries=[]
        for name,(module,path) in sorted(state['modules'].items()):
            path_sha, bytes_sha, byte_count = source_entries[path]
            policy_entries.append(dict(module=name,source_path_sha256=path_sha,
                start_bytes_sha256=bytes_sha,end_bytes_sha256=bytes_sha,
                byte_count=byte_count,roles=sorted(role for module_name,role in state['roles'] if module_name==name)))
        snapshot=dict(phase=state['phase'],snapshot_id=uuid.uuid4().hex,pid=state['actor'][0],
            thread_id=state['actor'][1],entries=policy_entries,roster_sha256=digest(policy_entries),
            guard_profiles=current_guards,end_sweep_verified=True)
        if state.get('participant_policy')is not None:
            snapshot.update(participant_policy=state['participant_policy'],qualified_roles=[list(role)for role in sorted(state['seen'])],special_code_roles=[list(role)for role in sorted(state.get('special_code_roles',set()))])
            if state.get('source_only_modules'):snapshot['source_only_modules']=list(state['source_only_modules'])
        check_source_time()
        if len(canonical(snapshot))>128*1024:raise ValueError('bounded source phase receipt bytes')
        receipt=_PhaseReceipt(_SEAL)
        def publish():
            check_source_time()
            if token in _PIN_RETIRED or _PIN_LIVE.get(token) is not state:
                raise ValueError('open same-actor source phase required')
            if len(_PHASES)>=128:raise ValueError('bounded source phase receipt registry')
            _PHASES[receipt]=snapshot
        _PIN_REGISTRY_CALL(publish)
        return receipt
    finally:
        if state is not None or _PIN_OWNS_LIVE_PHASE(token):
            _PIN_RETIRE_PHASE(token)


def abort_phase(token):
    if type(token) is not _PIN_TOKEN:
        raise ValueError('original phase token required')
    if not _PIN_OWNS_LIVE_PHASE(token):
        raise ValueError('open same-actor source phase required')
    _PIN_RETIRE_PHASE(token)



def seal_pair(pre, post, facts):
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('source guard changed')
    current_guards=_guard()
    frame=inspect.currentframe().f_back
    _caller('trading.original_futures_market_capture','_NativeTrace.__exit__',frame)
    state=frame.f_locals.get('state'); owner=frame.f_locals.get('self')
    if type(state) is not dict or owner is None or owner.facts is not facts or state.get('pre_phase') is not pre or state.get('post_phase') is not post:
        raise ValueError('actual native phase pair owner required')
    deadline_monotonic = state.get('post_deadline')
    if deadline_monotonic is not None:
        from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE
        active_deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if (frame.f_locals.get('deadline') is not deadline_monotonic
                or active_deadline is None or active_deadline > deadline_monotonic):
            raise ValueError('actual native phase pair deadline required')
        deadline_monotonic = active_deadline
    if type(pre) is not _PhaseReceipt or type(post) is not _PhaseReceipt:
        raise ValueError('genuine phase receipts required')
    first=_PHASES.get(pre);second=_PHASES.get(post)
    if (first is None or second is None or first['phase']!='PRE' or second['phase']!='POST'
            or (first['pid'],first['thread_id'])!=_actor() or (second['pid'],second['thread_id'])!=_actor()
            or first['entries']!=second['entries'] or first['guard_profiles']!=second['guard_profiles']
            or first['guard_profiles']!=current_guards
            or first['snapshot_id']==second['snapshot_id']):
        raise ValueError('matching original source phase pair required')
    from trading.original_persistence_receipts import canonical, digest
    if canonical is not _PIN_CANONICAL or digest is not _PIN_DIGEST:raise ValueError('original phase canonical dispatch changed')
    from trading import original_futures_market_capture as market
    if facts.get('kind')=='original_futures_native_market_call_v3':
        participants=_participant_policy(facts,first,second)
        policy=dict(kind='phase_endpoint_executed_participants_v2',phases=[first,second],
            bootstrap_source_profiles=facts['source_profiles'],bootstrap_decoder_profiles=facts['native_json_decoding']['loaded_prepost'],
            qualified_participant_keys=sorted(participants['qualified']),
            legacy_per_function_read_verified=False,between_endpoints_unchanged_verified=False)
        facts['source_freshness']=policy
    else:
        helper=facts.get('source_profiles');native=facts.get('native_profiles');transport=facts.get('transport_profiles')
        if any(type(group) is not dict for group in (helper,native,transport)):
            raise ValueError('closed original market profile groups required')
        helper_keys=set(market._OWN_HEADS)|{'persistence.canonical','persistence.digest','runtime.sample',
            'runtime.interval','runtime.leaf','native.receiver','native.transport'}
        if set(helper)!=helper_keys or not transport:
            raise ValueError('closed original helper or transport profile roster required')
        expected=set(market._SDK_NAMES+market._PARSER_HEADS)-{'safe_market'}
        expected.update(('safe_market.super','classcell_role_head'))
        expected.update('Precise.'+name for name in market._PRECISE_HEADS)
        batch_native={key for key in native if key in expected}
        legacy_native={key for key in native if key=='safe_market' or key.startswith(('identity_encoder.','identity_prefix.'))}
        expected_legacy={'safe_market','identity_encoder.__init__','identity_encoder._charge',
            'identity_encoder.digest','identity_encoder._container','identity_encoder.python',
            'identity_prefix._code_prefix_digest','identity_prefix._prefix_codec_matches',
            'identity_prefix._immutable_code_prefix_charge','identity_prefix._immutable_raw_code_charge',
            'identity_prefix._raw_payload_new','identity_prefix._raw_code_digest',
            'identity_prefix._role_payload_new','identity_prefix._role_code_digest'}
        if batch_native!=expected or legacy_native!=expected_legacy or batch_native|legacy_native!=set(native):
            raise ValueError('closed original native profile locator roster required')
        batch=sorted([['source_profiles',key] for key in helper]+[['native_profiles',key] for key in batch_native])
        legacy=sorted([['native_profiles',key] for key in legacy_native]+[['transport_profiles',key] for key in transport]+[['native_json_decoding','*']])
        covered={(entry['module'],name) for entry in first['entries'] for name in entry['roles']}
        profiled=set()
        for group,key in batch:
            row=facts[group][key]
            if (type(row) is not dict or type(row.get('module')) is not str or type(row.get('qualname')) is not str
                    or (row['module'],row['qualname']) not in covered):
                raise ValueError('batch profile has no original phase source role')
            profiled.add((row['module'],row['qualname']))
        if profiled!=covered:raise ValueError('exact original batch source role coverage required')
        policy=dict(kind='phase_endpoint_source_snapshots_v1',phases=[first,second],
            batch_profile_locators=batch,legacy_profile_locators=legacy,
            legacy_per_function_read_verified=False,between_endpoints_unchanged_verified=False)
        facts['kind']='original_futures_native_market_call_v2';facts['source_freshness']=policy
    raw=canonical(facts)
    if len(raw)>2*1024*1024:raise ValueError('bounded native phase pair bytes')
    sha256 = hashlib.sha256
    if sha256 is not _PIN_SHA256:
        raise ValueError('original phase digest dispatch changed')
    # Hash the retained snapshot before taking the registry lock. The facts
    # object must never be serialized again to label those bytes.
    facts_sha256 = sha256(raw).hexdigest()
    pair=_Pair(_SEAL)
    lock=_LIVE_LOCK
    if lock is not _PIN_LOCK:raise ValueError('original phase pair registry lock changed')

    def publish():
        if len(_PAIRS)>=128 or sum(len(row[2]) for row in _PAIRS.values())+len(raw)>16*1024*1024:
            raise ValueError('bounded native phase pair registry')
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise TimeoutError('native phase pair admission deadline expired')
        _PAIRS[pair]=(pre,post,raw,facts_sha256)

    if deadline_monotonic is None:
        with lock:
            publish()
    else:
        depth=lock._recursion_count()
        try:
            remaining=deadline_monotonic-time.monotonic()
            if (remaining<=0 or not lock.acquire(timeout=min(remaining,threading.TIMEOUT_MAX))
                    or time.monotonic() >= deadline_monotonic):
                raise TimeoutError('native phase pair admission deadline expired')
            publish()
        finally:
            # A native interrupt can land after acquire but before Python sees its return.
            if lock._recursion_count()>depth:
                lock.release()
    return pair


def inspect_pair(pair, facts):
    qualification = _PIN_QUALIFICATION_MODULE
    deadline = qualification._ORIGINAL_QUOTE_SOURCE_DEADLINE.get()

    def check_deadline():
        if deadline is not None:
            if time.monotonic is not _PIN_MONOTONIC:
                raise ValueError('original pair inspection deadline clock changed')
            if _PIN_MONOTONIC() >= deadline:
                raise qualification.OriginalQuoteSourceDeadlineExpired('original pair inspection deadline expired')

    check_deadline()
    if _guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE:raise ValueError('source guard changed')
    current_guards=_guard()
    check_deadline()
    if type(pair) is not _Pair:raise ValueError('genuine native source phase pair required')
    row=_PAIRS.get(pair)
    if row is None or row[0] not in _PHASES or row[1] not in _PHASES:
        raise ValueError('retained native source phase pair required')
    from trading.original_persistence_receipts import canonical, digest
    if canonical is not _PIN_CANONICAL or digest is not _PIN_DIGEST:raise ValueError('original phase canonical dispatch changed')
    if canonical(facts)!=row[2]:
        raise ValueError('native source phase facts changed')
    check_deadline()
    if facts.get('kind')=='original_futures_native_market_call_v3':
        _participant_policy(facts,_PHASES[row[0]],_PHASES[row[1]])
        check_deadline()
    freshness = facts.get('source_freshness', {})
    phases=freshness.get('phases')
    if type(phases) is not list or len(phases)!=2 or any(type(item) is not dict or item.get('guard_profiles')!=current_guards for item in phases):
        raise ValueError('native phase guard source profiles changed')
    # The live participant check can outlast the first canonical comparison.
    # Recheck the whole document before returning the selected freshness data.
    if digest(facts)!=row[3] or facts.get('source_freshness') is not freshness:
        raise ValueError('native source phase facts changed')
    check_deadline()
    return dict(kind='original_futures_source_phase_pair_inspection_v1',native_sha256=row[3],
        source_freshness=freshness,phase_pair_observed=True,source_authority_verified=False)


_PIN_LIVE=_LIVE
_PIN_PHASES=_PHASES
_PIN_PAIRS=_PAIRS
_PIN_LOCK=_LIVE_LOCK
_PIN_OPENING=_OPENING
_PIN_RETIRED=_RETIRED
_PIN_COLLECT_PHASE=_collect_phase
_PIN_COLLECT_PHASE_CODE=_collect_phase.__code__
_PIN_OPENING_SOURCE=_read_opening_source
_PIN_OPENING_SOURCE_CODE=_read_opening_source.__code__
_PIN_PARTICIPANT_TRANSPORT=_participant_transport_policy
_PIN_PARTICIPANT_TRANSPORT_CODE=_participant_transport_policy.__code__
_PIN_PARTICIPANT_TRANSPORT_GLOBALS=_participant_transport_policy.__globals__
_PIN_GUARD=_guard
_PIN_GUARD_CODE=_guard.__code__
_PIN_COMPILE=builtins.compile
_PIN_SHA256=hashlib.sha256
_PIN_TYPE=builtins.type
_PIN_VARS=builtins.vars
_PIN_RESOLVE=Path.resolve
_PIN_RESOLVE_CODE=Path.resolve.__code__
_PIN_PATH_FACTORY=Path
_PIN_CANONICAL_PATH_TYPE=type(Path())
_PIN_CANONICAL_PATH_MRO=_PIN_CANONICAL_PATH_TYPE.__mro__
_PIN_PATH_FACTORY_MRO=Path.__mro__
_PIN_STR=builtins.str
_PIN_RESOLVE_GLOBALS=Path.resolve.__globals__
_PIN_RESOLVE_DEFAULTS=Path.resolve.__defaults__
_PIN_PATH_STR=Path.__str__
_PIN_PATH_STR_CODE=Path.__str__.__code__
_PIN_PATH_STR_GLOBALS=Path.__str__.__globals__
_PIN_DICT=builtins.dict
_PIN_SUPER=builtins.super
_PIN_ISINSTANCE=builtins.isinstance
_PIN_OBJECT=builtins.object
_PIN_PATH_OS=Path.resolve.__globals__['os']
_PIN_PATH_BACKEND=_PIN_PATH_OS.path
_PIN_PATH_REALPATH=_PIN_PATH_BACKEND.realpath
_PIN_OS_FSPATH=_PIN_PATH_OS.fspath
_PIN_PATH_FSPATH=Path.__fspath__
_PIN_PATH_NEW=Path.__new__
_PIN_PATH_INIT=Path.__init__
_PIN_PATH_EQ=Path.__eq__
_PIN_PATH_NE=Path.__ne__
_PIN_PATH_SEGMENTS=Path.with_segments
_PIN_PATH_BASE_MRO=_PIN_CANONICAL_PATH_MRO[_PIN_CANONICAL_PATH_MRO.index(Path)+1:]
_PIN_PATH_BASE_INIT=next(vars(owner)['__init__'] for owner in _PIN_PATH_BASE_MRO if '__init__' in vars(owner))
_PIN_PATH_DISPATCHES=(('resolve',_PIN_RESOLVE,_PIN_CANONICAL_PATH_MRO),
    ('__str__',_PIN_PATH_STR,_PIN_CANONICAL_PATH_MRO),
    ('__fspath__',_PIN_PATH_FSPATH,_PIN_CANONICAL_PATH_MRO),
    ('__new__',vars(Path)['__new__'],_PIN_CANONICAL_PATH_MRO),
    ('__init__',_PIN_PATH_INIT,_PIN_CANONICAL_PATH_MRO),
    ('__init__',_PIN_PATH_BASE_INIT,_PIN_PATH_BASE_MRO),
    ('__eq__',_PIN_PATH_EQ,_PIN_CANONICAL_PATH_MRO),
    ('__ne__',_PIN_PATH_NE,_PIN_CANONICAL_PATH_MRO),
    ('_flavour',_PIN_PATH_BACKEND,_PIN_CANONICAL_PATH_MRO),
    ('with_segments',_PIN_PATH_SEGMENTS,_PIN_CANONICAL_PATH_MRO))
_PIN_PATH_METHODS=tuple((method,method.__code__,method.__globals__,method.__defaults__,method.__closure__,
    () if method.__closure__ is None else tuple((cell,cell.cell_contents) for cell in method.__closure__))
    for method in (_PIN_RESOLVE,_PIN_PATH_STR,_PIN_PATH_FSPATH,_PIN_PATH_NEW,_PIN_PATH_INIT,_PIN_PATH_BASE_INIT,_PIN_PATH_REALPATH,_PIN_PATH_EQ,_PIN_PATH_SEGMENTS))
_PATH_DISPATCHES_ROOT=_PIN_PATH_DISPATCHES
_PATH_METHODS_ROOT=_PIN_PATH_METHODS
import trading.native_training_qualification as _PIN_QUALIFICATION_MODULE
_PIN_ORIGIN=_PIN_QUALIFICATION_MODULE._origin
_PIN_ORIGIN_CODE=_PIN_ORIGIN.__code__
_PIN_ORIGIN_GLOBALS=_PIN_ORIGIN.__globals__
_PIN_TOKEN=_Token
_PIN_RECEIPT=_PhaseReceipt
_PIN_PAIR=_Pair
_PIN_GETPID=os.getpid
_PIN_GETIDENT=threading.get_ident
from trading.loaded_code_identity import freeze_function as _PIN_FREEZE_FN
_PIN_FREEZE_CODE=_PIN_FREEZE_FN.__code__
_PIN_FREEZE_GLOBALS=_PIN_FREEZE_FN.__globals__
_PIN_RESOLVE_FN=_PIN_QUALIFICATION_MODULE._resolve
_PIN_RESOLVE_FN_CODE=_PIN_RESOLVE_FN.__code__
_PIN_RESOLVE_FN_GLOBALS=_PIN_RESOLVE_FN.__globals__
_PIN_CODEC_MODULE=sys.modules['trading.loaded_code_identity']
_PIN_ANY=_PIN_CODEC_MODULE._PREFIX_ORIGINAL_ANY
_PIN_BUILTIN_FUNCTION_TYPE=types.BuiltinFunctionType
_PIN_STOP_ITERATION=_PIN_CODEC_MODULE._PREFIX_STOP_ITERATION
_PIN_RUNTIME_ERROR=_PIN_CODEC_MODULE._PREFIX_RUNTIME_ERROR
from trading.original_persistence_receipts import canonical as _PIN_CANONICAL, digest as _PIN_DIGEST
_PIN_CHECKER=_PIN_QUALIFICATION_MODULE._origin_source_check
_PIN_CHECKER_CODE=_PIN_CHECKER.__code__
_PIN_CHECKER_GLOBALS=_PIN_CHECKER.__globals__
_PIN_LOADED_CHECK=_PIN_QUALIFICATION_MODULE._origin_loaded_check
_PIN_LOADED_CHECK_CODE=_PIN_LOADED_CHECK.__code__
_PIN_LOADED_CHECK_GLOBALS=_PIN_LOADED_CHECK.__globals__
_PIN_SOURCE_COMPILE=_PIN_QUALIFICATION_MODULE._origin_source_compile
_PIN_SOURCE_COMPILE_CODE=_PIN_SOURCE_COMPILE.__code__
_PIN_SOURCE_COMPILE_GLOBALS=_PIN_SOURCE_COMPILE.__globals__
_PIN_SOURCE_OCCURRENCES=_PIN_QUALIFICATION_MODULE._origin_source_occurrences
_PIN_SOURCE_OCCURRENCES_CODE=_PIN_SOURCE_OCCURRENCES.__code__
_PIN_SOURCE_OCCURRENCES_GLOBALS=_PIN_SOURCE_OCCURRENCES.__globals__
_PIN_CODEC_CLASS=vars(_PIN_CODEC_MODULE)['_Encoder']
_PIN_CODEC_NAMES=('_Encoder.__init__','_Encoder._charge','_Encoder.digest','_Encoder._container',
    '_python_identity','_code_prefix_digest','_prefix_codec_matches','_immutable_code_prefix_charge',
    '_immutable_raw_code_charge','_raw_payload_new','_raw_code_digest',
    '_role_payload_new','_role_code_digest',
    '_describe','_target','_canonical')
_PIN_CODEC_CODES=tuple((name,(vars(_PIN_CODEC_CLASS)[name.split('.')[1]] if name.startswith('_Encoder.')
    else vars(_PIN_CODEC_MODULE)[name]).__code__) for name in _PIN_CODEC_NAMES)
_PIN_CODEC_GLOBALS=tuple((name,vars(_PIN_CODEC_MODULE)[name]) for name in
    ('CodeType','FunctionType','MethodType','timedelta','LoadedCodeIdentityUnavailable','hashlib','math','struct','sys','json','builtins','_PREFIX_CHECK'))
_PIN_Q_ALIASES=tuple((name,vars(_PIN_QUALIFICATION_MODULE)[name]) for name in
    ('importlib','sys','sha256','CodeType','FunctionType','ModuleType','MappingProxyType',
    '_ORIGIN_SOURCE_COMPILE_BUILTIN','_ORIGIN_OCCURRENCE_DISPATCH','_ORIGIN_SOURCE_COMPILES','_ORIGIN_CODE_INDEX','_ORIGIN_CODE_PREFIXES','_ORIGIN_SOURCE_COMPILES_LOCK',
    '_ORIGINAL_QUOTE_SOURCE_DEADLINE','OriginalQuoteSourceDeadlineExpired'))
_PIN_IMPORT_MODULE=_PIN_QUALIFICATION_MODULE.importlib.import_module
_PIN_IMPORT_MODULE_CODE=_PIN_IMPORT_MODULE.__code__
_PIN_IMPORT_MODULE_GLOBALS=_PIN_IMPORT_MODULE.__globals__
_PIN_IMPORT_MODULE_DEFAULTS=_PIN_IMPORT_MODULE.__defaults__
_PIN_GETATTR=builtins.getattr
_PIN_MONOTONIC=time.monotonic
_PIN_LIMITS_FN=_limits_current
_PIN_LIMITS_CODE=_limits_current.__code__
_PIN_STATE_FN=_state
_PIN_STATE_CODE=_state.__code__
_PIN_REGISTRY_CALL=_registry_call
_PIN_REGISTRY_CODE=_registry_call.__code__
_PIN_RETIRE_PHASE=_retire_phase
_PIN_REAP_RETIRED=_reap_retired_phases
_PIN_OWNS_LIVE_PHASE=_owns_live_phase
_PIN_REGISTRY_HELPERS=tuple((fn.__name__, pin, fn, fn.__code__) for pin, fn in (
    ('_PIN_REGISTRY_CALL', _PIN_REGISTRY_CALL),
    ('_PIN_RETIRE_PHASE', _PIN_RETIRE_PHASE),
    ('_PIN_REAP_RETIRED', _PIN_REAP_RETIRED),
    ('_PIN_OWNS_LIVE_PHASE', _PIN_OWNS_LIVE_PHASE),
))
_PIN_ACTOR_FN=_actor
_PIN_ACTOR_CODE=_actor.__code__
_PIN_CODEC_CHECK=_codec_current
_PIN_CODEC_CHECK_CODE=_codec_current.__code__
_PIN_Q_CHECK=_qualification_current
_PIN_Q_CHECK_CODE=_qualification_current.__code__
_PIN_CLASSES_FN=_classes_current
_PIN_CLASSES_CODE=_classes_current.__code__
_CODEC_CODES_ROOT=_PIN_CODEC_CODES
_CODEC_GLOBALS_ROOT=_PIN_CODEC_GLOBALS
_Q_ALIASES_ROOT=_PIN_Q_ALIASES
_PIN_JSON_DUMPS=vars(_PIN_CODEC_MODULE)['json'].dumps
_PIN_JSON_CODE=_PIN_JSON_DUMPS.__code__
_PIN_JSON_GLOBALS=_PIN_JSON_DUMPS.__globals__
_PIN_CODEC_DISPATCH=((vars(_PIN_CODEC_MODULE)['hashlib'],'sha256',vars(_PIN_CODEC_MODULE)['hashlib'].sha256),
    (vars(_PIN_CODEC_MODULE)['math'],'isfinite',vars(_PIN_CODEC_MODULE)['math'].isfinite),
    (vars(_PIN_CODEC_MODULE)['struct'],'pack',vars(_PIN_CODEC_MODULE)['struct'].pack),
    (vars(_PIN_CODEC_MODULE)['json'],'dumps',_PIN_JSON_DUMPS))
_CODEC_DISPATCH_ROOT=_PIN_CODEC_DISPATCH
_PIN_MARKET_MODULE=sys.modules['trading.original_futures_market_capture']
_PIN_MARKET_ROSTER=_market_roster_current
_PIN_MARKET_ROSTER_CODE=_market_roster_current.__code__

_PIN_READ_SOURCE_FN=_read_source
_PIN_READ_SOURCE_CODE=_read_source.__code__
_PIN_READ_SOURCE_GLOBALS=_read_source.__globals__
_PIN_PATH_CURRENT_FN=_path_dispatch_current
_PIN_PATH_CURRENT_CODE=_path_dispatch_current.__code__
_PIN_PATH_CURRENT_GLOBALS=_path_dispatch_current.__globals__
_PIN_FILE_PATH_FN=_phase_file_path
_PIN_FILE_PATH_CODE=_phase_file_path.__code__
_PIN_FILE_PATH_GLOBALS=_phase_file_path.__globals__
_PIN_LEN=builtins.len
_PIN_FSTAT=os.fstat
_PIN_STAT=os.stat
_PIN_STAT_RESULT=os.stat_result
_PIN_READ_BUFFERED=io.BufferedReader
_PIN_FILENO=io.BufferedReader.fileno

_PIN_MAPPING_PROXY=types.MappingProxyType

_PIN_Q_BUILTINS=_PIN_SOURCE_COMPILE.__builtins__
_PIN_SUM=builtins.sum

_PIN_COMPILE_LEN=builtins.len

_PIN_HEADER_ABC_MODULE=sys.modules['abc']
_PIN_HEADER_ABC_META=vars(_PIN_HEADER_ABC_MODULE)['ABCMeta']
_PIN_HEADER_ALIAS=_header_alias_role
_PIN_HEADER_ALIAS_CODE=_header_alias_role.__code__

_PIN_HEADER_ROLE=_header_phase_role
_PIN_HEADER_ROLE_CODE=_header_phase_role.__code__

_PIN_PROPERTY=builtins.property
_PIN_STATICMETHOD=builtins.staticmethod
