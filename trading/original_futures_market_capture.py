"""Working fragment: native FUTURES public frame/identity tracer, no RPC."""
from collections import deque,OrderedDict
from hashlib import sha256
from _thread import RLock as _DEBUG_RLOCK_TYPE
from _weakref import ReferenceType as _RAW_REFERENCE_TYPE
from types import FrameType,MethodType,BuiltinFunctionType,FunctionType,CodeType,ModuleType,MemberDescriptorType,GetSetDescriptorType,GeneratorType,SimpleNamespace
import inspect
import json
import math
import os
import sys
import threading
import time
import builtins
from typing import NamedTuple
from weakref import WeakKeyDictionary,ref

from trading.original_persistence_receipts import canonical,digest
from trading.original_futures_runtime_capture import _leaf as _native_leaf
from trading.futures_market_observation import (
    _SCAN, _TASK, _TICKER_TASK,
    OriginalFuturesOhlcvDeadlineExpired,
    OriginalFuturesSpreadBookDeadlineExpired,
    _register_futures_market_capture,
)

_MONOTONIC=time.monotonic
_MONOTONIC_NS=time.monotonic_ns
_TIMEOUT_ERROR=builtins.TimeoutError
_GETPROFILE=sys.getprofile
_SETPROFILE=sys.setprofile
_GETIDENT=threading.get_ident
_GETPID=os.getpid
_SUPER=builtins.super
_CODE_GETSIZEOF=sys.getsizeof
_CODE_ID=builtins.id
_SCAN_FRAME_TYPE=FrameType
_ORIGINAL_SORTED=builtins.sorted
_ORIGINAL_ANY=builtins.any
_NAME_FROZENSET_FACTORY=builtins.frozenset
_NAME_TYPE_FACTORY=builtins.type
_NAME_CODETYPE_FACTORY=CodeType
_OWN_PLAN_LEN=builtins.len
_OWN_PLAN_STR=builtins.str
_OWN_PLAN_DICT=builtins.dict
_OWN_PLAN_TUPLE=builtins.tuple
_OWN_PLAN_GLOBALS=builtins.globals
_OWN_PLAN_FUNCTION=FunctionType

_RAW_KEYS=frozenset(('symbols','data','symbol','pair','status','contractType','deliveryDate','onboardDate',
 'baseAsset','quoteAsset','marginAsset','pricePrecision','quantityPrecision','baseAssetPrecision',
 'quotePrecision','underlyingType','underlyingSubType','settlePlan','triggerProtect','liquidationFee',
 'marketTakeBound','filters','filterType','minPrice','maxPrice','tickSize','minQty','maxQty','stepSize',
 'limit','notional','multiplierUp','multiplierDown','multiplierDecimal','orderTypes','timeInForce',
 'priceChange','priceChangePercent','weightedAvgPrice','prevClosePrice','lastPrice','lastQty',
 'openPrice','highPrice','lowPrice','volume','quoteVolume','openTime','closeTime','firstId','lastId',
 'count','bidPrice','bidQty','askPrice','askQty','lastUpdateId','E','T','bids','asks','serverTime','timezone'))
_UNIFIED_KEYS=frozenset(('id','symbol','base','quote','settle','type','spot','swap','future','contract',
 'linear','inverse','active','contractSize','expiry','created','timestamp','datetime','percentage',
 'change','last','close','open','bid','ask','high','low','baseVolume','quoteVolume','bids','asks','nonce'))
_MAX_ROWS=8192
_MAX_CALL_BYTES=2*1024*1024
_MAX_FRAMES=128
_SDK_NAMES=('fetch','parse_json','on_json_response','load_markets','fetch_markets','parse_market',
 'set_markets','deep_extend','fetch_ticker','fetch_tickers','parse_ticker','parse_tickers',
 'fetch_ohlcv','parse_ohlcv','parse_ohlcvs','fetch_order_book','parse_order_book')
_PARSER_HEADS=('array_concat','array_slice','common_currency_code','convert_expire_date',
 'create_expired_option_market','create_safe_dictionary','extend','filter_by_array','filter_by_limit',
 'filter_by_since_limit','group_by','in_array','index_by','index_by_safe','is_dictionary','is_tick_precision',
 'iso8601','keysort','map_to_safe_map','market','market_symbols','omit_zero','parse8601','parse_number',
 'parse_order_book_bid_ask','parse_order_book_bids_asks','parse_precision','parse_to_numeric',
 'precision_from_string','safe_bool','safe_currency','safe_currency_code','safe_currency_structure',
 'safe_dict','safe_dict_2','safe_float','safe_integer','safe_integer_2','safe_list','safe_market',
 'safe_market_structure','safe_number','safe_number_2','safe_string','safe_string_2','safe_string_lower',
 'safe_symbol','safe_ticker','safe_value','safe_value_2','sort_by','to_array','value_is_defined','yymmdd',
 'number_to_string')
_PRECISE_HEADS=('__init__','mul','div','add','sub','reduce','__str__',
 'string_mul','string_div','string_add','string_sub')
_NATIVE_ENTRY_METHODS=frozenset(('load_markets','fetch_ticker','fetch_tickers','fetch_ohlcv','fetch_order_book'))
_NATIVE_PATHS=frozenset(('/fapi/v1/exchangeInfo','/fapi/v1/ticker/24hr','/fapi/v1/klines',
 '/fapi/v1/depth','/fapi/v1/time','/fapi/v1/ticker/bookTicker'))
_DECODER_ROLES=(('fetch','fetch'),('parser','parse_json'),('decoder','on_json_response'))


def _public_data(value,keys=None,depth=0):
    if depth>8:raise ValueError('bounded original FUTURES public DATA depth')
    if value is None or type(value)is bool:return value
    if type(value)is int:return value
    if type(value)is float:
        if not math.isfinite(value):raise ValueError('finite original FUTURES public DATA required')
        return value
    if type(value)is str:
        if len(value)>256:raise ValueError('bounded original FUTURES public text')
        return value
    if type(value)in(list,tuple):
        if len(value)>_MAX_ROWS:raise ValueError('bounded original FUTURES public rows')
        return [_public_data(x,keys,depth+1)for x in value]
    if type(value)is dict:
        if len(value)>512:raise ValueError('bounded original FUTURES public object')
        if (type(depth) is int and depth == 0 and keys is _UNIFIED_KEYS is _PUBLIC_DATA_KEYS
                and _public_data is _PUBLIC_DATA_ORIGINAL and _public_data.__code__ is _PUBLIC_DATA_CODE):
            # Exact scalar fields need no recursive projection. Non-scalar
            # fields keep the original recursion and its depth/type bounds.
            projected = {}
            for key, item in value.items():
                if type(key) is not str or key not in keys:
                    continue
                kind = type(item)
                if kind is float:
                    if not math.isfinite(item):
                        raise ValueError('finite original FUTURES public DATA required')
                elif kind is str:
                    if len(item) > 256:
                        raise ValueError('bounded original FUTURES public text')
                elif item is not None and kind is not bool and kind is not int:
                    item = _public_data(item, keys, 1)
                projected[key] = item
            return projected
        return {k:_public_data(x,keys,depth+1)for k,x in value.items()
            if type(k)is str and (keys is None or k in keys)}
    raise ValueError('closed primitive original FUTURES public DATA required')


_PUBLIC_DATA_KEYS = _UNIFIED_KEYS
_PUBLIC_DATA_ORIGINAL = _public_data
_PUBLIC_DATA_CODE = _public_data.__code__

def _frame_is(frame,row):
    return frame is not None and frame.f_code is row[1]and frame.f_globals is row[2]


def _loaded_row(function,binding):
    return function,function.__code__,function.__globals__,binding


class _ClassCellBinding:
    """Pure current-object check after the existing exact SDK source binder."""
    def __init__(self,function,sha256):
        self.function=function;self.sha256=sha256;self.code=function.__code__;self.namespace=function.__globals__
        self.owner=function.__closure__[0].cell_contents;self.parents=self.owner.__bases__
        self.defaults=function.__defaults__;self.kwdefaults=function.__kwdefaults__
    def matches(self,function):
        return(function is self.function and function.__code__ is self.code
            and function.__globals__ is self.namespace and function.__closure__ is not None
            and len(function.__closure__)==1 and function.__closure__[0].cell_contents is self.owner
            and self.owner.__bases__==self.parents and function.__defaults__ is self.defaults
            and function.__kwdefaults__ is self.kwdefaults and builtins.super is _SUPER
            and self.namespace.get('super',_SUPER)is _SUPER)


def _native_identity_encoder_sources(compiled):
    # Original shared codec only, bound once in this fresh source PRE.
    from trading.native_training_qualification import _origin
    module=sys.modules['trading.loaded_code_identity'];cls=vars(module)['_Encoder']
    names=('__init__','_charge','digest','_container');heads={}
    # These are the actual original source-defined defaults, not defaults
    # inherited as authority from an already mutable loaded manifest.
    for name in names+('_python_identity',):
        fn=vars(module).get(name)if name=='_python_identity'else vars(cls).get(name)
        qualname=name if name=='_python_identity'else'_Encoder.'+name
        if(type(fn)is not FunctionType or fn.__closure__ is not None
                or type(fn.__module__)is not str or fn.__module__!='trading.loaded_code_identity'
                or type(fn.__qualname__)is not str or fn.__qualname__!=qualname):
            raise ValueError('original identity encoder callable metadata changed')
        defaults=fn.__defaults__;kw=fn.__kwdefaults__
        if name=='digest':
            if(type(defaults)is not tuple or len(defaults)!=1 or type(defaults[0])is not int or defaults[0]!=0
                    or type(kw)is not dict or len(kw)!=1):
                raise ValueError('original identity digest source defaults changed')
            key=next(iter(kw))
            if type(key)is not str or key!='code'or kw[key]is not False:
                raise ValueError('original identity digest source keyword default changed')
        elif defaults is not None or kw is not None:
            raise ValueError('original identity encoder source defaults changed')
    for name in names:
        fn,binding=_origin('trading.loaded_code_identity','_Encoder.'+name,compiled=compiled)
        if vars(cls).get(name)is not fn:raise ValueError('original identity encoder alias changed')
        heads[name]=_loaded_row(fn,binding)
    python,binding=_origin('trading.loaded_code_identity','_python_identity',compiled=compiled)
    if vars(module).get('_python_identity')is not python:raise ValueError('original Python identity alias changed')
    heads['python']=_loaded_row(python,binding)
    if(type(cls)is not type or cls.__bases__!=(object,)or cls.__new__ is not object.__new__
            or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):
        raise ValueError('original identity encoder class required')
    limits=dict(MAX_BYTES=2097152,MAX_NODES=20000,MAX_DEPTH=64,MAX_ITEMS=10000,MAX_INTEGER_BITS=16384)
    if any(type(vars(module).get(k))is not int or vars(module)[k]!=v for k,v in limits.items()):
        raise ValueError('original identity encoder limits changed')
    globals_snapshot={name:vars(module)[name]for name in('CodeType','FunctionType','MethodType',
        'timedelta','LoadedCodeIdentityUnavailable','hashlib','math','struct','sys')}
    dispatch=((globals_snapshot['hashlib'],'sha256',globals_snapshot['hashlib'].sha256),
        (globals_snapshot['math'],'isfinite',globals_snapshot['math'].isfinite),
        (globals_snapshot['struct'],'pack',globals_snapshot['struct'].pack))
    # PRE/POST-only source bindings; the per-frame encoder heads stay unchanged.
    prefix_heads={}
    for name in ('_code_prefix_digest','_prefix_codec_matches','_immutable_code_prefix_charge',
            '_immutable_raw_code_charge','_raw_payload_new','_raw_code_digest',
            '_role_payload_new','_role_code_digest'):
        fn=vars(module).get(name)
        if(type(fn)is not FunctionType or fn.__closure__ is not None
                or type(fn.__module__)is not str or fn.__module__!='trading.loaded_code_identity'
                or type(fn.__qualname__)is not str or fn.__qualname__!=name
                or fn.__defaults__ is not None or fn.__kwdefaults__ is not None):
            raise ValueError('original identity prefix helper metadata changed')
        original,binding=_origin('trading.loaded_code_identity',name,compiled=compiled)
        if fn is not original or vars(module).get(name)is not original:
            raise ValueError('original identity prefix helper alias changed')
        prefix_heads[name]=_loaded_row(original,binding)
    from trading import native_training_qualification as qualification
    prefixes=(qualification._ORIGIN_CODE_PREFIXES,qualification._ORIGIN_SOURCE_COMPILES_LOCK)
    return dict(module=module,cls=cls,heads=heads,limits=limits,globals=globals_snapshot,dispatch=dispatch,
        prefix_heads=prefix_heads,prefixes=prefixes)


def _native_identity_encoder_current(identity):
    module=identity['module'];cls=identity['cls'];namespace=vars(module)
    if(sys.modules.get('trading.loaded_code_identity')is not module or namespace.get('_Encoder')is not cls
            or type(cls)is not type or cls.__bases__!=(object,)or cls.__new__ is not object.__new__
            or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):return False
    for name,row in identity['heads'].items():
        fn,code,ns,binding=row
        qualname='_python_identity'if name=='python'else'_Encoder.'+name
        if(type(fn)is not FunctionType or fn.__code__ is not code or fn.__globals__ is not ns
                or fn.__closure__ is not None or type(fn.__module__)is not str
                or fn.__module__!='trading.loaded_code_identity'or type(fn.__qualname__)is not str
                or fn.__qualname__!=qualname):return False
        defaults=fn.__defaults__;kw=fn.__kwdefaults__
        if name=='digest':
            if(type(defaults)is not tuple or len(defaults)!=1 or type(defaults[0])is not int or defaults[0]!=0
                    or type(kw)is not dict or len(kw)!=1):return False
            key=next(iter(kw))
            if type(key)is not str or key!='code'or kw[key]is not False:return False
        elif defaults is not None or kw is not None:return False
        if name=='python':
            if namespace.get('_python_identity')is not fn:return False
        elif vars(cls).get(name)is not fn:return False
    if any(type(namespace.get(k))is not int or namespace[k]!=v for k,v in identity['limits'].items()):return False
    if any(namespace.get(k)is not v for k,v in identity['globals'].items()):return False
    return all(getattr(owner,name,None)is value for owner,name,value in identity['dispatch'])


def _native_frame_binding(function,binding,identity,*,candidate_data=False):
    # The original encoder state after role+code is local DATA for this exact
    # source-verified immutable CodeType. It is never a successful-call cache.
    if type(candidate_data)is not bool or candidate_data and binding is not None:
        raise ValueError('explicit unqualified participant DATA opt-in required')
    if function.__closure__ is not None:raise ValueError('closed native function required')
    heads=identity['heads'];encoder=object.__new__(identity['cls']);heads['__init__'][0](encoder)
    role=dict(module=function.__module__,qualname=function.__qualname__)
    heads['digest'][0](encoder,role)
    # Reuse the shared source-bound codec's immutable traversal DATA only.
    # Check this PRE/POST-only path just before use; never extend frame checks.
    prefix_heads=identity['prefix_heads'];module=identity['module'];namespace=vars(module)
    prefix_current=sys.modules.get('trading.loaded_code_identity')is module
    for name,row in prefix_heads.items():
        fn,code,ns,_=row
        if(type(fn)is not FunctionType or namespace.get(name)is not fn
                or fn.__code__ is not code or fn.__globals__ is not ns or ns is not namespace
                or fn.__closure__ is not None or fn.__defaults__ is not None or fn.__kwdefaults__ is not None
                or type(fn.__module__)is not str or fn.__module__!='trading.loaded_code_identity'
                or type(fn.__qualname__)is not str or fn.__qualname__!=name):
            prefix_current=False
            break
    if prefix_current and prefix_heads['_prefix_codec_matches'][0]():
        code_hash=prefix_heads['_code_prefix_digest'][0](encoder,function,role,
            heads['python'][0](),identity['prefixes'])
    else:
        code_hash=heads['digest'][0](encoder,function.__code__,code=True).hex()
    manifest=None if binding is None else binding.manifest
    if encoder.active or manifest is not None and code_hash!=manifest['code_sha256']:
        raise ValueError('original native code identity prefix changed')
    prefix=(encoder.nodes,encoder.bytes,dict(encoder.mutable_seen))
    try:
        defaults_sha=heads['digest'][0](encoder,function.__defaults__).hex()
        kwdefaults_sha=heads['digest'][0](encoder,function.__kwdefaults__).hex()
    except identity['globals']['LoadedCodeIdentityUnavailable']:
        # Conservative SDK co_names include unused DATA, such as hmac's
        # callable default. None is NOT a manifest or a qualified participant;
        # its actual occurrence must fail, even if defaults later become encodable.
        if candidate_data:return None
        raise
    if manifest is None:
        manifest=dict(schema_version=1,kind='loaded_python_function_v1',binding_kind='function',
            callable_role=role,python=heads['python'][0](),code_sha256=code_hash,
            defaults_sha256=defaults_sha,kwdefaults_sha256=kwdefaults_sha,closure='absent',
            global_dependencies_verified=False,owner_state_verified=False,
            source_authority_verified=False,code_location_bound=False)
    elif defaults_sha!=manifest['defaults_sha256']or kwdefaults_sha!=manifest['kwdefaults_sha256']:
        raise ValueError('original native default identity prefix changed')
    return dict(function=function,code=function.__code__,namespace=function.__globals__,role=role,
        manifest=manifest,prefix=prefix,identity=identity)


def _native_frame_matches(snapshot,function,current):
    # Code identity is sufficient for immutable executable contents, while
    # every mutable default graph is freshly encoded with the SAME original
    # traversal prefix, alias ordinals, byte/node budget and primitive types.
    identity=snapshot['identity']
    if not current[0](identity):return False
    if(function is not snapshot['function']or type(function)is not identity['globals']['FunctionType']
            or function.__code__ is not snapshot['code']or function.__globals__ is not snapshot['namespace']
            or function.__closure__ is not None or type(function.__module__)is not str
            or type(function.__qualname__)is not str or function.__module__!=snapshot['role']['module']
            or function.__qualname__!=snapshot['role']['qualname']):return False
    heads=identity['heads'];manifest=snapshot['manifest']
    if heads['python'][0]()!=manifest['python']:return False
    encoder=object.__new__(identity['cls']);heads['__init__'][0](encoder)
    encoder.nodes,encoder.bytes,seen=snapshot['prefix'];encoder.mutable_seen=dict(seen)
    try:
        return(heads['digest'][0](encoder,function.__defaults__).hex()==manifest['defaults_sha256']
            and heads['digest'][0](encoder,function.__kwdefaults__).hex()==manifest['kwdefaults_sha256'])
    except (ValueError,TypeError,RuntimeError,OverflowError,RecursionError):return False



def _participant_sdk_names(receiver):
    """Conservative self-call metadata closure, not a loaded-validity cache.

    Only original pinned SDK class slots in the already admitted modules are
    candidates; Entry/nonce/transport closures retain their separate envelope.
    No getter, clone, method, source IO or full Code/default walk is performed.
    """
    modules=('ccxt.base.exchange','ccxt.binance','ccxt.binanceusdm','ccxt.base.decimal_to_precision')
    if type(type(receiver))is not type:raise ValueError('native SDK metaclass required')
    pending=list(dict.fromkeys(_SDK_NAMES+_PARSER_HEADS+('request','fetch2','sign',
        'throttle','on_rest_response','handle_option_and_params','handle_option','load_time_difference',
        'handle_market_type_and_params','handle_sub_type_and_params','calculate_rate_limiter_cost','is_linear','is_inverse')))
    names=[];seen=set();scheduled=set(pending);examined_edges=0
    while pending:
        name=pending.pop(0)
        if type(name)is not str:raise ValueError('native SDK method metadata required')
        if name in seen:continue
        if len(seen)>=4096:raise ValueError('bounded examined SDK names required')
        seen.add(name)
        actual=inspect.getattr_static(receiver,name,None);nonce_delegate=False
        if(name=='fetch2'and type(actual)is FunctionType
                and type(actual.__module__)is str and actual.__module__=='config.exchange_config'
                and type(actual.__qualname__)is str and actual.__qualname__=='_install_nonce_selfheal.<locals>._fetch2_selfheal'):
            actual=inspect.getattr_static(type(receiver),'fetch2',None);nonce_delegate=True
        if type(actual)is staticmethod:actual=actual.__func__
        if type(actual)is not FunctionType:continue
        if(type(actual.__module__)is not str or type(actual.__qualname__)is not str
                or type(actual.__name__)is not str):raise ValueError('native SDK function metadata required')
        if actual.__module__ not in modules:continue
        if actual.__closure__ is not None:
            if actual.__qualname__!='binance.safe_market':continue
        if len(names)>=256:raise ValueError('bounded native self-method role inventory required')
        if not nonce_delegate:names.append(name)
        edges=actual.__code__.co_names
        if type(edges)is not tuple or len(edges)>2048:raise ValueError('bounded SDK code-name edges required')
        examined_edges+=len(edges)
        if examined_edges>16384:raise ValueError('bounded cumulative SDK edges required')
        for child in edges:
            if type(child)is not str:raise ValueError('native SDK code names required')
            if child not in scheduled:
                if len(scheduled)>=4096:raise ValueError('bounded scheduled SDK names required')
                scheduled.add(child);pending.append(child)
    return tuple(names)


def _participant_urllib_description(function,source_code,reference,native,source_reference):
    """Exact V3 urlencode default-reference profile, not FrozenFunction v1.

    Outside profiling only. No surrogate or replacement default is constructed.
    Both real Code and original source Code use the unchanged native codec.
    """
    if(type(function)is not FunctionType or type(source_code)is not CodeType
            or type(function.__module__)is not str or function.__module__!='urllib.parse'
            or type(function.__qualname__)is not str or function.__qualname__!='urlencode'
            or function.__closure__ is not None):raise ValueError('exact original urllib urlencode required')
    defaults=function.__defaults__
    if(type(defaults)is not tuple or len(defaults)!=5 or defaults[0]is not False
            or type(defaults[1])is not str or defaults[1]!=''or defaults[2]is not None
            or defaults[3]is not None or defaults[4]is not reference['function']
            or function.__kwdefaults__ is not None):raise ValueError('original urlencode default reference changed')
    identity=native['identity'];heads=identity['heads']
    if not native['identity_current'][0](identity):raise ValueError('original urllib codec changed')
    role=dict(module='urllib.parse',qualname='urlencode');digests=[]
    for code in(function.__code__,source_code):
        encoder=object.__new__(identity['cls']);heads['__init__'][0](encoder)
        heads['digest'][0](encoder,role)
        digests.append(heads['digest'][0](encoder,code,code=True).hex())
    if digests[0]!=digests[1]:raise ValueError('urlencode differs from original phase source code')
    if not _native_frame_matches(reference['snapshot'],reference['function'],native['identity_current']):
        raise ValueError('original quote_plus reference defaults changed')
    return dict(kind='closed_original_urllib_urlencode_default_ref_v3',schema_version=1,
        callable_role=role,python=heads['python'][0](),code_sha256=digests[0],source_reference=source_reference,
        primitive_defaults=[False,'',None,None],default_reference=dict(module='urllib.parse',qualname='quote_plus',
            manifest_sha256=reference['binding'].sha256,manifest=reference['binding'].manifest),kwdefaults_absent=True,closure_absent=True,
        global_dependencies_verified=False,owner_state_verified=False,source_authority_verified=False)


def _participant_urllib_prepare(native,phase,functions):
    """Fresh source/loaded reference qualification before installing profiling."""
    from trading.original_futures_phase_snapshot import resolve_phase,phase_urlencode_code
    module=sys.modules.get('urllib.parse')
    if type(module)is not ModuleType:raise ValueError('already loaded original urllib module required')
    namespace=vars(module);rows={}
    for name in('quote_plus','quote','quote_from_bytes'):
        raw=namespace.get(name)
        if(type(raw)is not FunctionType or type(raw.__module__)is not str or raw.__module__!='urllib.parse'
                or type(raw.__qualname__)is not str or raw.__qualname__!=name
                or type(raw.__name__)is not str or raw.__name__!=name or raw.__globals__ is not namespace):
            raise ValueError('native urllib head metadata required before origin')
        function,binding=resolve_phase(phase,'urllib.parse',name)
        if(type(function)is not FunctionType or namespace.get(name)is not function
                or function.__globals__ is not namespace):raise ValueError('original urllib alias required')
        rows[name]=dict(function=function,code=function.__code__,namespace=namespace,binding=binding,
            snapshot=functions['_native_frame_binding'][0](function,binding,native['identity']))
    function,source_code,source_reference=phase_urlencode_code(phase)
    first=functions['_participant_urllib_description'][0](function,source_code,rows['quote_plus'],native,source_reference)
    second=functions['_participant_urllib_description'][0](function,source_code,rows['quote_plus'],native,source_reference)
    if first!=second:raise ValueError('urlencode changed between fresh descriptions')
    rows['urlencode']=dict(function=function,code=function.__code__,namespace=namespace,
        source_code=source_code,manifest=first)
    value=dict(module=module,namespace=namespace,rows=rows,source_phase=phase,source_receiver=native['receiver'])
    if not functions['_participant_urllib_current'][0](value,native):raise ValueError('original urllib binding changed')
    return value


def _participant_urllib_current(value,native,*,check_name=False):
    """Fresh live defaults/aliases, no source or full Code walk in callback."""
    module=value['module'];namespace=value['namespace'];rows=value['rows']
    if(type(module)is not ModuleType or sys.modules.get('urllib.parse')is not module
            or vars(module)is not namespace):return False
    for name,row in rows.items():
        function=row['function']
        if(type(function)is not FunctionType or namespace.get(name)is not function
                or function.__code__ is not row['code']or function.__globals__ is not namespace
                or type(function.__module__)is not str or function.__module__!='urllib.parse'
                or type(function.__qualname__)is not str or function.__qualname__!=name
                or function.__closure__ is not None):return False
        if check_name and (type(function.__name__)is not str or (name!='urlencode'and function.__name__!=name)):
            return False
        if name!='urlencode'and not _native_frame_matches(row['snapshot'],function,native['identity_current']):return False
    function=rows['urlencode']['function'];defaults=function.__defaults__
    if(type(defaults)is not tuple or len(defaults)!=5 or defaults[0]is not False
            or type(defaults[1])is not str or defaults[1]!=''or defaults[2]is not None
            or defaults[3]is not None or defaults[4]is not rows['quote_plus']['function']
            or function.__kwdefaults__ is not None):return False
    sdk=native['functions'].get('urlencode')
    if sdk is None or sdk[2].get('_urlencode')is not module:return False
    return native['identity_current'][0](native['identity'])


def _participant_urllib_live_description(value,native):
    if not _participant_urllib_current(value,native):raise ValueError('original urllib live description changed')
    # CodeType is immutable and exact-is checked above; only its source-bound
    # digest is reused. Every actual default/ref is freshly checked, not cached.
    result=dict(value['rows']['urlencode']['manifest'])
    result['primitive_defaults']=[False,'',None,None]
    result['default_reference']=dict(module='urllib.parse',qualname='quote_plus',
        manifest_sha256=value['rows']['quote_plus']['binding'].sha256,
        manifest=value['rows']['quote_plus']['binding'].manifest)
    return result


def _participant_urllib_reader_current(manifest):
    """Fresh narrow V3 read check, coupled to the genuine retained pair.

    No standalone Source issuer: the pair inspector joins source_reference to
    its genuine phase entry. This also rejects loaded changes after POST.
    """
    from pathlib import Path
    from trading.native_training_qualification import _origin
    if type(manifest)is not dict:return False
    proof=None
    if 'manifest'in manifest:
        proof=manifest
        if (set(proof)!={'kind','manifest','manifest_sha256','entry_return_manifest_sha256'}
                or proof['kind']!='closed_original_urllib_urlencode_default_ref_v3'
                or type(proof['manifest_sha256'])is not str or type(proof['entry_return_manifest_sha256'])is not str
                or proof['manifest_sha256']!=proof['entry_return_manifest_sha256']):return False
        manifest=proof['manifest']
        if type(manifest)is not dict or manifest.get('kind')!=proof['kind']:return False
    module=sys.modules.get('urllib.parse')
    if type(module)is not ModuleType:return False
    namespace=vars(module);function=namespace.get('urlencode');source=manifest.get('source_reference')
    if(type(function)is not FunctionType or type(function.__module__)is not str
            or function.__module__!='urllib.parse'or type(function.__qualname__)is not str
            or function.__qualname__!='urlencode'or function.__globals__ is not namespace
            or type(module.__file__)is not str or type(function.__code__.co_filename)is not str
            or type(source)is not dict or set(source)!=set(('module','source_path_sha256','source_bytes_sha256','byte_count'))):return False
    path=Path(module.__file__).resolve(strict=True)
    if Path(function.__code__.co_filename).resolve(strict=True)!=path:return False
    reader,reader_binding=_origin('trading.original_futures_phase_snapshot','_read_source')
    raw,_identity=reader(path)
    if not reader_binding.matches(reader):return False
    import hashlib
    if(source.get('module')!='urllib.parse'or source.get('source_path_sha256')!=hashlib.sha256(str(path).encode()).hexdigest()
            or source.get('source_bytes_sha256')!=hashlib.sha256(raw).hexdigest()
            or type(source.get('byte_count'))is not int or source['byte_count']!=len(raw)):return False
    compiler,compiler_binding=_origin('trading.native_training_qualification','_origin_source_compile')
    occurrences,occurrences_binding=_origin('trading.native_training_qualification','_origin_source_occurrences')
    qualification=sys.modules.get('trading.native_training_qualification')
    if(type(qualification)is not ModuleType or vars(qualification).get('_origin_source_compile')is not compiler
            or vars(qualification).get('_origin_source_occurrences')is not occurrences):return False
    compiled={};source_key,source_code=compiler(path,raw,compiled)
    original_codes=occurrences(source_key,compiled[path],'urlencode')
    signature=b"def urlencode(query, doseq=False, safe='', encoding=None, errors=None,\n              quote_via=quote_plus):"
    lines=raw.replace(b'\r\n',b'\n').splitlines()
    if(len(original_codes)!=1 or type(original_codes[0])is not CodeType
            or b'\n'.join(lines[original_codes[0].co_firstlineno-1:original_codes[0].co_firstlineno+1])!=signature):return False
    factory,factory_binding=_origin(__name__,'_native_identity_encoder_sources')
    descriptor,descriptor_binding=_origin(__name__,'_participant_urllib_description')
    frame,frame_binding=_origin(__name__,'_native_frame_binding')
    current,current_binding=_origin(__name__,'_native_identity_encoder_current')
    if(factory is not _native_identity_encoder_sources or descriptor is not _participant_urllib_description
            or frame is not _native_frame_binding or current is not _native_identity_encoder_current):return False
    reference=namespace.get('quote_plus')
    if(type(reference)is not FunctionType or type(reference.__module__)is not str
            or reference.__module__!='urllib.parse'or type(reference.__qualname__)is not str
            or reference.__qualname__!='quote_plus'or type(reference.__name__)is not str
            or reference.__name__!='quote_plus'or reference.__globals__ is not namespace):return False
    original,binding=_origin('urllib.parse','quote_plus')
    if original is not reference:return False
    if namespace.get('quote_plus')is not reference:return False
    identity=factory({});native=dict(identity=identity,identity_current=(current,current.__code__,current.__globals__,current_binding))
    row=dict(function=reference,binding=binding,snapshot=frame(reference,binding,identity))
    # Fresh original compile DATA, without executing the module or replacing
    # the real callable/defaults. The pair separately binds the exact source.
    try:
        first=descriptor(function,original_codes[0],row,native,source)
        second=descriptor(function,original_codes[0],row,native,source)
    except ValueError:return False
    if not(first==second==manifest and factory_binding.matches(factory)
        and descriptor_binding.matches(descriptor)and frame_binding.matches(frame)and current_binding.matches(current)
        and compiler_binding.matches(compiler)and occurrences_binding.matches(occurrences)):return False
    if proof is None:return True
    compiled={}
    fingerprint,fbinding=_origin('trading.original_persistence_receipts','digest',compiled=compiled)
    encode,ebinding=_origin('trading.original_persistence_receipts','canonical',compiled=compiled)
    if (digest is not fingerprint or canonical is not encode
            or fingerprint.__globals__.get('canonical')is not encode):return False
    return (fingerprint(first)==fingerprint(manifest)==proof['manifest_sha256']
        and fbinding.matches(fingerprint)and ebinding.matches(encode)
        and fingerprint.__globals__.get('canonical')is encode)


def _cookie_clear_definitions(data,meta):
    modules=(data['http_module'],data['requests_module'])
    if(any(type(module)is not ModuleType for module in modules)or sys.modules.get('http.cookiejar')is not modules[0]
            or sys.modules.get('requests.cookies')is not modules[1]or type(meta)is not type
            or meta.__getattribute__ is not type.__getattribute__):raise ValueError('original cookie source modules/metaclass required')
    if any(any(type(key)is not str for key in vars(module))for module in modules):raise ValueError('native cookie module keys required')
    base=vars(modules[0]).get('CookieJar');cls=vars(modules[1]).get('RequestsCookieJar')
    if(type(base)is not type or type(cls)is not meta or vars(modules[1]).get('CookieJar')is not base):
        raise ValueError('exact original Requests/stdlib jar class aliases required')
    mro=cls.__mro__
    if type(mro)is not tuple or not 0<len(mro)<=16 or not any(owner is base for owner in mro):raise ValueError('original jar inheritance required')
    resolved={};dict_owner=None;descriptor=None
    for owner in mro:
        if type(owner)is not type and type(owner)is not meta:raise ValueError('native original jar MRO required')
        namespace=vars(owner)
        if any(type(key)is not str for key in namespace):raise ValueError('native jar class keys required')
        for name in('__getattribute__','__setattr__','clear','__dict__','_cookies'):
            if name not in resolved and name in namespace:resolved[name]=(owner,namespace[name])
    if(resolved['__getattribute__'][1]is not object.__getattribute__ or resolved['__setattr__'][1]is not object.__setattr__
            or resolved.get('_cookies')is not None or resolved['clear'][1]is not data['rows']['http.cookiejar:CookieJar.clear']['function']):
        raise ValueError('original jar native access/clear slots required')
    dict_owner,descriptor=resolved['__dict__']
    if type(descriptor)is not GetSetDescriptorType or descriptor.__objclass__ is not dict_owner:raise ValueError('native jar instance dictionary descriptor required')
    return dict(base=base,cls=cls,mro=mro,dict_owner=dict_owner,descriptor=descriptor,meta=meta)


def _cookie_clear_state(native,bank,functions):
    if not functions['_participant_lease_current'][0](native,native['lease']):raise ValueError('original cookie session lease changed')
    if(bank['session']is not native['lease']['session']or native['lease']['get'](bank['session'],'cookies',None)is not bank['jar']):
        raise ValueError('same own original Session.cookies required')
    current=functions['_cookie_clear_definitions'][0](bank['data'],bank['definitions']['meta']);saved=bank['definitions']
    if(any(current[key]is not saved[key]for key in('base','cls','dict_owner','descriptor','meta'))
            or len(current['mro'])!=len(saved['mro'])or any(a is not b for a,b in zip(current['mro'],saved['mro']))):
        raise ValueError('original cookie class/descriptor layout changed')
    if type(bank['jar'])is not saved['cls']:raise ValueError('exact original own RequestsCookieJar required')
    values=saved['descriptor'].__get__(bank['jar'],saved['cls'])
    if(type(values)is not dict or any(type(key)is not str for key in values)or type(values.get('_cookies'))is not dict
            or native['lease']['get'](bank['jar'],'_cookies',None)is not values['_cookies']):
        raise ValueError('native original cookie dictionary field required')
    for key,row in bank['data']['rows'].items():
        function=row['function']
        if(not functions['_native_frame_matches'][0](bank['bindings'][key],function,native['identity_current'])
                or type(function.__name__)is not str or type(function.__code__.co_name)is not str
                or function.__name__!=function.__code__.co_name):
            raise ValueError('original cookie source function/default changed')
    return values


def _cookie_clear_prepare(native,phase,functions):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    if type(source)is not ModuleType:raise ValueError('original cookie source module required')
    head=vars(source).get('cookie_clear_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='cookie_clear_source_data'or head.__name__!='cookie_clear_source_data'
            or head.__globals__ is not vars(source)):raise ValueError('native original cookie source factory required')
    factory,binding=_origin('trading.original_futures_phase_snapshot','cookie_clear_source_data')
    if factory is not head:raise ValueError('original cookie source factory alias changed')
    data=factory(phase)
    if not binding.matches(factory):raise ValueError('original cookie source factory changed')
    definitions=functions['_cookie_clear_definitions'][0](data,native['header_mapping']['data']['abc_meta'])
    session=native['lease']['session'];jar=native['lease']['get'](session,'cookies',None)
    bank=dict(data=data,manifest=data['manifest'],definitions=definitions,session=session,jar=jar,scopes={},complete=0,
        bindings={key:functions['_native_frame_binding'][0](row['function'],row['binding'],native['identity'])for key,row in data['rows'].items()})
    functions['_cookie_clear_state'][0](native,bank,functions)
    return bank


def _cookie_clear_event(state,frame,event,arg):
    native=state['native'];functions=state['functions'];bank=native['cookie_clear']
    values=functions['_cookie_clear_state'][0](native,bank,functions)
    parent=frame.f_back;caller=bank['data']['rows']['ccxt.base.exchange:Exchange.fetch']['function']
    if(parent is None or parent.f_code is not caller.__code__ or parent.f_globals is not caller.__globals__
            or parent.f_locals.get('self')is not native['receiver']or frame.f_locals.get('self')is not bank['jar']
            or any(frame.f_locals.get(name)is not None for name in('domain','path','name'))
            or not any(a<=parent.f_lasti<b for a,b in bank['data']['pc_ranges'])):
        raise ValueError('exact SDK own jar no-argument clear-all caller required')
    if event=='call':
        if id(frame)in bank['scopes']or len(bank['scopes'])>=_MAX_FRAMES:raise ValueError('bounded single cookie clear-all frame required')
        # Scalar only: never retain the old dictionary/cookies across assignment.
        bank['scopes'][id(frame)]=(frame,parent,id(values['_cookies']))
    elif event=='return':
        saved=bank['scopes'].get(id(frame))
        if(saved is None or saved[0]is not frame or saved[1]is not parent or arg is not None
                or values['_cookies']or id(values['_cookies'])==saved[2]):raise ValueError('actual original fresh empty cookie dictionary return required')
        bank['complete']+=1;bank['scopes'].pop(id(frame))
    else:raise ValueError('cookie event outside original call/return')


def _cookie_clear_reader_current(manifest):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    head=globals().get('_header_manifest_native')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_header_manifest_native'
            or head.__name__!='_header_manifest_native'or head.__globals__ is not globals()):return False
    validator,binding=_origin(__name__,'_header_manifest_native')
    if validator is not head or not validator(manifest)or not binding.matches(validator)or type(source)is not ModuleType:return False
    head=vars(source).get('cookie_clear_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='cookie_clear_source_data'or head.__name__!='cookie_clear_source_data'
            or head.__globals__ is not vars(source)):return False
    factory,proof=_origin('trading.original_futures_phase_snapshot','cookie_clear_source_data')
    if factory is not head:return False
    current=factory(None);meta=source._PIN_HEADER_ABC_META
    head=globals().get('_cookie_clear_definitions')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_cookie_clear_definitions'
            or head.__name__!='_cookie_clear_definitions'or head.__globals__ is not globals()):return False
    helper,helper_binding=_origin(__name__,'_cookie_clear_definitions')
    if helper is not head:return False
    helper(current,meta)
    return current['manifest']==manifest and proof.matches(factory)and helper_binding.matches(helper)


def _disabled_debug_dict_layout(cls):
    """Resolve the actual first MRO dictionary descriptor without instance access."""
    if type(cls)is not type:raise ValueError('native logging dictionary class required')
    mro=cls.__mro__
    if type(mro)is not tuple or not 0<len(mro)<=16:raise ValueError('bounded native logging MRO required')
    for owner in mro:
        if type(owner)is not type:raise ValueError('native logging MRO owner required')
        namespace=vars(owner)
        if any(type(key)is not str for key in namespace):raise ValueError('native logging class keys required')
        if '__dict__'in namespace:
            descriptor=namespace['__dict__']
            if(type(descriptor)is not GetSetDescriptorType or descriptor.__objclass__ is not owner
                    or descriptor.__name__!='__dict__'):raise ValueError('native logging instance dictionary descriptor required')
            return(cls,mro,owner,descriptor)
    raise ValueError('original logging instance dictionary descriptor missing')


def _disabled_debug_dict_read(value,layout,resolver):
    """Recheck actual descriptor/owner/MRO identity before its native direct read."""
    if type(value)is not layout[0]:raise ValueError('same native logging dictionary class required')
    current=resolver(type(value))
    if(current[0]is not layout[0]or current[2]is not layout[2]or current[3]is not layout[3]
            or len(current[1])!=len(layout[1])or any(a is not b for a,b in zip(current[1],layout[1]))):
        raise ValueError('original logging dictionary descriptor/owner changed')
    result=layout[3].__get__(value,layout[0])
    if type(result)is not dict or any(type(key)is not str for key in result):raise ValueError('native logging instance dictionary required')
    return result


def _disabled_debug_prepare(native,phase,functions):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    if type(source)is not ModuleType:raise ValueError('original logging source module required')
    head=vars(source).get('disabled_debug_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='disabled_debug_source_data'or head.__name__!='disabled_debug_source_data'
            or head.__globals__ is not vars(source)):raise ValueError('native logging source factory required')
    factory,binding=_origin('trading.original_futures_phase_snapshot','disabled_debug_source_data')
    if factory is not head:raise ValueError('logging source factory changed')
    data=factory(phase)
    if not binding.matches(factory):raise ValueError('logging source factory changed after call')
    module=data['module']
    if(type(module)is not ModuleType or any(type(key)is not str for key in vars(module))):
        raise ValueError('native original logging module keys required')
    classes={name:vars(module).get(name)for name in('Logger','RootLogger','Manager')}
    if any(type(cls)is not type for cls in classes.values()):raise ValueError('native original logging classes required')
    layouts={name:functions['_disabled_debug_dict_layout'][0](cls)for name,cls in classes.items()}
    logger=inspect.getattr_static(native['receiver'],'logger',None)
    if type(logger)is not classes['Logger']:raise ValueError('original SDK default Logger required')
    manager=inspect.getattr_static(logger,'manager',None)
    lock=vars(module).get('_lock');thread_module=sys.modules.get('_thread')
    lock_type=None if type(thread_module)is not ModuleType else vars(thread_module).get('RLock')
    if(lock_type is not _DEBUG_RLOCK_TYPE or type(lock)is not _DEBUG_RLOCK_TYPE
            or type(manager)is not classes['Manager']):raise ValueError('original logging manager/native lock required')
    bank=dict(data=data,manifest=data['manifest'],module=module,classes=classes,layouts=layouts,logger=logger,manager=manager,
        source_phase=phase,source_receiver=native['receiver'],
        lock=lock,lock_type=lock_type,thread_module=thread_module,scopes={},complete=0,
        bindings={key:functions['_native_frame_binding'][0](row['function'],row['binding'],native['identity'])for key,row in data['rows'].items()})
    if not functions['_disabled_debug_current'][0](native,bank,functions):raise ValueError('original SDK DEBUG must be disabled')
    return bank


def _disabled_debug_current(native,bank,functions,*,check_fetch_alias=False):
    if check_fetch_alias:
        sdk_module=sys.modules.get('ccxt.base.exchange')
        fetch=bank['data']['rows']['ccxt.base.exchange:Exchange.fetch']['function']
        owner=vars(sdk_module).get('Exchange') if type(sdk_module)is ModuleType else None
        if (type(owner)is not type or vars(sdk_module)is not fetch.__globals__
                or vars(owner).get('fetch')is not fetch):
            return False
    return functions['_disabled_debug_logger_current'][0](native,bank,functions,sdk=True)


def _disabled_debug_logger_current(native,bank,functions,*,sdk):
    if type(sdk)is not bool:return False
    if not functions['_participant_lease_current'][0](native,native['lease']):return False
    module=bank['module'];classes=bank['classes'];logger=bank['logger'];manager=bank['manager']
    if(type(module)is not ModuleType or sys.modules.get('logging')is not module or any(type(key)is not str for key in vars(module))
            or any(vars(module).get(name)is not cls for name,cls in classes.items())
            or sys.modules.get('_thread')is not bank['thread_module']or type(bank['thread_module'])is not ModuleType
            or bank['lock_type']is not _DEBUG_RLOCK_TYPE or vars(bank['thread_module']).get('RLock')is not _DEBUG_RLOCK_TYPE
            or vars(module).get('_lock')is not bank['lock']or type(bank['lock'])is not _DEBUG_RLOCK_TYPE
            or type(vars(module).get('DEBUG'))is not int or vars(module)['DEBUG']!=10
            or type(vars(module).get('NOTSET'))is not int or vars(module)['NOTSET']!=0):return False
    for cls in classes.values():
        if type(cls)is not type or cls.__getattribute__ is not object.__getattribute__:return False
        for base in cls.__mro__:
            if type(base)is not type or '__bool__'in vars(base)or '__len__'in vars(base):return False
    if(type(logger)is not classes['Logger']or type(manager)is not classes['Manager']
            or sdk and inspect.getattr_static(native['receiver'],'logger',None)is not logger
            or inspect.getattr_static(logger,'manager',None)is not manager
            or vars(classes['Logger']).get('manager')is not manager):return False
    descriptor=vars(classes['Manager']).get('disable')
    if(builtins.property is not _DEBUG_PROPERTY or globals().get('property',_DEBUG_PROPERTY)is not _DEBUG_PROPERTY
            or type(descriptor)is not _DEBUG_PROPERTY or descriptor.fget is not bank['data']['rows']['logging:Manager.disable']['function']):return False
    read=functions['_disabled_debug_dict_read'][0];resolve=functions['_disabled_debug_dict_layout'][0]
    own=read(logger,bank['layouts']['Logger'],resolve);mdata=read(manager,bank['layouts']['Manager'],resolve)
    if any(type(key)is not str for key in own)or any(type(key)is not str for key in mdata):return False
    if(type(own.get('name'))is not str or own['name']!=('ccxt.base.exchange'if sdk else'urllib3.connectionpool')
            or type(own.get('disabled'))is not bool or type(mdata.get('_disable'))is not int
            or not 0<=mdata['_disable']<=100):return False
    if(any(inspect.getattr_static(logger,key,None)is not own[key]for key in('name','disabled','_cache'))
            or inspect.getattr_static(manager,'_disable',None)is not mdata['_disable']):return False
    registry=mdata.get('loggerDict');cache=own.get('_cache')
    if(type(registry)is not dict or len(registry)>4096 or any(type(key)is not str or len(key)>4096 for key in registry)
            or registry.get('ccxt.base.exchange'if sdk else'urllib3.connectionpool')is not logger or type(cache)is not dict or len(cache)>128
            or any(type(key)is not int or not 0<=key<=100 or type(value)is not bool for key,value in dict.items(cache))
            or cache.get(10,False)is not False):return False
    current=logger;seen=[];effective=0
    for _ in range(16):
        if current is None:break
        if(type(current)is not classes['Logger']and type(current)is not classes['RootLogger'])or any(current is old for old in seen):return False
        seen.append(current)
        values=read(current,bank['layouts']['Logger'if type(current)is classes['Logger']else'RootLogger'],resolve)
        if any(type(key)is not str for key in values)or type(values.get('level'))is not int or not 0<=values['level']<=100:return False
        if(inspect.getattr_static(current,'level',None)is not values['level']
                or inspect.getattr_static(current,'parent',None)is not values.get('parent')):return False
        if not effective and values['level']:effective=values['level']
        current=values.get('parent')
    else:return False
    if current is not None or not seen or seen[-1]is not vars(module).get('root')or mdata.get('root')is not seen[-1]:return False
    if own['disabled']is False and mdata['_disable']<10 and effective<=10:return False
    for key,row in bank['data']['rows'].items():
        function=row['function'];name=key.split(':',1)[1]
        if(not functions['_native_frame_matches'][0](bank['bindings'][key],function,native['identity_current'])
                or type(function.__name__)is not str or type(function.__code__.co_name)is not str
                or function.__name__!=function.__code__.co_name):return False
        if key.startswith('logging:')and name!='Manager.disable':
            actual=inspect.getattr_static(logger,name.split('.')[-1],None)if name.startswith('Logger.')else vars(module).get(name)
            if actual is not function:return False
    return True


def _disabled_debug_event(state,row,frame,event,arg):
    native=state['native'];functions=state['functions'];bank=native['disabled_debug'];role=row['logging_role']
    if not functions['_disabled_debug_current'][0](native,bank,functions):raise ValueError('original SDK disabled logging state changed')
    parent=frame.f_back;values=frame.f_locals;rows=bank['data']['rows'];logger=bank['logger']
    if role=='Logger.debug'and event=='call':
        target=rows['ccxt.base.exchange:Exchange.fetch']['function']
        if(parent is None or parent.f_code is not target.__code__ or parent.f_globals is not target.__globals__
                or parent.f_locals.get('self')is not native['receiver']or values.get('self')is not logger
                or not any(a<=parent.f_lasti<b for a,b in bank['data']['pc_ranges'])
                or len(bank['scopes'])>=_MAX_FRAMES or id(frame)in bank['scopes']):raise ValueError('exact SDK debug parent/owner required')
        scope=dict(frame=frame,parent=parent,enabled_frame=None,checked=False)
        bank['scopes'][id(frame)]=scope
    else:
        current=frame;scope=None
        for _ in range(8):
            if current is None:break
            found=bank['scopes'].get(id(current))
            if found is not None and found['frame']is current:scope=found;break
            current=current.f_back
        if scope is None:raise ValueError('own original debug scope missing')
    if role=='Logger.debug':
        if frame is not scope['frame']or values.get('self')is not logger:raise ValueError('same debug frame required')
        if event=='return':
            if arg is not None or not scope['checked']or scope['enabled_frame']is not None:raise ValueError('actual disabled debug return required')
            bank['complete']+=1;bank['scopes'].pop(id(frame));scope.clear()
    elif role=='Logger.isEnabledFor':
        if(values.get('self')is not logger or type(values.get('level'))is not int or values['level']!=10
                or parent is not scope['frame']):raise ValueError('original own DEBUG query required')
        if event=='call':
            if scope['enabled_frame']is not None or scope['checked']:raise ValueError('one DEBUG query per debug call required')
            scope['enabled_frame']=frame
        elif frame is not scope['enabled_frame']or arg is not False:raise ValueError('original DEBUG query must return native False')
        else:scope['enabled_frame']=None;scope['checked']=True
    else:
        if parent is not scope['enabled_frame']:raise ValueError('original disabled-query child parent required')
        if role=='Logger.getEffectiveLevel':
            if values.get('self')is not logger or event=='return'and(type(arg)is not int or arg<=10):raise ValueError('original disabled effective level required')
        elif role=='Manager.disable':
            if values.get('self')is not bank['manager']:raise ValueError('original logging disable getter owner required')
            if event=='return':
                manager_data=functions['_disabled_debug_dict_read'][0](bank['manager'],bank['layouts']['Manager'],functions['_disabled_debug_dict_layout'][0])
                if type(arg)is not int or arg!=manager_data['_disable']:raise ValueError('original logging disable getter required')
        elif role in('_acquireLock','_releaseLock'):
            if event=='return'and arg is not None:raise ValueError('native original logging lock return required')
        else:raise ValueError('role outside closed disabled SDK debug chain')


def _disabled_debug_reader_current(manifest):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    head=globals().get('_header_manifest_native')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_header_manifest_native'
            or head.__name__!='_header_manifest_native'or head.__globals__ is not globals()):return False
    validator,proof=_origin(__name__,'_header_manifest_native')
    if validator is not _header_manifest_native or not validator(manifest)or not proof.matches(validator):return False
    if type(source)is not ModuleType:return False
    head=vars(source).get('disabled_debug_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='disabled_debug_source_data'or head.__name__!='disabled_debug_source_data'
            or head.__globals__ is not vars(source)):return False
    factory,binding=_origin('trading.original_futures_phase_snapshot','disabled_debug_source_data')
    if factory is not head:return False
    current=factory(None)
    return current['manifest']==manifest and binding.matches(factory)


def _header_mapping_definitions(data):
    """Exact original class/slot ABI, never arbitrary Mapping dispatch."""
    private=data['private_module'];public=data['facade_module'];meta=data['abc_meta']
    structures=sys.modules.get('requests.structures');abc_module=data['abc_module']
    if(type(private)is not ModuleType or type(public)is not ModuleType or type(structures)is not ModuleType
            or sys.modules.get('_collections_abc')is not private or sys.modules.get('collections.abc')is not public
            or sys.modules.get('abc')is not abc_module or type(abc_module)is not ModuleType
            or vars(abc_module).get('ABCMeta')is not meta or type(meta)is not type
            or meta.__getattribute__ is not type.__getattribute__ or meta.__call__ is not type.__call__):
        raise ValueError('original session-header class modules/metaclass required')
    definitions={'private_module':private,'facade_module':public,'structures_module':structures,'meta':meta}
    for key,name,module in(('mapping','Mapping',private),('view','MappingView',private),
            ('keys_view','KeysView',private),('mutable','MutableMapping',private),
            ('cid','CaseInsensitiveDict',structures)):
        cls=vars(module).get(name)
        if(type(cls)is not meta or cls.__getattribute__ is not object.__getattribute__
                or cls.__setattr__ is not object.__setattr__ or cls.__new__ is not object.__new__):
            raise ValueError('closed original header class/object access required')
        if module is private and vars(public).get(name)is not cls:
            raise ValueError('original header Mapping facade class alias changed')
        if any(type(key)is not str for key in vars(cls)):
            raise ValueError('native original header class keys required')
        definitions[key]=cls
    if(vars(structures).get('MutableMapping')is not definitions['mutable']
            or vars(structures).get('OrderedDict')is not OrderedDict
            or '_store'in vars(definitions['cid'])):
        raise ValueError('original header store/Mapping aliases required')
    slot=vars(definitions['view']).get('_mapping')
    dictionary=vars(definitions['cid']).get('__dict__')
    if(type(slot)is not MemberDescriptorType or slot.__objclass__ is not definitions['view']
            or type(dictionary)is not GetSetDescriptorType or dictionary.__objclass__ is not definitions['cid']
            or '_mapping'in vars(definitions['keys_view'])
            or definitions['keys_view'].__bases__[0]is not definitions['view']):
        raise ValueError('original header view slot/base required')
    definitions.update(slot=slot,dictionary=dictionary,store_type=OrderedDict,generator_type=GeneratorType)
    for key,row in data['rows'].items():
        module_name,name=key.split(':',1);cls_name,method_name=name.split('.')
        module=(private if module_name=='_collections_abc'else structures if module_name=='requests.structures'
            else sys.modules.get('ccxt.base.exchange'))
        if type(module)is not ModuleType:raise ValueError('original header method module required')
        cls=vars(module).get(cls_name)
        if type(cls)is not(type if module_name=='ccxt.base.exchange'else meta):
            raise ValueError('native original header method class required')
        if vars(cls).get(method_name)is not row['function']:
            raise ValueError('original header method slot changed')
    for cls,name,key in((definitions['cid'],'keys','_collections_abc:Mapping.keys'),
            (definitions['keys_view'],'__init__','_collections_abc:MappingView.__init__'),
            (definitions['keys_view'],'__iter__','_collections_abc:KeysView.__iter__')):
        expected=data['rows'][key]['function'];resolved=None
        for base in cls.__mro__:
            if type(base)is not meta and type(base)is not type:
                raise ValueError('native original header MRO required')
            namespace=vars(base)
            if any(type(member)is not str for member in namespace):raise ValueError('native header MRO keys required')
            if name in namespace:resolved=namespace[name];break
        if resolved is not expected:raise ValueError('original inherited header protocol slot changed')
    return definitions


def _header_store_identity(headers,definitions):
    """Private reference snapshot only: no header values leave this object."""
    if type(headers)is not definitions['cid']:raise ValueError('own exact original header receiver required')
    namespace=definitions['dictionary'].__get__(headers,definitions['cid'])
    if type(namespace)is not dict or len(namespace)!=1:raise ValueError('closed original header object state required')
    store=None
    for key,value in dict.items(namespace):
        if type(key)is not str or key!='_store':raise ValueError('native original header object key required')
        store=value
    if type(store)is not definitions['store_type']or len(store)>_MAX_ROWS:
        raise ValueError('bounded exact original header store required')
    # OrderedDict iteration itself hashes keys. Native base-dict preflight first.
    for key in dict.__iter__(store):
        if type(key)is not str or not 0<len(key)<=4096:raise ValueError('native original lower header keys required')
    result=[];characters=0
    for key,value in store.items():
        if(type(value)is not tuple or len(value)!=2 or type(value[0])is not str
                or not 0<len(value[0])<=4096 or(type(value[1])is not str and type(value[1])is not bytes)):
            raise ValueError('closed native original header values required')
        characters+=len(key)+len(value[0])+len(value[1])
        if characters>_MAX_CALL_BYTES or value[0].lower()!=key:raise ValueError('bounded original header identity required')
        result.append((key,value,value[0],value[1]))
    return store,tuple(result)


def _header_mapping_prepare(native,phase,functions):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    if type(source)is not ModuleType:raise ValueError('original header source module required')
    head=vars(source).get('header_mapping_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='header_mapping_source_data'or head.__name__!='header_mapping_source_data'
            or head.__globals__ is not vars(source)):
        raise ValueError('native original header source factory required')
    factory,binding=_origin('trading.original_futures_phase_snapshot','header_mapping_source_data')
    if factory is not head:raise ValueError('original header source factory alias changed')
    data=factory(phase)
    if not binding.matches(factory):raise ValueError('original header source factory changed')
    definitions=functions['_header_mapping_definitions'][0](data)
    get=native['lease']['get'];session=native['lease']['session'];headers=get(session,'headers',None)
    store,snapshot=functions['_header_store_identity'][0](headers,definitions)
    bindings={key:functions['_native_frame_binding'][0](row['function'],row['binding'],native['identity'])
        for key,row in data['rows'].items()}
    layout=tuple((cls,cls.__bases__,cls.__mro__)for cls in
        (definitions['mapping'],definitions['view'],definitions['keys_view'],definitions['mutable'],definitions['cid']))
    bank=dict(data=data,manifest=data['manifest'],definitions=definitions,bindings=bindings,layout=layout,
        get=get,session=session,headers=headers,store=store,store_snapshot=snapshot,scopes={},complete=0)
    if not functions['_header_mapping_current'][0](native,bank,functions):
        raise ValueError('original own session-header protocol changed at PRE')
    return bank


def _header_mapping_current(native,bank,functions):
    if not functions['_participant_lease_current'][0](native,native['lease']):return False
    if(bank['get']is not native['lease']['get']or bank['session']is not native['lease']['session']
            or bank['get'](bank['session'],'headers',None)is not bank['headers']):return False
    current=functions['_header_mapping_definitions'][0](bank['data'])
    if any(current[key]is not value for key,value in bank['definitions'].items()):return False
    for cls,bases,mro in bank['layout']:
        if(len(cls.__bases__)!=len(bases)or any(a is not b for a,b in zip(cls.__bases__,bases))
                or len(cls.__mro__)!=len(mro)or any(a is not b for a,b in zip(cls.__mro__,mro))):return False
    store,snapshot=functions['_header_store_identity'][0](bank['headers'],current)
    if store is not bank['store']or len(snapshot)!=len(bank['store_snapshot']):return False
    if any(any(a is not b for a,b in zip(row,saved))for row,saved in zip(snapshot,bank['store_snapshot'])):return False
    for key,row in bank['data']['rows'].items():
        function=row['function']
        if(type(function)is not FunctionType
                or not functions['_native_frame_matches'][0](bank['bindings'][key],function,native['identity_current'])
                or type(function.__name__)is not str or type(function.__code__.co_name)is not str
                or function.__name__!=function.__code__.co_name):
            return False
    return True


def _header_mapping_scope(bank,frame):
    parent=frame
    for _ in range(96):
        if parent is None:break
        scope=bank['scopes'].get(id(parent))
        if scope is not None and scope['parent']is parent:return scope
        parent=parent.f_back
    raise ValueError('actual own session-header conversion parent missing')


def _requests_mapping_source_data():
    """Only the already qualified Session.prepare_request class boundary.

    Merge helpers are descendants, not new qualified function/default roles.
    The two source CALL sites delimit header merge and PreparedRequest.prepare.
    """
    from pathlib import Path
    import hashlib
    from trading.native_training_qualification import _origin
    module=sys.modules.get('requests.sessions')
    if type(module)is not ModuleType:raise ValueError('original Requests Session module required')
    namespace=vars(module)
    if any(type(key)is not str for key in namespace):raise ValueError('native Session module keys required')
    owner=namespace.get('Session')
    if type(owner)is not type or any(type(key)is not str for key in vars(owner)):
        raise ValueError('original Session class required')
    function=vars(owner).get('prepare_request')
    if(type(function)is not FunctionType or type(function.__module__)is not str
            or type(function.__qualname__)is not str or type(function.__name__)is not str
            or function.__module__!='requests.sessions'or function.__qualname__!='Session.prepare_request'
            or function.__name__!='prepare_request'or function.__globals__ is not namespace
            or type(function.__code__.co_name)is not str or type(function.__code__.co_qualname)is not str
            or type(function.__code__.co_filename)is not str or type(namespace.get('__file__'))is not str):
        raise ValueError('native original Session prepare metadata required')
    path=Path(namespace['__file__']).resolve(strict=True)
    if Path(function.__code__.co_filename).resolve(strict=True)!=path:
        raise ValueError('original Session prepare source path required')
    original,binding=_origin('requests.sessions','Session.prepare_request')
    if original is not function:raise ValueError('original Session prepare alias differs')
    raw=path.read_bytes()
    if len(raw)>2*1024*1024:raise ValueError('bounded Session source required')
    positions={prefix:[i+1 for i,line in enumerate(raw.replace(b'\r\n',b'\n').splitlines())if line.lstrip()==prefix]
        for prefix in(b'headers=merge_setting(',b'p.prepare(')}
    if any(len(lines)!=1 for lines in positions.values()):raise ValueError('two original Session header source CALL sites required')
    qualification=sys.modules.get('trading.native_training_qualification');source_helpers={}
    if type(qualification)is not ModuleType or any(type(key)is not str for key in vars(qualification)):
        raise ValueError('native original source compiler module required')
    for name in('_origin_source_compile','_origin_source_occurrences'):
        head=vars(qualification).get(name)
        if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                or type(head.__name__)is not str or head.__module__!='trading.native_training_qualification'
                or head.__qualname__!=name or head.__name__!=name or head.__globals__ is not vars(qualification)):
            raise ValueError('native original source compiler head required')
        helper,hbinding=_origin('trading.native_training_qualification',name)
        if helper is not head:raise ValueError('original source compiler alias changed')
        source_helpers[name]=(helper,hbinding)
    source_key,root=source_helpers['_origin_source_compile'][0](path,raw,{})
    occurrences=source_helpers['_origin_source_occurrences'][0](source_key,root,'Session.prepare_request')
    if(len(occurrences)!=1 or type(occurrences[0])is not CodeType or occurrences[0].co_code!=function.__code__.co_code
            or not all(binding.matches(helper)for helper,binding in source_helpers.values())):
        raise ValueError('original compiled Session method Source-PC required')
    lines={row[0]for row in positions.values()}
    ranges=tuple((a,b)for a,b,line in occurrences[0].co_lines()if line in lines and a<b)
    if not ranges or not binding.matches(function):raise ValueError('current original Session prepare Source-PC required')
    manifest=dict(kind='closed_original_requests_header_parent_v3',module='requests.sessions',qualname='Session.prepare_request',
        parent_profile_sha256=binding.sha256,source_sha256=hashlib.sha256(raw).hexdigest(),pc_ranges=[list(item)for item in ranges],
        descendant_global_dependencies_verified=False,descendant_defaults_verified=False,source_authority_verified=False)
    return dict(function=function,owner=owner,module=module,namespace=namespace,binding=binding,ranges=ranges,manifest=manifest)


def _requests_mapping_prepare(native,functions):
    data=functions['_requests_mapping_source_data'][0]()
    if(data['manifest']['parent_profile_sha256']!=native['transport']['profiles']['session.prepare_request']
            or data['manifest']['source_sha256']!=native['transport']['profiles']['whole_source.requests.sessions']):
        raise ValueError('Requests parent differs from original named transport bank')
    snapshot=functions['_participant_transport_snapshot'][0](data['function'],native)
    return dict(data=data,snapshot=snapshot,session=native['lease']['session'],active={},counts={},calls=0,returns=0)


def _requests_mapping_parent_current(native,bank,functions):
    namespace=bank['data']['namespace'];owner=bank['data']['owner']
    if(len(namespace)>4096 or any(type(key)is not str for key in dict.__iter__(namespace))
            or type(owner)is not type or len(vars(owner))>4096 or any(type(key)is not str for key in vars(owner))
            or sys.modules.get('requests.sessions')is not bank['data']['module']or namespace.get('Session')is not owner):return False
    return(functions['_participant_lease_current'][0](native,native['lease'])
        and functions['_participant_transport_current'][0](bank['snapshot'],native)
        and bank['session']is native['lease']['session']
        and native['lease']['get'](bank['session'],'prepare_request',None)is bank['data']['function']
        and vars(owner).get('prepare_request')is bank['data']['function'])


def _requests_mapping_delegate(state,row,frame,event):
    """Separate registered shared Mapping/URI code under its owned parent.

    No individual descendant source/default or header-receiver proof is issued.
    Original SDK575 and original SDK urllib ancestors retain strict protocols.
    """
    native=state['native'];functions=state['functions'];headers=native['header_mapping'];bank=native['requests_mapping']
    parent=frame;source_parent=None
    try:
        for _ in range(96):
            if parent is None:break
            existing=headers['scopes'].get(id(parent))
            if existing is not None and existing['parent']is parent:return False
            sdk=native['functions'].get('urlencode')
            if sdk is not None and parent.f_code is sdk[1]and parent.f_globals is sdk[2]:return False
            if parent.f_code is bank['snapshot']['code']and parent.f_globals is bank['snapshot']['namespace']:
                source_parent=parent;break
            parent=parent.f_back
        if source_parent is None:return False
        if(not functions['_requests_mapping_parent_current'][0](native,bank,functions)
                or source_parent.f_locals.get('self')is not bank['session']
                or not any(a<=source_parent.f_lasti<b for a,b in bank['data']['ranges'])):
            raise ValueError('exact own original Requests header transport parent required')
        # Same held shared code/default/class bank as the SDK path, first before
        # any comparisons of live function Code metadata. No source I/O here.
        uri=row.get('urllib')is True
        if uri:
            value=native['urllib']
            if not functions['_participant_urllib_current'][0](value,native):raise ValueError('original shared URI bank/default reference changed')
            names=[name for name in('urlencode','quote_plus','quote','quote_from_bytes')if value['rows'][name]['function']is row['function']]
            if len(names)!=1:raise ValueError('shared URI role outside the closed original bank')
            name=names[0];original=value['rows'][name]
            if(frame.f_code is not original['code']or frame.f_globals is not original['namespace']):
                raise ValueError('original shared URI Code/Globals required')
            if name=='urlencode'and frame.f_locals.get('quote_via')is not value['rows']['quote_plus']['function']:
                raise ValueError('Requests urlencode must use its original quote_plus default')
            role_key='urllib.'+name
        else:role_key=row['header_role']
        if not uri and role_key!='header_genexpr'and not functions['_native_frame_matches'][0](
                row['snapshot'],row['function'],native['identity_current']):
            raise ValueError('original shared mapping function/default changed')
        if not uri and role_key=='header_genexpr':
            factory=headers['data']['rows']['requests.structures:CaseInsensitiveDict.__iter__']['function']
            if frame.f_code is not headers['data']['generator_code']or frame.f_globals is not factory.__globals__:
                raise ValueError('original source-born shared iterator Code/Globals required')
        elif not uri and(frame.f_code is not row['snapshot']['code']or frame.f_globals is not row['snapshot']['namespace']):
            raise ValueError('original shared mapping Code/Globals required')
        if not functions['_header_mapping_current'][0](native,headers,functions):
            raise ValueError('original shared header class/slot/store changed')
        if event=='call'and bank['calls']>=_MAX_ROWS*_MAX_FRAMES:raise ValueError('Requests mapping delegation budget')
        key=id(frame);counts=bank['counts'].setdefault(role_key,dict(call=0,return_count=0))
        if event=='call':
            if key in bank['active']or len(bank['active'])>=_MAX_FRAMES:raise ValueError('Requests mapping frame budget/identity conflict')
            bank['active'][key]=(frame,source_parent);counts['call']+=1;bank['calls']+=1
        elif event=='return':
            held=bank['active'].get(key)
            if held is None or held[0]is not frame or held[1]is not source_parent:raise ValueError('same Requests mapping return frame required')
            bank['active'].pop(key);counts['return_count']+=1;bank['returns']+=1
        else:raise ValueError('original Requests mapping CALL/RETURN required')
        return True
    finally:parent=None;source_parent=None


def _requests_mapping_return(state,frame):
    bank=state['native'].get('requests_mapping')
    if bank is None:return # existing narrow non-header Unit callers have no bank
    if frame.f_code is not bank['snapshot']['code']or frame.f_globals is not bank['snapshot']['namespace']:return
    if(not state['functions']['_requests_mapping_parent_current'][0](state['native'],bank,state['functions'])
            or frame.f_locals.get('self')is not bank['session']):raise ValueError('original Requests return owner/alias/default/lease differs')
    if any(parent is frame for _child,parent in bank['active'].values()):raise ValueError('Requests mapping child return missing')


def _requests_mapping_reader_current(manifest):
    from trading.native_training_qualification import _origin
    head=globals().get('_header_manifest_native')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_header_manifest_native'
            or head.__name__!='_header_manifest_native'or head.__globals__ is not globals()):return False
    validator,vbinding=_origin(__name__,'_header_manifest_native')
    if validator is not head or not validator(manifest)or not vbinding.matches(validator):return False
    head=globals().get('_requests_mapping_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_requests_mapping_source_data'
            or head.__name__!='_requests_mapping_source_data'or head.__globals__ is not globals()):return False
    helper,binding=_origin(__name__,'_requests_mapping_source_data')
    if helper is not head:return False
    data=helper()
    return data['manifest']==manifest and binding.matches(helper)


def _transport_debug_source_data(phase):
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    if type(source)is not ModuleType:raise ValueError('original transport logging source module required')
    head=vars(source).get('transport_debug_source_data')
    if(type(head)is not FunctionType or type(head.__name__)is not str or type(head.__module__)is not str
            or type(head.__qualname__)is not str or head.__name__!='transport_debug_source_data'
            or head.__module__!='trading.original_futures_phase_snapshot'or head.__qualname__!='transport_debug_source_data'
            or head.__globals__ is not vars(source)):raise ValueError('native original transport logging source factory required')
    factory,binding=_origin('trading.original_futures_phase_snapshot','transport_debug_source_data')
    if factory is not head:raise ValueError('original transport logging factory alias changed')
    data=factory(phase)
    if not binding.matches(factory):raise ValueError('original transport logging factory changed after call')
    return data


def _transport_debug_prepare(native,phase,functions,sdk_debug=None):
    if sdk_debug is not None and (
        sdk_debug['source_phase'] is not phase or sdk_debug['source_receiver'] is not native['receiver']
    ):
        raise ValueError('original SDK debug source phase/receiver changed')
    data=functions['_transport_debug_source_data'][0](phase)
    if sdk_debug is None:
        sdk_debug=functions['_disabled_debug_prepare'][0](native,phase,functions)
    elif not functions['_disabled_debug_current'][0](native,sdk_debug,functions,check_fetch_alias=True):
        raise ValueError('original SDK debug state changed during HTTPS preparation')
    # The phase source bindings are shared; each observer owns its occurrences.
    bank=dict(sdk_debug)
    module=data['module'];namespace=data['namespace']
    if type(module)is not ModuleType or any(type(key)is not str for key in namespace):raise ValueError('native pool logger namespace required')
    bank.update(logger=namespace.get('log'),parent_data=data,active={},parents={},counts={},parent_counts={},calls=0,returns=0,complete=0,scopes={})
    targets=[target for target in native['transport']['targets']if type(target)is FunctionType
        and type(target.__module__)is str and type(target.__qualname__)is str
        and target.__module__=='requests.adapters'and target.__qualname__=='HTTPAdapter.send']
    if len(targets)!=1:raise ValueError('one original own adapter-send anchor required')
    bank['adapter_function']=targets[0];bank['adapter_snapshot']=functions['_participant_transport_snapshot'][0](targets[0],native)
    policy=sys.modules.get('config.native_tls_policy')
    if type(policy)is not ModuleType or any(type(key)is not str for key in vars(policy)):raise ValueError('native original TLS policy module required')
    bank['policy']=policy;bank['pool_class']=vars(policy).get('_PinnedHTTPSConnectionPool');bank['adapter_class']=vars(policy).get('_PinnedAdapter')
    bank['connection_class']=vars(policy).get('_PinnedHTTPSConnection')
    if any(type(bank[key])is not type for key in('pool_class','adapter_class','connection_class')):
        raise ValueError('exact native TLS transport classes required')
    bank['adapter_contexts']=tuple((adapter,native['lease']['get'](adapter,'_native_context',None))for _name,adapter in native['lease']['held'])
    if any(context is None for _adapter,context in bank['adapter_contexts']):raise ValueError('held original own adapter contexts required')
    if not functions['_transport_debug_current'][0](native,bank,functions):raise ValueError('original HTTPS DEBUG must be disabled')
    return bank


def _transport_debug_current(native,bank,functions):
    if not functions['_participant_lease_current'][0](native,native['lease']):return False
    if not functions['_participant_transport_current'][0](bank['adapter_snapshot'],native):return False
    get=native['lease']['get']
    if any(get(adapter,'_native_context',None)is not context for adapter,context in bank['adapter_contexts']):return False
    policy=bank['policy'];data=bank['parent_data'];module=data['module'];namespace=data['namespace']
    if(type(policy)is not ModuleType or sys.modules.get('config.native_tls_policy')is not policy
            or any(type(key)is not str for key in vars(policy))or type(module)is not ModuleType
            or sys.modules.get('urllib3.connectionpool')is not module or vars(module)is not namespace
            or any(type(key)is not str for key in namespace)or namespace.get('log')is not bank['logger']):return False
    for key,name in(('pool_class','_PinnedHTTPSConnectionPool'),('adapter_class','_PinnedAdapter'),('connection_class','_PinnedHTTPSConnection')):
        cls=bank[key]
        if(type(cls)is not type or vars(policy).get(name)is not cls or get(cls,'__getattribute__',None)is not object.__getattribute__
                or any(type(base)is not type for base in cls.__mro__)):return False
    for qualname,row in data['rows'].items():
        function=row['function'];owner=row['owner']
        # Held Code/default tuple/global identities precede all live metadata.
        if(type(function)is not FunctionType or function.__code__ is not row['code']or function.__globals__ is not namespace
                or function.__defaults__ is not row['defaults']or function.__kwdefaults__ is not None
                or function.__closure__ is not None or type(owner)is not type
                or any(type(key)is not str for key in vars(owner))or vars(owner).get(row['name'])is not function
                or type(function.__name__)is not str or type(function.__module__)is not str or type(function.__qualname__)is not str
                or type(function.__code__.co_name)is not str or type(function.__code__.co_filename)is not str
                or function.__name__!=row['name']or function.__qualname__!=qualname or function.__module__!='urllib3.connectionpool'
                or function.__code__.co_name!=row['name']or function.__code__.co_filename!=row['filename']):return False
        if namespace.get(qualname.split('.')[0])is not owner:return False
        defaults=function.__defaults__
        if defaults is not None and(type(defaults)is not tuple or len(defaults)!=len(row['default_refs'])
                or any(a is not b for a,b in zip(defaults,row['default_refs']))):return False
        if row['name']=='_make_request'and namespace.get('_DEFAULT_TIMEOUT')is not row['sentinel']:return False
    return functions['_disabled_debug_logger_current'][0](native,bank,functions,sdk=False)


def _transport_debug_join(native,bank,functions,parent,*,require_pc):
    row=next((row for row in bank['parent_data']['rows'].values()if parent.f_code is row['code']
        and parent.f_globals is row['namespace']),None)
    if row is None:raise ValueError('original HTTPS debug parent Code/Globals required')
    if require_pc and not any(a<=parent.f_lasti<b for a,b in row['ranges']):raise ValueError('original HTTPS debug Source-PC required')
    pool=parent.f_locals.get('self');get=native['lease']['get'];cursor=parent.f_back;adapter_frame=None
    try:
        for _ in range(96):
            if cursor is None:break
            if(cursor.f_code is bank['adapter_snapshot']['code']and cursor.f_globals is bank['adapter_snapshot']['namespace']):
                adapter_frame=cursor;break
            cursor=cursor.f_back
        if adapter_frame is None:raise ValueError('actual original own HTTPAdapter.send frame required')
        adapter=adapter_frame.f_locals.get('self')
        if(type(adapter)is not bank['adapter_class']or not any(adapter is held for _name,held in native['lease']['held'])
                or type(pool)is not bank['pool_class']or adapter_frame.f_locals.get('conn')is not pool):
            raise ValueError('same original adapter conn/pool identity required')
        context=get(adapter,'_native_context',None);kw=get(pool,'conn_kw',None)
        if(type(kw)is not dict or any(type(key)is not str for key in kw)or context is None
                or kw.get('ssl_context')is not context or get(pool,'ConnectionCls',None)is not bank['connection_class']):
            raise ValueError('same own native HTTPS pool context/connection class required')
        return(adapter_frame,pool,adapter)
    finally:cursor=None;adapter_frame=None


def _transport_debug_delegate(state,row,frame,event,arg):
    """Only these six shared logging roles under exact own HTTPS parents.

    Library occurrences stay outside SDK counts, event chain and SDK proofs.
    """
    native=state['native'];functions=state['functions'];bank=native.get('transport_debug')
    if bank is None:return False
    role=row['logging_role'];parent=frame.f_back;cursor=frame;scope=None
    try:
        # SDK logger scope and direct SDK fetch always retain strict priority.
        sdk=native['disabled_debug'];fetch=sdk['data']['rows']['ccxt.base.exchange:Exchange.fetch']['function']
        if parent is not None and parent.f_code is fetch.__code__ and parent.f_globals is fetch.__globals__:return False
        for _ in range(96):
            if cursor is None:break
            own=sdk['scopes'].get(id(cursor))
            if own is not None and own['frame']is cursor:return False
            found=bank['scopes'].get(id(cursor))
            if found is not None and found['frame']is cursor:scope=found;break
            cursor=cursor.f_back
        if scope is None:
            if role!='Logger.debug'or event!='call'or parent is None:return False
            if not any(parent.f_code is item['code']and parent.f_globals is item['namespace']for item in bank['parent_data']['rows'].values()):return False
        if not functions['_transport_debug_current'][0](native,bank,functions):raise ValueError('original own HTTPS logging source/state changed')
        target=bank['data']['rows'].get('logging:'+role)
        if(target is None or frame.f_code is not target['function'].__code__ or frame.f_globals is not target['function'].__globals__):
            raise ValueError('actual original transport logging Code/Globals required')
        if scope is None:
            if len(bank['scopes'])>=_MAX_FRAMES or id(frame)in bank['scopes']:raise ValueError('transport debug scope budget/duplicate')
            join=functions['_transport_debug_join'][0](native,bank,functions,parent,require_pc=True)
            parent_name=next(name for name,item in bank['parent_data']['rows'].items()if parent.f_code is item['code'])
            scope=dict(frame=frame,parent=parent,parent_name=parent_name,join=join,enabled_frame=None,checked=False)
            bank['scopes'][id(frame)]=scope
            held=bank['parents'].get(id(parent))
            if held is not None and(held[0]is not parent or any(a is not b for a,b in zip(held[1],join))):
                raise ValueError('transport parent/adapter/pool join changed')
            if len(bank['parents'])>=_MAX_FRAMES and held is None:raise ValueError('transport parent frame budget')
            bank['parents'][id(parent)]=(parent,join)
        join=functions['_transport_debug_join'][0](native,bank,functions,scope['parent'],require_pc=True)
        if any(a is not b for a,b in zip(join,scope['join'])):raise ValueError('same actual HTTPS logging parent join required')
        values=frame.f_locals;logger=bank['logger']
        if role=='Logger.debug':
            if frame is not scope['frame']or values.get('self')is not logger:raise ValueError('exact original pool logger required')
            parent_count=bank['parent_counts'].setdefault(scope['parent_name'],dict(call=0,return_count=0))
            if event=='call':parent_count['call']+=1
            if event=='return':
                if arg is not None or not scope['checked']or scope['enabled_frame']is not None:raise ValueError('actual disabled pool debug return required')
                parent_count['return_count']+=1;bank['complete']+=1;bank['scopes'].pop(id(frame));scope.clear()
        elif role=='Logger.isEnabledFor':
            if(values.get('self')is not logger or type(values.get('level'))is not int or values['level']!=10
                    or parent is not scope['frame']):raise ValueError('actual own pool DEBUG query required')
            if event=='call':
                if scope['enabled_frame']is not None or scope['checked']:raise ValueError('one original pool DEBUG query required')
                scope['enabled_frame']=frame
            elif frame is not scope['enabled_frame']or arg is not False:raise ValueError('actual pool DEBUG query must return False')
            else:scope['enabled_frame']=None;scope['checked']=True
        else:
            if parent is not scope['enabled_frame']:raise ValueError('original disabled pool query child required')
            if role=='Logger.getEffectiveLevel':
                if values.get('self')is not logger or event=='return'and(type(arg)is not int or arg<=10):raise ValueError('disabled original pool effective level required')
            elif role=='Manager.disable':
                if values.get('self')is not bank['manager']:raise ValueError('same original pool logging manager required')
                if event=='return':
                    values=functions['_disabled_debug_dict_read'][0](bank['manager'],bank['layouts']['Manager'],functions['_disabled_debug_dict_layout'][0])
                    if type(arg)is not int or arg!=values['_disable']:raise ValueError('original pool manager disable result required')
            elif role in('_acquireLock','_releaseLock'):
                if event=='return'and arg is not None:raise ValueError('original pool logging lock return required')
            else:raise ValueError('role outside closed original pool DEBUG chain')
        counts=bank['counts'].setdefault(role,dict(call=0,return_count=0));key=id(frame)
        if event=='call':
            if(bank['calls']>=_MAX_ROWS*_MAX_FRAMES or key in bank['active']or len(bank['active'])>=_MAX_FRAMES):
                raise ValueError('bounded transport logging occurrence required')
            bank['active'][key]=frame;counts['call']+=1;bank['calls']+=1
        elif event=='return':
            if bank['active'].get(key)is not frame:raise ValueError('same actual pool logging CALL/RETURN required')
            bank['active'].pop(key);counts['return_count']+=1;bank['returns']+=1
        else:raise ValueError('transport logging event outside CALL/RETURN')
        return True
    finally:parent=None;cursor=None;scope=None


def _transport_debug_parent_return(state,frame):
    native=state['native'];bank=native.get('transport_debug')
    if bank is None:return
    held=bank['parents'].get(id(frame))
    if held is None:return
    functions=state['functions']
    if(held[0]is not frame or not functions['_transport_debug_current'][0](native,bank,functions)
            or any(scope['parent']is frame for scope in bank['scopes'].values())):
        raise ValueError('transport logging parent return missing child or current source')
    join=functions['_transport_debug_join'][0](native,bank,functions,frame,require_pc=False)
    if any(a is not b for a,b in zip(join,held[1])):raise ValueError('transport parent return pool/adapter changed')
    bank['parents'].pop(id(frame))


def _transport_debug_reader_current(manifest):
    from trading.native_training_qualification import _origin
    head=globals().get('_header_manifest_native')
    if(type(head)is not FunctionType or type(head.__name__)is not str or type(head.__module__)is not str
            or type(head.__qualname__)is not str or head.__name__!='_header_manifest_native'
            or head.__module__!=__name__ or head.__qualname__!='_header_manifest_native'or head.__globals__ is not globals()):return False
    validator,binding=_origin(__name__,'_header_manifest_native')
    if validator is not head or not validator(manifest)or not binding.matches(validator):return False
    head=globals().get('_transport_debug_source_data')
    if(type(head)is not FunctionType or type(head.__name__)is not str or type(head.__module__)is not str
            or type(head.__qualname__)is not str or head.__name__!='_transport_debug_source_data'
            or head.__module__!=__name__ or head.__qualname__!='_transport_debug_source_data'or head.__globals__ is not globals()):return False
    factory,proof=_origin(__name__,'_transport_debug_source_data')
    if factory is not head:return False
    current=factory(None)
    return current['manifest']==manifest and proof.matches(factory)


def _transport_header_prepare(*, consumer=False):
    """Source-bound private lifecycle for request header consumption."""
    from trading import original_futures_phase_snapshot as source
    from trading.native_training_qualification import _origin
    factory, proof = _origin(source.__name__, 'transport_header_source_data')
    if factory is not vars(source).get('transport_header_source_data'):
        raise ValueError('original transport header source helper changed')
    rows = factory(consumer=consumer)
    if not proof.matches(factory):
        raise ValueError('original transport header source helper changed after read')
    # This exact marker admission table serves both the product observer and TLS LAB.
    by_code = {id(rows[key]['code']): key for key in ('urlopen', 'copy', 'request', 'build_response', 'session_send')}
    if len(by_code) != 5:
        raise ValueError('distinct original transport header marker Code required')
    consumer_keys = ('session_request', 'exchange_fetch', 'response_text', 'response_status',
                     'exchange_fetch2', 'raw_response_closed', 'market_sort_by')
    consumer_by_code = {id(rows[key]['code']): key for key in consumer_keys} if consumer else {}
    if consumer:
        consumer_by_code[id(rows['market_sort_by']['key_generator'])] = 'market_sort_key'
        if len(consumer_by_code) != len(consumer_keys) + 1 or set(by_code) & set(consumer_by_code):
            raise ValueError('distinct original private consumer Code required')
    weakref_module = sys.modules.get('_weakref') if consumer else None
    raw_ref = _RAW_REFERENCE_TYPE if consumer else None
    # CPython's immutable, non-heap ReferenceType cannot be a Python alias class.
    if consumer and (type(weakref_module) is not ModuleType or type(raw_ref) is not type
                     or raw_ref.__flags__ & ((1 << 8) | (1 << 9)) != (1 << 8)
                     or raw_ref.__name__ != 'ReferenceType' or raw_ref.__module__ != 'weakref'
                     or vars(weakref_module).get('ReferenceType') is not raw_ref
                     or vars(weakref_module).get('ref') is not raw_ref or ref is not raw_ref):
        raise ValueError('actual native weak reference type required')
    return dict(rows=rows, by_code=by_code, copies={}, requests={}, active={},
                consumer_by_code=consumer_by_code, consumers={}, consumer_complete=0,
                raw_cleanup={}, raw_cleanup_complete=0, raw_ref=raw_ref, market_sorts={},
                weakref_module=weakref_module,
                calls=0, returns=0, complete=0, failed=0, response_builds={}, responses={},
                response_active={}, response_complete=0, response_build_returns=0, response_send_returns=0,
                response_counts=dict(encoding=[0, 0], redirect=[0, 0], location=[0, 0]))


def _transport_header_current(bank, fresh=None):
    weakref_module = bank['weakref_module']
    raw_ref = bank['raw_ref']
    if weakref_module is not None and (sys.modules.get('_weakref') is not weakref_module
            or raw_ref is not _RAW_REFERENCE_TYPE or type(raw_ref) is not type
            or raw_ref.__flags__ & ((1 << 8) | (1 << 9)) != (1 << 8)
            or vars(weakref_module).get('ReferenceType') is not raw_ref
            or vars(weakref_module).get('ref') is not raw_ref or ref is not raw_ref
            or (fresh is not None and (fresh['raw_ref'] is not raw_ref
                                       or fresh['weakref_module'] is not weakref_module))):
        return False
    for key, row in bank['rows'].items():
        function = row['function']
        namespace = row['namespace']
        owner = row['owner']
        if (sys.modules.get(row['module_key']) is not row['module']
                or vars(row['module']) is not namespace
                or type(namespace.get('__name__')) is not str
                or namespace['__name__'] != row['module_label']
                or (row['owner_name'] is not None and namespace.get(row['owner_name']) is not owner)
                or vars(owner).get(row['member']) is not row['slot'] or function.__code__ is not row['code']
                or function.__globals__ is not namespace or function.__defaults__ is not row['defaults']
                or function.__kwdefaults__ is not row['keywords'] or function.__closure__ is not row['closure']):
            return False
        facade = row['facade']
        if facade is not None and (sys.modules.get('collections.abc') is not facade
                or vars(facade).get(row['owner_name']) is not owner):
            return False
        if row['keywords'] is not None:
            if (len(row['keywords']) != len(row['keyword_refs'])
                    or any(type(name) is not str for name in dict.__iter__(row['keywords']))
                    or any(row['keywords'].get(name) is not value for name, value in row['keyword_refs'])):
                return False
        if key in ('urlopen', 'make_request') and namespace.get('_DEFAULT_TIMEOUT') is not row['sentinel']:
            return False
        if key in ('pinned_request', 'pinned_session_send') and row['closure'][0].cell_contents is not owner:
            return False
        if key in ('redirect_property', 'response_text', 'raw_response_closed') and (row['slot'].fget is not function
                or row['slot'].fset is not None or row['slot'].fdel is not None):
            return False
        if key in ('response_text', 'response_status') and (owner.__bases__ != (object,)
                or owner.__getattribute__ is not object.__getattribute__
                or owner.__setattr__ is not object.__setattr__):
            return False
        if key == 'exchange_fetch2' and (row['defaults'][2] or row['defaults'][5]):
            return False
        if key == 'market_sort_by' and row['slot'].__func__ is not function:
            return False
        if key == 'market_load_markets' and row['defaults'][1]:
            return False
        if key == 'raw_response_closed':
            io_module, io_owner, raw_base = row['owner_bridge']
            if (sys.modules.get('io') is not io_module or namespace.get('io') is not io_module
                    or vars(io_module).get('IOBase') is not io_owner or namespace.get('BaseHTTPResponse') is not raw_base
                    or owner.__bases__ != (raw_base,) or raw_base.__bases__ != (io_owner,)
                    or owner.__getattribute__ is not object.__getattribute__
                    or owner.__setattr__ is not object.__setattr__):
                return False
        if fresh is not None:
            post = fresh['rows'][key]
            if key == 'raw_response_closed' and any(a is not b for a, b in zip(
                    row['owner_bridge'], post['owner_bridge'], strict=True)):
                return False
            if (any(post[name] is not row[name] for name in
                    ('module', 'facade', 'owner', 'slot', 'function', 'code', 'namespace',
                     'defaults', 'keywords', 'closure'))
                    or post['module_key'] != row['module_key'] or post['module_label'] != row['module_label']
                    or post['ranges'] != row['ranges'] or post['key_generator'] is not row['key_generator']
                    or post['return_pcs'] != row['return_pcs']
                    or post['source_sha256'] != row['source_sha256']):
                return False
    return True


def _transport_header_owners(native, adapter_frame, adapter, request):
    """Join the original adapter and Session frames that share this prepared request."""
    pinned_adapter = adapter_frame.f_back
    session_send = pinned_adapter.f_back if pinned_adapter is not None else None
    pinned_session = session_send.f_back if session_send is not None else None
    session = native['lease']['session']
    owner_frames = ((pinned_adapter, 'config.native_tls_policy', '_PinnedAdapter.send', adapter),
                    (session_send, 'requests.sessions', 'Session.send', session),
                    (pinned_session, 'config.native_tls_policy', '_PinnedSession.send', session))
    for frame, module, qualname, owner in owner_frames:
        if (frame is None or frame.f_locals.get('self') is not owner
                or frame.f_locals.get('request') is not request
                or not any(type(fn) is FunctionType and fn.__module__ == module and fn.__qualname__ == qualname
                           and fn.__code__ is frame.f_code and fn.__globals__ is frame.f_globals
                           for fn in native['transport']['targets'])):
            raise ValueError('actual own Session and adapter sending the same prepared request required')
    return session_send


def _transport_header_source_frame(frame, row, pc=None):
    return (frame is not None and frame.f_code is row['code'] and frame.f_globals is row['namespace']
            and (pc is None or any(a <= frame.f_lasti < b for a, b in row['ranges'][pc])))


def _transport_response_header_lookup(native, functions, bank, frame, event):
    rows = bank['rows']
    at = functions['_transport_header_source_frame'][0]
    parent = frame.f_back
    if parent is None:
        return False
    values = frame.f_locals
    mapping = values.get('self')
    key = values.get('key')
    near = parent.f_back

    if at(parent, rows['mapping_get'], 0) and at(near, rows['encoding']):
        # HTTPAdapter.build_response sets raw/request/connection AFTER encoding.
        # Join its actual source operands at the live caller, then the return.
        build = near.f_back
        adapter_frame = build.f_back if build is not None else None
        if (not at(near, rows['encoding'], 0) or not at(build, rows['build_response'], 0)
                or not at(adapter_frame, rows['adapter_send'], 0)):
            raise ValueError('exact response encoding Source-PC required')
        local = build.f_locals
        adapter = local.get('self')
        response = local.get('response')
        request = local.get('req')
        raw = local.get('resp')
        prepared = rows['redirect_property']['namespace'].get('PreparedRequest')
        debug = native['transport_debug']
        if (type(prepared) is not type or type(request) is not prepared
                or type(adapter) is not debug['adapter_class']
                or not any(adapter is held for _name, held in native['lease']['held'])
                or adapter_frame.f_locals.get('self') is not adapter
                or adapter_frame.f_locals.get('request') is not request
                or raw is None or adapter_frame.f_locals.get('resp') is not raw
                or rows['adapter_send']['function'] is not debug['adapter_function']
                or not any(rows['build_response']['function'] is target for target in native['transport']['targets'])
                or not functions['_transport_debug_current'][0](native, debug, functions)):
            raise ValueError('same original own adapter response and prepared request required')
        session = functions['_transport_header_owners'][0](native, adapter_frame, adapter, request)
        if (not at(session, rows['session_send'], 0) or session.f_locals.get('adapter') is not adapter
                or parent.f_locals.get('self') is not mapping or near.f_locals.get('headers') is not mapping
                or type(key) is not str or key != 'content-type' or parent.f_locals.get('key') is not key):
            raise ValueError('exact original own response encoding lookup required')
        anchor = build
        stage = 'encoding'
        record = bank['response_builds'].get(id(build))
        if event == 'call':
            if record is not None or len(bank['response_builds']) >= _MAX_FRAMES:
                raise ValueError('one actual response encoding lookup required')
            record = dict(build=build, session=session, adapter=adapter, request=request, raw=raw,
                          response=response, headers=mapping, encoding=0, redirect=0, location=0)
        elif (record is None or record['build'] is not build or record['response'] is not response
                or record['session'] is not session or record['raw'] is not raw):
            raise ValueError('same actual response encoding owner required at return')
    else:
        is_redirect = at(parent, rows['mapping_contains'], 0) and at(near, rows['redirect_property'])
        location = at(parent, rows['redirect_target'], 1)
        if not is_redirect and not location:
            return False
        target = near.f_back if is_redirect else parent
        resolve = target.f_back if target is not None else None
        session = resolve.f_back if resolve is not None else None
        if (not at(target, rows['redirect_target'], 0 if is_redirect else 1)
                or not at(resolve, rows['redirects'], 0)
                or not (at(session, rows['session_send'], 1) or at(session, rows['session_send'], 2))):
            raise ValueError('exact response redirect Source-PC required')
        record = bank['responses'].get(id(session))
        response = target.f_locals.get('resp')
        if (record is None or record['session'] is not session or record['response'] is not response
                or session.f_locals.get('r') is not response
                or session.f_locals.get('request') is not record['request']
                or session.f_locals.get('adapter') is not record['adapter']
                or any(owner.f_locals.get('self') is not native['lease']['session']
                       for owner in (target, resolve, session))
                or resolve.f_locals.get('resp') is not response or resolve.f_locals.get('req') is not record['request']
                or type(key) is not str or key != 'location'
                or (is_redirect and (not at(near, rows['redirect_property'], 0)
                    or near.f_locals.get('self') is not response or parent.f_locals.get('self') is not mapping
                    or parent.f_locals.get('key') is not key))
                or (location and record['redirect'] != 1)):
            raise ValueError('actual own response redirect lookup identity differs')
        anchor = session
        stage = 'redirect' if is_redirect else 'location'

    header = native['header_mapping']
    get = native['lease']['get']
    if (not functions['_transport_header_current'][0](bank)
            or not functions['_header_mapping_current'][0](native, header, functions)
            or type(response) is not rows['redirect_property']['owner']
            or get(response, 'headers', None) is not mapping or mapping is not record['headers']
            or mapping is header['headers'] or mapping is get(record['request'], 'headers', None)
            or (stage != 'encoding' and (get(response, 'raw', None) is not record['raw']
                or get(response, 'request', None) is not record['request']
                or get(response, 'connection', None) is not record['adapter']))):
        raise ValueError('actual original response header object or lease changed')
    store, snapshot = functions['_header_store_identity'][0](mapping, header['definitions'])
    if stage == 'encoding' and event == 'call':
        record['store'] = store
        record['snapshot'] = snapshot
        bank['response_builds'][id(anchor)] = record
    if (store is not record['store'] or len(snapshot) != len(record['snapshot'])
            or any(any(a is not b for a, b in zip(values, held))
                   for values, held in zip(snapshot, record['snapshot']))):
        raise ValueError('actual response header store changed during consumption')

    active = bank['response_active']
    counts = bank['response_counts'][stage]
    if event == 'call':
        if (record[stage] or id(frame) in active or len(active) >= _MAX_FRAMES
                or counts[0] >= _MAX_ROWS * _MAX_FRAMES):
            raise ValueError('bounded unique response header lookup required')
        active[id(frame)] = (frame, anchor, stage)
        counts[0] += 1
    elif event == 'return':
        held = active.get(id(frame))
        if held is None or held[0] is not frame or held[1] is not anchor or held[2] != stage:
            raise ValueError('same original response header CALL/RETURN required')
        active.pop(id(frame))
        counts[1] += 1
        record[stage] += 1
    else:
        raise ValueError('response header event outside CALL/RETURN')
    return True


def _transport_response_header_boundary(native, functions, bank, frame, event, arg, key):
    if event != 'return':
        return
    rows = bank['rows']
    at = functions['_transport_header_source_frame'][0]
    local = frame.f_locals
    get = native['lease']['get']
    debug = native['transport_debug']
    build = key == 'build_response'
    counter = 'response_build_returns' if build else 'response_send_returns'
    records = bank['response_builds'] if build else bank['responses']
    record = records.pop(id(frame), None)
    owner = local.get('self')
    owned = (any(owner is adapter for _slot, adapter in native['lease']['held']) if build
             else owner is native['lease']['session'])
    active = bank['response_active']
    pending = [frame_id for frame_id, item in active.items() if item[1] is frame]
    for frame_id in pending:
        active.pop(frame_id)
    if not owned:
        if record is not None or pending:
            raise ValueError('original response header tracking crossed owners')
        return
    # Python's profile return event also fires when an exception unwinds.
    # Release any state above, and count only an actual return statement.
    if arg is None and not at(frame, rows[key], 1 if build else 3):
        return
    bank[counter] += 1
    if (not at(frame, rows[key], 1 if build else 3)
            or bank[counter] > _MAX_ROWS * _MAX_FRAMES or record is None or pending
            or type(arg) is not rows['redirect_property']['owner']
            or arg is not record['response'] or get(arg, 'headers', None) is not record['headers']
            or get(arg, 'raw', None) is not record['raw'] or get(arg, 'request', None) is not record['request']
            or get(arg, 'connection', None) is not record['adapter']
            or not functions['_transport_header_current'][0](bank)
            or not functions['_transport_debug_current'][0](native, debug, functions)):
        raise ValueError('actual own response success requires its exact header observation')
    if build:
        adapter = record['adapter']
        request = record['request']
        adapter_frame = frame.f_back
        if (record['build'] is not frame or record['encoding'] != 1 or owner is not adapter
                or local.get('response') is not arg or local.get('req') is not request
                or local.get('resp') is not record['raw'] or not at(adapter_frame, rows['adapter_send'], 0)
                or adapter_frame.f_locals.get('self') is not adapter
                or adapter_frame.f_locals.get('request') is not request
                or adapter_frame.f_locals.get('resp') is not record['raw']):
            raise ValueError('actual owned response encoding and build return join required')
        session = functions['_transport_header_owners'][0](native, adapter_frame, adapter, request)
        if (record['session'] is not session or not at(session, rows['session_send'], 0)
                or len(bank['responses']) >= _MAX_FRAMES or id(session) in bank['responses']):
            raise ValueError('original response must return into the same owning Session.send')
        record.pop('build')
        bank['responses'][id(session)] = record
    else:
        if (record['session'] is not frame or local.get('r') is not arg
                or local.get('request') is not record['request'] or local.get('adapter') is not record['adapter']
                or record['redirect'] != 1):
            raise ValueError('actual response redirect completion required before Session return')
        if bank['consumer_by_code']:
            functions['_transport_response_consumer_handoff'][0](native, functions, bank, frame, record)
        bank['response_complete'] += 1


def _transport_response_consumer_handoff(native, functions, bank, frame, record):
    """Hold the actual no-hop Response across its original Session.request return."""
    rows = bank['rows']
    at = functions['_transport_header_source_frame'][0]
    pinned = frame.f_back
    request_frame = pinned.f_back if pinned is not None else None
    fetch = request_frame.f_back if request_frame is not None else None
    session = native['lease']['session']
    request = record['request']
    consumers = bank['consumers']
    if (not at(pinned, rows['pinned_session_send'], 0)
            or pinned.f_locals.get('self') is not session or pinned.f_locals.get('request') is not request
            or not at(request_frame, rows['session_request'], 0)
            or request_frame.f_locals.get('self') is not session or request_frame.f_locals.get('prep') is not request
            or not at(fetch, rows['exchange_fetch'], 0)
            or fetch.f_locals.get('self') is not native['receiver']
            or rows['exchange_fetch']['function'] is not native['functions']['fetch'][0]
            or not any(fn is rows['pinned_session_send']['function'] for fn in native['transport']['targets'])
            or not any(fn is rows['session_request']['function'] for fn in native['transport']['targets'])
            or len(consumers) >= _MAX_FRAMES or id(fetch) in consumers):
        raise ValueError('actual own Session and ccxt fetch response handoff required')
    # Drop the finished Session.send frame. No response values leave this private bank.
    record.pop('session')
    record.update(fetch=fetch, request_frame=request_frame, active=None, step=0)
    consumers[id(fetch)] = record


def _transport_response_consumer_event(native, functions, bank, frame, event, arg, key):
    """Only the two original response consumers may claim this private join."""
    rows = bank['rows']
    at = functions['_transport_header_source_frame'][0]
    pending = bank['raw_cleanup']
    if key in ('exchange_fetch2', 'raw_response_closed'):
        parent = frame if key == 'exchange_fetch2' else frame.f_back
        parent_row = rows['exchange_fetch2']
        if (not at(parent, parent_row) or parent.f_locals.get('self') is not native['receiver']
                or parent_row['function'] is not native['nonce_delegate_data']):
            return False
        anchor = id(parent)
        if key == 'exchange_fetch2':
            if event == 'return' and pending.pop(anchor, None) is not None:
                raise ValueError('original raw response closed observation missing before fetch2 return')
            return False
        cleanup = pending.get(anchor)
        if cleanup is None or not at(parent, parent_row, 0):
            return False
        row = rows[key]
        raw = frame.f_locals.get('self')
        if (not at(frame, row) or type(raw) is not row['owner']
                or not functions['_transport_header_current'][0](bank)
                or not functions['_participant_lease_current'][0](native, native['lease'])
                or type(cleanup['raw']) is not bank['raw_ref'] or cleanup['raw']() is not raw
                or native['lease']['get'](raw, 'closed', None) is not row['slot']):
            raise ValueError('actual original completed raw response property required')
        if event == 'call':
            if cleanup['getter'] is not None:
                raise ValueError('nested original raw response closed observation')
            cleanup['getter'] = id(frame)
        else:
            pending.pop(anchor)
            if cleanup['getter'] != id(frame) or arg is not True:
                raise ValueError('actual original raw response must already be closed')
            bank['raw_cleanup_complete'] += 1
        return True
    fetch = frame if key == 'exchange_fetch' else frame.f_back
    if not at(fetch, rows['exchange_fetch']) or fetch.f_locals.get('self') is not native['receiver']:
        return False
    consumers = bank['consumers']
    record = consumers.get(id(fetch))
    if key == 'exchange_fetch':
        if event == 'return':
            consumers.pop(id(fetch), None)
            if record is not None and arg is not None:
                if (record['fetch'] is not fetch or record['step'] != 3 or record['active'] is not None
                        or not at(fetch, rows['exchange_fetch'], 3) or type(arg) not in (dict, list)
                        or fetch.f_locals.get('json_response') is not arg
                        or not functions['_transport_header_current'][0](bank)
                        or not functions['_participant_lease_current'][0](native, native['lease'])):
                    raise ValueError('actual ccxt JSON return requires both original response consumers')
                raw = record['raw']
                parent = fetch.f_back
                parent_row = rows['exchange_fetch2']
                if (not at(parent, parent_row, 0) or parent.f_locals.get('self') is not native['receiver']
                        or parent_row['function'] is not native['nonce_delegate_data']
                        or type(raw) is not rows['raw_response_closed']['owner']
                        or fetch.f_locals.get('response') is not record['response']
                        or native['lease']['get'](record['response'], 'raw', None) is not raw
                        or id(parent) in pending or len(pending) >= _MAX_FRAMES):
                    raise ValueError('actual original fetch2 must own the completed raw response')
                # Hold no Response, raw or frame reference past the original Fetch return.
                weak = bank['raw_ref'](raw)
                if type(weak) is not bank['raw_ref'] or weak() is not raw:
                    raise ValueError('actual non-owning original raw response reference required')
                pending[id(parent)] = dict(raw=weak, getter=None)
                bank['consumer_complete'] += 1
        return False
    if key == 'session_request' and event == 'call':
        return False
    if (not at(frame, rows[key]) or not at(fetch, rows['exchange_fetch'],
            {'session_request': 0, 'response_text': 1, 'response_status': 2}[key])
            or not functions['_transport_header_current'][0](bank)
            or not functions['_participant_lease_current'][0](native, native['lease'])):
        raise ValueError('actual original response consumer source or lease changed')
    local = frame.f_locals
    if key == 'session_request':
        if arg is None and not at(frame, rows[key], 1):
            consumers.pop(id(fetch), None)
            return False
        if (record is None or record['fetch'] is not fetch or record['request_frame'] is not frame
                or local.get('self') is not native['lease']['session'] or not at(frame, rows[key], 1)
                or arg is not record['response'] or local.get('resp') is not arg
                or local.get('prep') is not record['request']):
            raise ValueError('actual Session.request must return the same owned response')
        record.pop('request_frame')
        record['step'] = 1
        return False
    if record is None or record['fetch'] is not fetch:
        raise ValueError('original response consumer has no live Session handoff')
    response = record['response']
    owner_local = fetch.f_locals
    get = native['lease']['get']
    encoding = get(response, 'encoding', None)
    if (local.get('self') is not response or owner_local.get('response') is not response
            or type(response) is not rows[key]['owner'] or get(response, rows[key]['member'], None) is not rows[key]['slot']
            or owner_local.get('headers') is not record['headers']
            or get(response, 'headers', None) is not record['headers']
            or get(response, 'raw', None) is not record['raw'] or get(response, 'request', None) is not record['request']
            or get(response, 'connection', None) is not record['adapter']
            or type(encoding) is not str or encoding != 'utf-8'
            or record['step'] != (1 if key == 'response_text' else 2)):
        raise ValueError('actual original response consumer owner or order changed')
    if event == 'call':
        if record['active'] is not None:
            raise ValueError('nested original response consumer')
        record['active'] = frame
    else:
        if record['active'] is not frame:
            raise ValueError('original response consumer return without its call')
        record['active'] = None
        if (type(arg) is str if key == 'response_text' else
                arg is None and frame.f_lasti in rows[key]['return_pcs']):
            record['step'] += 1
        elif arg is not None:
            raise ValueError('unexpected original response consumer return')
    return True


def _transport_header_marker(native, functions, bank, frame, event, arg):
    """Record the actual pool copy and bind the consuming connection frame."""
    key = bank['by_code'].get(id(frame.f_code))
    if key is None:
        return
    rows = bank['rows']
    row = rows[key]
    if frame.f_code is not row['code'] or frame.f_globals is not row['namespace']:
        raise ValueError('actual transport header marker Code/Globals changed')
    if key in ('build_response', 'session_send'):
        functions['_transport_response_header_boundary'][0](native, functions, bank, frame, event, arg, key)
        return
    parent = frame.f_back
    if key == 'urlopen':
        if event == 'return':
            bank['copies'].pop(id(frame), None)
        return
    if key == 'copy':
        if parent is None or parent.f_code is not rows['urlopen']['code']:
            return
        if (parent.f_globals is not rows['urlopen']['namespace']
                or not any(a <= parent.f_lasti < b for a, b in rows['urlopen']['ranges'][0])):
            raise ValueError('original pool header copy Source-PC changed')
        if not functions['_transport_header_current'][0](bank):
            raise ValueError('original transport header source or defaults changed')
        if event == 'call':
            if (frame.f_locals.get('self') is not parent.f_locals.get('headers')
                    or parent.f_locals.get('http_tunnel_required') is not False
                    or len(bank['copies']) >= _MAX_FRAMES or id(parent) in bank['copies']):
                raise ValueError('one actual own pool header copy required')
            bank['copies'][id(parent)] = (parent, frame, frame.f_locals['self'], None)
        elif event == 'return':
            held = bank['copies'].get(id(parent))
            if (held is None or held[0] is not parent or held[1] is not frame or held[3] is not None
                    or type(arg) is not rows['copy']['owner'] or arg is held[2]):
                raise ValueError('actual original header copy return required')
            bank['copies'][id(parent)] = (parent, None, held[2], arg)
        return

    if parent is None or parent.f_code is not rows['pinned_request']['code']:
        return
    scope = bank['requests'].get(id(frame))
    if (event == 'return' and scope is not None and scope['frame'] is frame
            and frame.f_lasti not in row['return_pcs']):
        bank['requests'].pop(id(frame))
        for marker, entry in tuple(bank['active'].items()):
            if entry[1] is scope:
                bank['active'].pop(marker)
        scope.clear()
        bank['failed'] += 1
        return
    pool_request = parent.f_back
    urlopen = pool_request.f_back if pool_request is not None else None
    if (parent.f_globals is not rows['pinned_request']['namespace']
            or not any(a <= parent.f_lasti < b for a, b in rows['pinned_request']['ranges'][0])
            or pool_request is None or pool_request.f_code is not rows['make_request']['code']
            or pool_request.f_globals is not rows['make_request']['namespace']
            or not any(a <= pool_request.f_lasti < b for a, b in rows['make_request']['ranges'][0])
            or urlopen is None or urlopen.f_code is not rows['urlopen']['code']
            or urlopen.f_globals is not rows['urlopen']['namespace']
            or not any(a <= urlopen.f_lasti < b for a, b in rows['urlopen']['ranges'][1])):
        raise ValueError('actual native connection request ancestry and Source-PC required')
    debug = native['transport_debug']
    if (not functions['_transport_header_current'][0](bank)
            or not functions['_transport_debug_current'][0](native, debug, functions)):
        raise ValueError('original own transport header source or lease changed')
    adapter_frame, pool, adapter = functions['_transport_debug_join'][0](
        native, debug, functions, pool_request, require_pc=False)
    request = adapter_frame.f_locals.get('request')
    prepared = sys.modules.get('requests.models')
    prepared_class = vars(prepared).get('PreparedRequest') if type(prepared) is ModuleType else None
    functions['_transport_header_owners'][0](native, adapter_frame, adapter, request)
    mapping = frame.f_locals.get('headers')
    connection = frame.f_locals.get('self')
    get = native['lease']['get']
    if (type(request) is not prepared_class or prepared_class is None
            or urlopen.f_back is not adapter_frame or urlopen.f_locals.get('self') is not pool
            or urlopen.f_locals.get('conn') is not connection or pool_request.f_locals.get('conn') is not connection
            or type(connection) is not debug['connection_class'] or parent.f_locals.get('self') is not connection
            or get(connection, 'ssl_context', None) is not get(adapter, '_native_context', None)
            or pool_request.f_locals.get('headers') is not mapping or urlopen.f_locals.get('headers') is not mapping
            or type(mapping) is not rows['copy']['owner']):
        raise ValueError('same current owned prepared request, pool, connection and headers required')
    original = get(request, 'headers', None)
    if original is native['header_mapping']['headers']:
        raise ValueError('transport cannot borrow the SDK session header object')
    tunnel = urlopen.f_locals.get('http_tunnel_required')
    if tunnel is True:
        if mapping is not original:
            raise ValueError('actual tunnel header identity differs')
    else:
        copy = bank['copies'].get(id(urlopen))
        if (tunnel is not False or copy is None or copy[0] is not urlopen or copy[1] is not None
                or copy[2] is not original or copy[3] is not mapping):
            raise ValueError('actual pool copy does not join prepared and consumed headers')
    if event == 'call':
        if scope is not None or len(bank['requests']) >= _MAX_FRAMES:
            raise ValueError('unique bounded actual connection header request required')
        store, snapshot = functions['_header_store_identity'][0](mapping, native['header_mapping']['definitions'])
        bank['requests'][id(frame)] = dict(frame=frame, mapping=mapping, store=store, snapshot=snapshot,
                                            view=None, iterators={}, roles={}, active=0)
    elif event == 'return':
        if (arg is not None or frame.f_lasti not in row['return_pcs']
                or scope is None or scope['frame'] is not frame or scope['mapping'] is not mapping or scope['active']
                or scope['iterators'] or scope['roles'].get('keys') != 1 or scope['roles'].get('items') != 1
                or scope['roles'].get('lookup', 0) != len(scope['snapshot'])):
            raise ValueError('actual connection header traversal incomplete at return')
        bank['requests'].pop(id(frame))
        scope.clear()
        bank['complete'] += 1


def _transport_header_delegate(native, functions, bank, frame, event, arg, role):
    """Classify bounded original transport occurrences outside the SDK receipts."""
    if role == 'requests.structures:CaseInsensitiveDict.__getitem__':
        if functions['_transport_response_header_lookup'][0](native, functions, bank, frame, event):
            return True
    parent = frame.f_back
    scope = None
    for _ in range(96):
        if parent is None:
            return False
        scope = bank['requests'].get(id(parent))
        if scope is not None and scope['frame'] is parent:
            break
        parent = parent.f_back
    else:
        return False
    rows = bank['rows']
    where = [index for index, ranges in enumerate(rows['request']['ranges'])
             if any(a <= parent.f_lasti < b for a, b in ranges)]
    if len(where) != 1 or not functions['_transport_header_current'][0](bank):
        return False
    header = native['header_mapping']
    definitions = header['definitions']
    if not functions['_header_mapping_current'][0](native, header, functions):
        raise ValueError('original session header class or lease changed in transport')
    mapping = scope['mapping']
    store, snapshot = functions['_header_store_identity'][0](mapping, definitions)
    if (store is not scope['store'] or len(snapshot) != len(scope['snapshot'])
            or any(any(a is not b for a, b in zip(values, held))
                   for values, held in zip(snapshot, scope['snapshot']))):
        raise ValueError('actual original transport header store changed while consuming')
    values = frame.f_locals
    caller = frame.f_back
    caller_row = rows['items_iter']
    caller_is_items = (caller is not None and caller.f_code is caller_row['code']
                       and caller.f_globals is caller_row['namespace'] and caller.f_back is parent
                       and scope['view'] is not None and caller.f_locals.get('self') is scope['view']
                       and definitions['slot'].__get__(scope['view'], type(scope['view'])) is mapping)
    keys_pass = where[0] == 0 and caller is parent
    items_pass = where[0] == 1 and caller_is_items
    counted = None
    if role == 'requests.structures:CaseInsensitiveDict.__iter__':
        if values.get('self') is not mapping or not (keys_pass or items_pass):
            raise ValueError('actual transport iterator belongs to another receiver or Source-PC')
        if event == 'return':
            if (type(arg) is not definitions['generator_type'] or arg.gi_code is not header['data']['generator_code']
                    or arg.gi_frame is None or id(arg.gi_frame) in scope['iterators']
                    or len(scope['iterators']) >= 2):
                raise ValueError('actual returned transport header iterator required')
            scope['iterators'][id(arg.gi_frame)] = (arg, arg.gi_frame, 'keys' if keys_pass else 'items', 0)
    elif role == 'header_genexpr':
        held = scope['iterators'].get(id(frame))
        # urllib3's key-comprehension is a separate source-born generator.
        # Its parent must be the same consuming request at the pinned key PC.
        keys_generator = (where[0] == 0 and caller is not None and caller.f_back is parent
                          and caller.f_globals is rows['request']['namespace']
                          and caller.f_code is rows['request']['key_generator'])
        if (held is None or held[1] is not frame or held[0].gi_frame is not frame
                or not (held[2] == 'keys' and (keys_pass or keys_generator) or held[2] == 'items' and items_pass)):
            raise ValueError('same actual returned transport header generator and caller required')
        if event == 'return':
            if arg is None:
                if held[3] != len(snapshot):
                    raise ValueError('actual original transport header iteration incomplete')
                scope['iterators'].pop(id(frame))
                counted = held[2]
            else:
                if held[3] >= len(snapshot) or arg is not snapshot[held[3]][2]:
                    raise ValueError('actual transport header iterator key identity/order changed')
                scope['iterators'][id(frame)] = (*held[:3], held[3] + 1)
    elif role == '_collections_abc:MappingView.__init__':
        item = rows['items']
        view = values.get('self')
        if (where[0] != 1 or caller is None or caller.f_back is not parent or caller.f_code is not item['code']
                or caller.f_globals is not item['namespace'] or caller.f_locals.get('self') is not mapping
                or type(view) is not rows['items_iter']['owner'] or values.get('mapping') is not mapping):
            raise ValueError('actual transport ItemsView belongs to another receiver or Source-PC')
        if event == 'call':
            if scope['view'] is not None:
                raise ValueError('one actual original transport ItemsView required')
            scope['view'] = view
        elif (scope['view'] is not view or definitions['slot'].__get__(view, type(view)) is not mapping):
            raise ValueError('actual transport ItemsView slot changed')
    elif role == 'requests.structures:CaseInsensitiveDict.__getitem__':
        index = scope['roles'].get('lookup', 0)
        if (not items_pass or values.get('self') is not mapping or index >= len(snapshot)
                or values.get('key') is not snapshot[index][2]):
            raise ValueError('actual original transport header lookup identity/order changed')
        if event == 'return':
            if arg is not snapshot[index][3]:
                raise ValueError('actual original transport header lookup returned another value')
            counted = 'lookup'
    else:
        return False

    active = bank['active']
    entry = (frame, scope, role)
    if event == 'call':
        if len(active) >= _MAX_FRAMES or bank['calls'] >= _MAX_ROWS * _MAX_FRAMES or id(frame) in active:
            raise ValueError('bounded original transport header occurrences required')
        active[id(frame)] = entry
        bank['calls'] += 1
        scope['active'] += 1
    elif event == 'return':
        held = active.get(id(frame))
        if held is None or held[0] is not frame or held[1] is not scope or held[2] != role:
            raise ValueError('same actual original transport header CALL/RETURN required')
        active.pop(id(frame))
        bank['returns'] += 1
        scope['active'] -= 1
        if counted is not None:
            scope['roles'][counted] = scope['roles'].get(counted, 0) + 1
    else:
        raise ValueError('transport header event outside CALL/RETURN')
    return True


def _header_mapping_event(state,row,frame,event,arg):
    native=state['native'];functions=state['functions'];bank=native['header_mapping']
    if not functions['_header_mapping_current'][0](native,bank,functions):
        raise ValueError('own session-header protocol alias/default/store/lease changed')
    role=row['header_role'];values=frame.f_locals;parent=frame.f_back
    if role=='_collections_abc:Mapping.keys'and event=='call':
        caller=bank['data']['rows']['ccxt.base.exchange:Exchange.prepare_request_headers']['function']
        if(parent is None or parent.f_code is not caller.__code__ or parent.f_globals is not caller.__globals__
                or parent.f_locals.get('self')is not native['receiver']
                or not any(start<=parent.f_lasti<end for start,end in bank['data']['pc_ranges'])
                or values.get('self')is not bank['headers']or len(bank['scopes'])>=_MAX_FRAMES
                or id(parent)in bank['scopes']):
            raise ValueError('exact original SDK own session.headers update callsite required')
        target=parent.f_locals.get('headers')
        if type(target)is not dict:raise ValueError('exact native original SDK header update target required')
        scope=dict(parent=parent,target=target,keys_frame=frame,view=None,view_ready=False,keys_returned=False,
            generator=None,generator_frame=None,generator_done=False,keys_iterator_frame=None,keys_iterator_done=False,
            generator_items=0,keys_items=0,getitem_items=0,getitem_frame=None)
        bank['scopes'][id(parent)]=scope
    else:scope=functions['_header_mapping_scope'][0](bank,frame)
    target=scope['parent'].f_locals.get('headers')
    if type(target)is not dict or target is not scope['target']:
        raise ValueError('same native original SDK header update target required')
    if role=='_collections_abc:Mapping.keys':
        if values.get('self')is not bank['headers']or frame is not scope['keys_frame']:
            raise ValueError('same actual own Mapping.keys frame required')
        if event=='return':
            if(arg is not scope['view']or not scope['view_ready']
                    or bank['definitions']['slot'].__get__(scope['view'],type(scope['view']))is not bank['headers']):
                raise ValueError('actual original own KeysView return missing or mapping changed')
            scope['keys_returned']=True;scope['keys_frame']=None
    elif role=='_collections_abc:MappingView.__init__':
        view=values.get('self')
        if(type(view)is not bank['definitions']['keys_view']or values.get('mapping')is not bank['headers']
                or parent is not scope['keys_frame']):raise ValueError('actual original own header KeysView construction required')
        if event=='call':
            if scope['view']is not None:raise ValueError('one original header KeysView constructor required')
            scope['view']=view
        elif(view is not scope['view']or bank['definitions']['slot'].__get__(view,type(view))is not bank['headers']):
            raise ValueError('original own KeysView mapping slot changed')
        else:scope['view_ready']=True
    elif role=='_collections_abc:KeysView.__iter__':
        if(values.get('self')is not scope['view']or not scope['keys_returned']or not scope['view_ready']
                or bank['definitions']['slot'].__get__(scope['view'],type(scope['view']))is not bank['headers']
                or parent is not scope['parent']or not any(start<=parent.f_lasti<end for start,end in bank['data']['pc_ranges'])):
            raise ValueError('actual returned own KeysView iterator required')
        if scope['keys_iterator_frame']is None:scope['keys_iterator_frame']=frame
        if frame is not scope['keys_iterator_frame']:raise ValueError('same original KeysView generator frame required')
        if event=='return':
            if arg is None:scope['keys_iterator_done']=True
            else:
                index=scope['keys_items']
                if index>=len(bank['store_snapshot'])or arg is not bank['store_snapshot'][index][2]:
                    raise ValueError('original own KeysView key order/identity differs')
                scope['keys_items']+=1
    elif role=='requests.structures:CaseInsensitiveDict.__iter__':
        if values.get('self')is not bank['headers']or parent is not scope['keys_iterator_frame']:
            raise ValueError('original header iterator factory parent/receiver required')
        if event=='return':
            if(type(arg)is not bank['definitions']['generator_type']or arg.gi_code is not bank['data']['generator_code']
                    or arg.gi_frame is None or scope['generator']is not None):
                raise ValueError('actual original source-born header genexpr return required')
            scope['generator']=arg;scope['generator_frame']=arg.gi_frame
    elif role=='header_genexpr':
        generator=scope['generator']
        if(generator is None or frame is not scope['generator_frame']or generator.gi_frame is not frame
                or frame.f_code is not bank['data']['generator_code']or parent is not scope['keys_iterator_frame']):
            raise ValueError('actual returned own header generator/frame/parent required')
        if event=='return':
            if arg is None:scope['generator_done']=True
            else:
                index=scope['generator_items']
                if index>=len(bank['store_snapshot'])or arg is not bank['store_snapshot'][index][2]:
                    raise ValueError('source-born original header key identity/order differs')
                scope['generator_items']+=1
    elif role=='requests.structures:CaseInsensitiveDict.__getitem__':
        index=scope['getitem_items']
        if(values.get('self')is not bank['headers']or index>=len(bank['store_snapshot'])
                or values.get('key')is not bank['store_snapshot'][index][2]
                or parent is not scope['parent']or not any(start<=parent.f_lasti<end for start,end in bank['data']['pc_ranges'])):
            raise ValueError('original SDK own header lookup key/receiver required')
        if event=='call':
            if scope['getitem_frame']is not None:raise ValueError('one original header lookup frame required')
            scope['getitem_frame']=frame
        else:
            if frame is not scope['getitem_frame']or arg is not bank['store_snapshot'][index][3]:
                raise ValueError('actual original own header lookup return differs')
            scope['getitem_items']+=1;scope['getitem_frame']=None
    else:raise ValueError('role outside closed own session-header protocol')


def _header_mapping_parent_return(state,frame):
    bank=state['native']['header_mapping'];scope=bank['scopes'].get(id(frame))
    if scope is None:return
    count=len(bank['store_snapshot']);generator=scope['generator']
    target=frame.f_locals.get('headers')
    if(scope['parent']is not frame or type(target)is not dict or target is not scope['target']
            or not scope['keys_returned']or not scope['view_ready']
            or not scope['keys_iterator_done']or not scope['generator_done']or generator is None
            or generator.gi_frame is not None or scope['generator_items']!=count
            or scope['keys_items']!=count or scope['getitem_items']!=count or scope['getitem_frame']is not None):
        raise ValueError('complete original own header Mapping consumption required')
    if not state['functions']['_header_mapping_current'][0](state['native'],bank,state['functions']):
        raise ValueError('own session-header protocol changed before original SDK parent return')
    bank['complete']+=1;bank['scopes'].pop(id(frame));scope.clear()


def _header_manifest_native(value):
    """Bounded exact JSON tree before untrusted manifest comparison."""
    nodes=0;characters=0;active=set()
    def walk(item,depth):
        nonlocal nodes,characters
        nodes+=1
        if nodes>20000 or depth>32:return False
        kind=type(item)
        if item is None or kind is bool:return True
        if kind is int:return item.bit_length()<=16384
        if kind is str:
            characters+=len(item);return characters<=2097152
        if kind is not dict and kind is not list:return False
        if id(item)in active or len(item)>10000:return False
        active.add(id(item))
        try:
            if kind is dict:
                return all(type(key)is str and walk(key,depth+1)and walk(member,depth+1)for key,member in item.items())
            return all(walk(member,depth+1)for member in item)
        finally:active.remove(id(item))
    return walk(value,0)


def _header_mapping_reader_current(manifest):
    from trading.native_training_qualification import _origin
    from trading import original_futures_phase_snapshot as source
    held={}
    for name in('_header_manifest_native','_header_mapping_definitions'):
        head=globals().get(name)
        if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!=name
                or head.__name__!=name or head.__globals__ is not globals()):return False
        original,binding=_origin(__name__,name)
        if original is not head:return False
        held[name]=(original,binding)
    if not held['_header_manifest_native'][0](manifest):return False
    if type(source)is not ModuleType:return False
    head=vars(source).get('header_mapping_source_data')
    if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
            or type(head.__name__)is not str or head.__module__!='trading.original_futures_phase_snapshot'
            or head.__qualname__!='header_mapping_source_data'or head.__name__!='header_mapping_source_data'
            or head.__globals__ is not vars(source)):return False
    factory,binding=_origin('trading.original_futures_phase_snapshot','header_mapping_source_data')
    if factory is not head:return False
    current=factory(None)
    held['_header_mapping_definitions'][0](current)
    return(current['manifest']==manifest and binding.matches(factory)
        and all(binding.matches(function)for function,binding in held.values()))


def _participant_adapter_items(adapters):
    """Bounded exact native keys; never hash/equal an unqualified public key."""
    if(type(adapters)is not dict and type(adapters)is not OrderedDict)or len(adapters)>32:
        raise ValueError('bounded original adapter key inventory required')
    # OrderedDict's own iterator hashes keys in CPython. Bypass that
    # iterator until every underlying BASE-dict key is exact native str.
    key_count=0
    for key in dict.__iter__(adapters):
        if key_count>=32 or type(key)is not str or not key or len(key)>4096:
            raise ValueError('bounded exact native base-dict adapter keys required')
        key_count+=1
    result=[]
    for key,value in adapters.items():
        if len(result)>=32 or type(key)is not str or not key or len(key)>4096:
            raise ValueError('bounded exact native adapter keys required')
        result.append((key,value))
    if len(result)!=key_count:raise ValueError('adapter base keys/order inventory differs')
    return tuple(result)


def _participant_lease_snapshot(native):
    """Observe existing original receiver/slots only; never create a clone."""
    exchange=native['exchange'];receiver=native['receiver'];get=inspect.getattr_static
    session=get(receiver,'session',None);adapters=get(session,'adapters',None)
    if type(adapters)is not dict and type(adapters)is not OrderedDict:
        raise ValueError('native existing session adapter map required')
    held=_participant_adapter_items(adapters)
    if not all(any(name==protocol for name,_value in held)for protocol in('http://','https://')):
        raise ValueError('original HTTP/HTTPS adapter slots required')
    if(not any(session is value for value in native['transport']['targets'])
            or any(not any(adapter is value for value in native['transport']['targets'])for _name,adapter in held)):
        raise ValueError('own session/adapter must belong to original transport bank')
    wrapper_module=sys.modules.get('bot_utils.thread_exchange')
    wrapper=None if type(wrapper_module)is not ModuleType else vars(wrapper_module).get('ThreadLocalExchange')
    tls=get(exchange,'_tls',None)if native['local']is not None else None
    result=dict(get=get,session=session,adapters=adapters,adapter_type=type(adapters),held=held,
        wrapper_module=wrapper_module,wrapper=wrapper,tls=tls,local_type=threading.local,
        local_get=threading.local.__getattribute__)
    if not _participant_lease_current(native,result):raise ValueError('actual original native lease changed')
    return result


def _participant_lease_current(native,lease):
    """Same existing inspect/threading bootstrap trust as the original binder."""
    if inspect.getattr_static is not lease['get']:return False
    get=lease['get'];exchange=native['exchange'];receiver=native['receiver']
    if native['local']is None:
        if exchange is not receiver or native['generation']is not None:return False
    else:
        module=lease['wrapper_module']
        if(type(module)is not ModuleType or sys.modules.get('bot_utils.thread_exchange')is not module
                or vars(module).get('ThreadLocalExchange')is not lease['wrapper']
                or type(exchange)is not lease['wrapper']or threading.local is not lease['local_type']
                or threading.local.__getattribute__ is not lease['local_get']):return False
        tls=get(exchange,'_tls',None);generation=get(exchange,'_clone_generation',None)
        if(tls is not lease['tls']or type(tls)is not lease['local_type']or type(generation)is not int
                or type(native['generation'])is not int or generation!=native['generation']
                or get(exchange,'_closed',None)is not False):return False
        local=lease['local_get'](tls,'__dict__')
        if(type(local)is not dict or local is not native['local']or local.get('clone')is not receiver
                or type(local.get('clone_generation'))is not int or local['clone_generation']!=generation):return False
    session=get(receiver,'session',None)
    if session is not lease['session']:return False
    adapters=get(session,'adapters',None)
    if adapters is not lease['adapters']or type(adapters)is not lease['adapter_type']:return False
    current=_participant_adapter_items(adapters)
    return len(current)==len(lease['held'])and all(
        name==old_name and adapter is old_adapter
        for(name,adapter),(old_name,old_adapter)in zip(current,lease['held']))


def _participant_scalar(value):
    """Closed source-bootstrap defaults only; never dispatch foreign data."""
    nodes=0;characters=0
    def walk(item,depth):
        nonlocal nodes,characters
        nodes+=1
        if nodes>20000 or depth>64:raise ValueError('bounded bootstrap scalar traversal required')
        kind=type(item)
        # Identity fences, never metaclass __eq__ through `kind in (...)`.
        if item is None or kind is bool or kind is float:return(kind,item)
        if kind is int:
            if item.bit_length()>16384:raise ValueError('bounded bootstrap integer required')
            return(kind,item)
        if kind is str or kind is bytes:
            characters+=len(item)
            if characters>2097152:raise ValueError('bounded bootstrap scalar characters required')
            return(kind,item)
        if kind is tuple:
            if len(item)>10000:raise ValueError('bounded bootstrap tuple required')
            return(tuple,tuple(walk(child,depth+1)for child in item))
        raise ValueError('bootstrap has an unsupported mutable default')
    return walk(value,0)


def _participant_bootstrap_current(state):
    ledger=state['participants'];nt=ledger['native_type']
    if(nt is not type or globals().get('type',nt)is not nt
            or FunctionType is not ledger['function_type']):return False
    rows=ledger['bootstrap_live']
    # First validate every helper body and scalar-only heads before using the
    # recursive original scalar classifier below. No full codec in this loop.
    for function,code,namespace,role,defaults,kw,aliases in rows:
        if(nt(function)is not ledger['function_type']or function.__code__ is not code
                or function.__globals__ is not namespace or nt(function.__module__)is not str
                or nt(function.__qualname__)is not str or nt(function.__name__)is not str
                or function.__name__!=role[2]or (function.__module__,function.__qualname__)!=role[:2]
                or any(owner.get(name)is not value for owner,name,value in aliases)):
            return False
        if role[0]=='trading.original_futures_market_capture'and role[1]in('_participant_scalar','_participant_bootstrap_current'):
            if function.__defaults__ is not None or function.__kwdefaults__ is not None:return False
    for function,code,namespace,role,defaults,kw,aliases in rows:
        if _participant_scalar(function.__defaults__)!=defaults:return False
        actual=function.__kwdefaults__
        if kw is None:
            if actual is not None:return False
        elif(type(actual)is not dict or any(type(key)is not str for key in actual)
                or tuple((key,_participant_scalar(value))for key,value in actual.items())!=kw):return False
    return state['functions']['_native_identity_encoder_current'][0](state['native']['identity'])


def _participant_transport_snapshot(function,native):
    """Only members of the ALREADY original-qualified transport envelope.

    This records native defaults and the three original closed cell shapes;
    it never changes freeze_function or admits a generic closure manifest.
    """
    from types import CellType
    if not any(target is function for target in native['transport']['targets']):
        raise ValueError('function is outside original transport envelope')
    if(type(function)is not FunctionType or type(function.__module__)is not str
            or type(function.__qualname__)is not str or type(function.__name__)is not str
            or function.__name__!=function.__code__.co_name):raise ValueError('native transport metadata required')
    identity=native['identity'];encoder=object.__new__(identity['cls']);heads=identity['heads']
    heads['__init__'][0](encoder)
    heads['digest'][0](encoder,dict(module=function.__module__,qualname=function.__qualname__))
    heads['digest'][0](encoder,function.__code__,code=True)
    prefix=(encoder.nodes,encoder.bytes,dict(encoder.mutable_seen))
    defaults=(heads['digest'][0](encoder,function.__defaults__),heads['digest'][0](encoder,function.__kwdefaults__))
    cells=function.__closure__;edges=[]
    if cells is not None:
        if type(cells)is not tuple or any(type(cell)is not CellType for cell in cells):
            raise ValueError('native transport cells required')
        from ccxt.base.types import Entry
        for name,cell in zip(function.__code__.co_freevars,cells,strict=True):
            if type(name)is not str:raise ValueError('native transport cell name required')
            value=cell.cell_contents;extra=None
            if name=='self'and type(value)is Entry:
                fields=object.__getattribute__(value,'__dict__')
                if(type(fields)is not dict or len(fields)>64 or any(type(key)is not str for key in fields)
                        or fields.get('unbound_method')is not function):raise ValueError('native Entry keys/actual function required')
                selected={key:fields[key]for key in('path','api','method','config')}
                e=object.__new__(identity['cls']);heads['__init__'][0](e)
                extra=('entry',heads['digest'][0](e,selected))
            elif name=='__class__'and type(value)is type:
                extra=('class',value.__bases__)
            elif name=='ex'and value is native['receiver']:extra=('receiver',)
            elif name=='orig_fetch2'and type(value)is MethodType and value.__self__ is native['receiver']:
                extra=('method',value.__func__,value.__func__.__code__,value.__func__.__globals__)
            else:raise ValueError('transport closure is outside original Entry/nonce/classcell shapes')
            edges.append((name,cell,value,extra))
    family=None
    if(function.__module__=='ccxt.base.types'and function.__qualname__=='Entry.__init__.<locals>.unbound_method'
            and function.__code__.co_freevars==('self',)and len(edges)==1 and edges[0][3][0]=='entry'):
        family='entry'
    elif(function.__module__=='config.exchange_config'and function.__qualname__=='_install_nonce_selfheal.<locals>._fetch2_selfheal'
            and function.__code__.co_freevars==('ex','orig_fetch2')and len(edges)==2
            and edges[0][3][0]=='receiver'and edges[1][3][0]=='method'):
        family='nonce'
    return dict(function=function,code=function.__code__,namespace=function.__globals__,
        role=(function.__module__,function.__qualname__),native_name=function.__name__,
        cells=cells,edges=tuple(edges),defaults=defaults,prefix=prefix,family=family)


def _participant_transport_current(snapshot,native):
    function=snapshot['function'];identity=native['identity'];heads=identity['heads']
    if(type(function)is not FunctionType or function.__code__ is not snapshot['code']
            or function.__globals__ is not snapshot['namespace']or type(function.__module__)is not str
            or type(function.__qualname__)is not str
            or type(function.__name__)is not str or function.__name__!=snapshot['native_name']
            or (function.__module__,function.__qualname__)!=snapshot['role']
            or function.__closure__ is not snapshot['cells']):return False
    if not native['identity_current'][0](identity):return False
    encoder=object.__new__(identity['cls']);heads['__init__'][0](encoder)
    encoder.nodes,encoder.bytes=snapshot['prefix'][:2];encoder.mutable_seen=dict(snapshot['prefix'][2])
    defaults=(heads['digest'][0](encoder,function.__defaults__),heads['digest'][0](encoder,function.__kwdefaults__))
    if defaults!=snapshot['defaults']:return False
    for name,cell,value,extra in snapshot['edges']:
        if cell.cell_contents is not value:return False
        if extra[0]=='entry':
            fields=object.__getattribute__(value,'__dict__')
            if(type(fields)is not dict or len(fields)>64 or any(type(key)is not str for key in fields)
                    or fields.get('unbound_method')is not function):return False
            selected={key:fields[key]for key in('path','api','method','config')}
            encoder=object.__new__(identity['cls']);heads['__init__'][0](encoder)
            if heads['digest'][0](encoder,selected)!=extra[1]:return False
        elif extra[0]=='class':
            if value.__bases__!=extra[1]:return False
        elif extra[0]=='method':
            if value.__self__ is not native['receiver']or value.__func__ is not extra[1]or value.__func__.__code__ is not extra[2]or value.__func__.__globals__ is not extra[3]:return False
    return True


def _participant_code_index(rows):
    """Only already bank-bound Entry/nonce instances may share one Code."""
    if type(rows)is not dict or not 0<len(rows)<=512:raise ValueError('bounded participant rows required')
    result={}
    for key,row in rows.items():
        if type(key)is not str:raise ValueError('native participant key required')
        bucket=result.get(id(row['code']),())
        if bucket:
            identical=[old_key for old_key in bucket if rows[old_key]['function']is row['function']
                and rows[old_key]['namespace']is row['namespace']]
            if identical:
                if len(identical)!=1:raise ValueError('ambiguous identical participant aliases')
                row['alias_of']=identical[0];continue
            family=row.get('snapshot',{}).get('family')if row.get('transport')else None
            if family not in('entry','nonce')or len(bucket)>=16:
                raise ValueError('ambiguous participant Function/Code/Globals identity')
            for old_key in bucket:
                old=rows[old_key]
                if(old['namespace']is not row['namespace']or old['code']is not row['code']
                        or not old.get('transport')or old['snapshot']['family']!=family):
                    raise ValueError('shared Code is outside original closed Entry/nonce family')
        result[id(row['code'])]=bucket+(key,)
    return result


def _participant_frame_key(ledger,native,frame):
    bucket=ledger['by_code'].get(id(frame.f_code))
    if bucket is None:return None
    matches=[]
    for key in bucket:
        row=ledger['rows'][key]
        if frame.f_code is not row['code']or frame.f_globals is not row['namespace']:
            raise ValueError('actual participant Code/Globals mismatch')
        family=row['snapshot'].get('family')if row.get('transport')else None
        if family is None:
            if len(bucket)!=1:raise ValueError('ambiguous ordinary participant Code')
            return key
        # Validate every closed sibling before selecting: changing a different
        # original Entry cell to the selected Entry must not impersonate it.
        if not _participant_transport_current(row['snapshot'],native):
            raise ValueError('closed original participant sibling changed')
        edges=row['snapshot']['edges'];values=frame.f_locals
        if family=='entry':
            if values.get('self')is edges[0][2]and values.get('_self')is native['receiver']:matches.append(key)
        elif family=='nonce':
            if all(values.get(name)is original for name,_cell,original,_extra in edges):matches.append(key)
        else:raise ValueError('unknown closed participant family')
    if len(matches)!=1:raise ValueError('actual original Entry/nonce occurrence is not unique')
    return matches[0]


def _participant_nonce_boundary(ledger,native,frame):
    """Only named heads already original-qualified by the closed nonce bank."""
    for name,row in ledger['nonce_helpers'].items():
        function,code,namespace,snapshot,nonce_namespace=row
        if frame.f_code is not code or frame.f_globals is not namespace:continue
        if(type(function.__name__)is not str or function.__name__!=code.co_name
                or nonce_namespace.get(name)is not function or namespace.get(name)is not function
                or not _native_frame_matches(snapshot,function,native['identity_current'])):
            raise ValueError('named original nonce helper changed')
        return True
    return False


def _participant_begin(native,decoder,functions):
    """Closed callback bootstrap and bounded invocation-local occurrence state."""
    identity=native['identity']
    if not functions['_native_identity_encoder_current'][0](identity):
        raise ValueError('original participant codec bootstrap changed')
    rows={};bootstrap={}
    for key,row in native['functions'].items():
        function,code,namespace,binding=row
        snapshot=None if isinstance(binding,_ClassCellBinding)else native['frame_bindings'][key]
        rows['native.'+key]=dict(function=function,code=code,namespace=namespace,snapshot=snapshot,
            native_role=key,bootstrap=binding is not None,calls=0,returns=0)
    for key,row in decoder['functions'].items():
        function,code,namespace=row
        if key in ('decoder','parser','fetch'):continue # same actual native function, not a second occurrence
        special=key=='decode_value'
        snapshot=None if special else functions['_native_frame_binding'][0](function,None,identity)
        rows['decoder.'+key]=dict(function=function,code=code,namespace=namespace,snapshot=snapshot,
            native_role=None,bootstrap=True,decoder_special=special,calls=0,returns=0)
    for key,row in native['urllib']['rows'].items():
        rows['urllib.'+key]=dict(function=row['function'],code=row['code'],namespace=row['namespace'],
            snapshot=row.get('snapshot'),native_role=None,bootstrap=True,urllib=True,
            urlencode=key=='urlencode',calls=0,returns=0,
            entry_return_manifest_sha256=None)
    header=native['header_mapping']
    for key,row in header['data']['rows'].items():
        if key=='ccxt.base.exchange:Exchange.prepare_request_headers':continue
        function=row['function']
        rows['header.'+key]=dict(function=function,code=function.__code__,namespace=function.__globals__,
            snapshot=header['bindings'][key],native_role=None,bootstrap=True,header_role=key,
            module=function.__module__,qualname=function.__qualname__,calls=0,returns=0)
    factory=header['data']['rows']['requests.structures:CaseInsensitiveDict.__iter__']['function']
    rows['header.source_born_iterator']=dict(function=None,code=header['data']['generator_code'],namespace=factory.__globals__,
        snapshot=None,native_role=None,bootstrap=True,header_role='header_genexpr',
        module='requests.structures',qualname='CaseInsensitiveDict.__iter__.<locals>.<genexpr>',calls=0,returns=0)
    cookie_bank=native['cookie_clear'];cookie_row=cookie_bank['data']['rows']['http.cookiejar:CookieJar.clear'];cookie_fn=cookie_row['function']
    rows['cookie.clear_all']=dict(function=cookie_fn,code=cookie_fn.__code__,namespace=cookie_fn.__globals__,
        snapshot=cookie_bank['bindings']['http.cookiejar:CookieJar.clear'],native_role=None,bootstrap=True,cookie_clear=True,calls=0,returns=0)
    logging_bank=native['disabled_debug']
    for key,row in logging_bank['data']['rows'].items():
        if not key.startswith('logging:'):continue
        function=row['function']
        rows['logging.'+key]=dict(function=function,code=function.__code__,namespace=function.__globals__,
            snapshot=logging_bank['bindings'][key],native_role=None,bootstrap=True,logging_role=key.split(':',1)[1],calls=0,returns=0)
    # Objects are owned receivers, not Function/Code roster entries. Their
    # membership/lease and original bank are unchanged before/after the call.
    owners=[native['receiver']]
    for target in native['transport']['targets']:
        if type(target)is not FunctionType:
            if type(target)is MethodType:raise ValueError('unexpected bound transport roster member')
            owners.append(target);continue
        present=[row for row in rows.values()if row['function']is target]
        if present:
            for row in present:row['bootstrap']=True
            continue
        key='transport.'+str(len(rows))
        rows[key]=dict(function=target,code=target.__code__,namespace=target.__globals__,
            snapshot=_participant_transport_snapshot(target,native),native_role=None,
            bootstrap=True,transport=True,calls=0,returns=0,
            transport_class_boundary=target.__module__ in('requests.sessions','requests.adapters','config.native_tls_policy'))
    nonce_helpers={}
    for closed in tuple(rows.values()):
        if not closed.get('transport')or closed['snapshot']['family']!='nonce':continue
        nonce_namespace=closed['namespace']
        for name,function in native['nonce_helpers_data'].items():
            if(type(function.__name__)is not str or function.__name__!=function.__code__.co_name
                    or nonce_namespace.get(name)is not function):raise ValueError('original nonce named helper alias differs')
            snapshot=_native_frame_binding(function,None,identity)
            if digest(snapshot['manifest'])!=native['transport']['profiles']['selfheal.'+name]:
                raise ValueError('named nonce helper differs from original bank profile')
            nonce_helpers[name]=(function,function.__code__,function.__globals__,snapshot,nonce_namespace)
    entry_rows=tuple(row for row in rows.values()if row.get('transport')and row['snapshot']['family']=='entry')
    if entry_rows:
        from ccxt.base.types import Entry
        getter=native['entry_getter_data'];snapshot=_native_frame_binding(getter,None,identity)
        if(type(Entry)is not type or vars(Entry).get('__get__')is not getter
                or digest(snapshot['manifest'])!=native['transport']['profiles']['Entry.__get__']):
            raise ValueError('original closed Entry getter profile/slot differs')
        rows['entry.getter']=dict(function=getter,code=getter.__code__,namespace=getter.__globals__,
            snapshot=snapshot,native_role=None,bootstrap=True,entry_getter=True,
            entry_class=Entry,entry_rows=entry_rows,calls=0,returns=0)
    # The original bank already qualifies this exact normal method and
    # binds it in the closed nonce cell; it is not a generic closure callee.
    for closed in tuple(rows.values()):
        if not closed.get('transport')or closed['snapshot']['family']!='nonce':continue
        method=closed['snapshot']['edges'][1][2];function=method.__func__
        if function is not native['nonce_delegate_data']:raise ValueError('original nonce delegate DATA differs')
        snapshot=_native_frame_binding(function,None,identity)
        if digest(snapshot['manifest'])!=native['transport']['profiles']['native.fetch2']:
            raise ValueError('nonce delegate differs from original qualified transport profile')
        module=sys.modules.get('ccxt.base.exchange');owner=None if type(module)is not ModuleType else vars(module).get('Exchange')
        if type(owner)is not type or vars(owner).get('fetch2')is not function:
            raise ValueError('original nonce delegate class slot differs')
        if not any(row['function']is function for row in rows.values()):
            key='nonce.delegate.'+str(len(rows))
            rows[key]=dict(function=function,code=function.__code__,namespace=function.__globals__,
                snapshot=snapshot,native_role=None,bootstrap=True,nonce_delegate=True,
                delegate_owner=owner,calls=0,returns=0)
    bootstrap_live=[]
    for key,row in functions.items():
        function,code,namespace,binding=row
        if(type(function.__name__)is not str or function.__name__!=code.co_name):
            raise ValueError('native original bootstrap function name required')
        aliases=[(namespace,key,function)]if'.'not in key else[]
        kw=function.__kwdefaults__
        if kw is not None and(type(kw)is not dict or any(type(k)is not str for k in kw)):
            raise ValueError('native bootstrap keyword metadata required')
        bootstrap_live.append((function,code,namespace,(function.__module__,function.__qualname__,code.co_name),
            _participant_scalar(function.__defaults__),None if kw is None else tuple((k,_participant_scalar(v))for k,v in kw.items()),tuple(aliases)))
    for key,row in decoder['functions'].items():
        if key in('fetch','parser','decoder','decode_value'):continue
        function,code,namespace=row;kw=function.__kwdefaults__
        bootstrap_live.append((function,code,namespace,(function.__module__,function.__qualname__,code.co_name),
            _participant_scalar(function.__defaults__),None if kw is None else tuple((k,_participant_scalar(v))for k,v in kw.items()),()))
    by_code=_participant_code_index(rows)
    for key,row in rows.items():
        if row['bootstrap']:
            bootstrap[key]=(dict(module=row['module'],qualname=row['qualname'])if row.get('header_role')else
                dict(module=row['function'].__module__,qualname=row['function'].__qualname__))
    return dict(rows=rows,by_code=by_code,active={},stack=[],ordinal=0,chain=bytes(32),
        bootstrap=bootstrap,bootstrap_live=tuple(bootstrap_live),owners=tuple(owners),
        bootstrap_profiles=dict(source={},decoder=decoder['profiles'],transport=native['transport']['profiles'],
            header_mapping=header['manifest'],disabled_debug=logging_bank['manifest'],cookie_clear=cookie_bank['manifest'],urllib=dict(urlencode=native['urllib']['rows']['urlencode']['manifest'],
                references={key:row['binding'].sha256 for key,row in native['urllib']['rows'].items()if key!='urlencode'})),
        native_type=type,function_type=FunctionType,closed=False,qualified={},delegated_direct_calls=0,nonce_helpers=nonce_helpers)


def _market_sort_event(state, bank, frame, event, arg, key):
    # A private child observation. The SDK sort_by parent retains its V4 events.
    native = state['native']
    functions = state['functions']
    rows = bank['rows']
    sort_row = rows['market_sort_by']
    set_row = rows['market_set_markets']
    load_row = rows['market_load_markets']
    at = functions['_transport_header_source_frame'][0]
    parent = frame if key == 'market_sort_by' else frame.f_back
    producer = parent.f_back if parent is not None else None
    outer = producer.f_back if producer is not None else None
    if not at(parent, sort_row):
        return False
    values = parent.f_locals
    array, field, descending, default = (values.get(name) for name in ('array', 'key', 'descending', 'default'))
    receiver = native['receiver']
    active = state['participants']['active']
    sdk = native['functions']
    # Admit only the original catalogue, kline and Binance book sort sites.
    row_widths = None
    if at(producer, set_row) and at(outer, load_row, 0):
        site = next((i for i in range(4) if at(producer, set_row, i)), None)
        if site is None:
            return False
        if (sdk['set_markets'][0] is not set_row['function']
                or sdk['load_markets'][0] is not load_row['function']):
            raise ValueError('original CCXT catalogue sort ancestor changed')
        expected_field, expected_descending, expected_default = (
            ('spot', True, True), ('code', False, ''), ('code', False, ''), ('code', False, 0))[site]
        expected_scalar = bool if site == 0 else str

    elif (state['method'] == 'fetch_ohlcv' and at(producer, rows['market_parse_ohlcvs'], 0)
            and functions['_frame_is'][0](outer, sdk['fetch_ohlcv'])):
        parse_row = rows['market_parse_ohlcvs']
        if (sdk['parse_ohlcvs'][0] is not parse_row['function']
                or producer.f_locals.get('results') is not array
                or producer.f_locals.get('ohlcvs') is not outer.f_locals.get('response')):
            raise ValueError('actual original CCXT OHLCV sort input required')
        expected_field, expected_descending, expected_default = 0, False, 0
        expected_scalar = int
        row_widths = (6,)
    elif (state['method'] == 'fetch_order_book'
            and functions['_frame_is'][0](outer, sdk['fetch_order_book'])
            and sdk['fetch_order_book'][0].__module__ == 'ccxt.binance'):
        book_row = rows['market_parse_order_book']
        if at(producer, book_row, 0):
            side = 'bids'
        elif at(producer, book_row, 1):
            side = 'asks'
        else:
            return False
        if (sdk['parse_order_book'][0] is not book_row['function']
                or producer.f_locals.get(side) is not array
                or producer.f_locals.get('orderbook') is not outer.f_locals.get('response')):
            raise ValueError('actual original CCXT order-book sort input required')
        expected_field, expected_descending, expected_default = 0, side == 'bids', 0
        expected_scalar = float
        row_widths = (2, 3)
    else:
        return False

    sorts = bank['market_sorts']
    anchor = id(parent)
    scope = sorts.get(anchor)
    lease = native['lease']
    if (any(active.get(id(owner), {}).get('frame') is not owner for owner in (producer, outer))
            or producer.f_locals.get('self') is not receiver or outer.f_locals.get('self') is not receiver
            or sdk['sort_by'][0] is not sort_row['function']
            or lease['get'](receiver, 'sort_by', None) is not sort_row['slot']
            or not functions['_participant_lease_current'][0](native, lease)):
        raise ValueError('actual original CCXT sort receiver and live ancestor lease required')

    if (type(array) is not list or len(array) > _MAX_ROWS
            or type(field) is not type(expected_field) or field != expected_field
            or descending is not expected_descending
            or type(default) is not type(expected_default) or default != expected_default
            or type(_ORIGINAL_SORTED) is not BuiltinFunctionType or _ORIGINAL_SORTED.__name__ != 'sorted'
            or _ORIGINAL_SORTED.__module__ != 'builtins' or _ORIGINAL_SORTED.__self__ is not builtins
            or builtins.sorted is not _ORIGINAL_SORTED
            or parent.f_globals.get('sorted', parent.f_builtins.get('sorted')) is not _ORIGINAL_SORTED):
        raise ValueError('actual original CCXT catalog sort operands and native sorted required')
    parent_return, value_return, default_return = sort_row['return_pcs']
    if key == 'market_sort_by':
        if not functions['_transport_header_current'][0](bank):
            raise ValueError('original CCXT catalog sort source or descriptor changed')
        if event == 'call':
            if scope is not None or len(sorts) >= _MAX_FRAMES:
                raise ValueError('original CCXT catalog sort frame budget or identity changed')
            sorts[anchor] = dict(array=id(array), count=len(array), seen=0, child=None)
        elif event == 'return':
            sorts.pop(anchor, None)
            if (scope is None or scope['array'] != id(array) or scope['count'] != len(array)
                    or scope['child'] is not None or scope['seen'] != scope['count']
                    or frame.f_lasti != parent_return or type(arg) is not list or len(arg) != scope['count']):
                raise ValueError('original CCXT catalog sort returned without all actual key observations')
        return False

    if (scope is None or active.get(anchor, {}).get('frame') is not parent
            or scope['array'] != id(array) or scope['count'] != len(array) or scope['seen'] >= scope['count']
            or not at(parent, sort_row, 0) or frame.f_code is not sort_row['key_generator']
            or frame.f_globals is not sort_row['namespace']):
        raise ValueError('actual original CCXT catalog sort-key parent and Code required')
    local = frame.f_locals
    item = local.get('k')
    if (item is not array[scope['seen']] or local.get('key') is not field
            or local.get('default') is not default):
        raise ValueError('actual original CCXT sort-key item and closure required')
    if row_widths is not None:
        if type(item) is not list or len(item) not in row_widths:
            raise ValueError('actual original CCXT sequence sort row required')
    elif (type(item) is not dict or len(item) > _MAX_ROWS
            or any(type(name) is not str for name in dict.__iter__(item)) or field not in item):
        raise ValueError('actual original CCXT catalogue sort-key field required')
    value = item[field]
    if value is not None and type(value) is not expected_scalar:
        raise ValueError('actual original CCXT catalog sort-key scalar required')
    outcome = (id(frame), id(default if value is None else value), default_return if value is None else value_return)
    if event == 'call':
        if scope['child'] is not None:
            raise ValueError('nested original CCXT catalog sort-key observation')
        scope['child'] = outcome
    elif event == 'return':
        if scope['child'] != outcome or id(arg) != outcome[1] or frame.f_lasti != outcome[2]:
            raise ValueError('actual original CCXT catalog sort-key return differs')
        scope['child'] = None
        scope['seen'] += 1
    else:
        raise ValueError('original CCXT catalog sort-key event outside call/return')
    return True


def _participant_event(state,frame,event,arg=None):
    """Every admitted actual frame occurrence, no source/JSON/full-freeze call."""
    ledger=state['participants'];native=state['native'];functions=state['functions']
    if event=='return':functions['_transport_debug_parent_return'][0](state,frame)
    headers = native.get('transport_headers')
    if headers is not None:
        code_id = id(frame.f_code)
        consumer = headers['consumer_by_code'].get(code_id)
        if code_id in headers['by_code'] and functions['_trace_below'][0](state,frame):
            functions['_transport_header_marker'][0](native,functions,headers,frame,event,arg)
        if consumer is not None and functions['_trace_below'][0](state,frame):
            if consumer in ('market_sort_by', 'market_sort_key'):
                if functions['_market_sort_event'][0](state,headers,frame,event,arg,consumer):
                    return
            elif functions['_transport_response_consumer_event'][0](native,functions,headers,frame,event,arg,consumer):
                return
    if ledger['closed']:raise ValueError('participant evidence already closed')
    key=functions['_participant_frame_key'][0](ledger,native,frame)
    if key is None:
        parent=frame.f_back
        try:
            parent_key=None if parent is None else functions['_participant_frame_key'][0](ledger,native,parent)
            parent_row=None if parent_key is None else ledger['rows'][parent_key]
            direct=parent_row is not None
            nonce_boundary=(direct and parent_row.get('transport')is True and parent_row['snapshot']['family']=='nonce')
            boundary=(direct and parent_row.get('transport_class_boundary')is True
                and parent.f_code is parent_row['code']and parent.f_globals is parent_row['namespace'])
        finally:del parent
        if event=='call'and direct and functions['_trace_below'][0](state,frame):
            if nonce_boundary:
                if(not functions['_participant_lease_current'][0](native,native['lease'])
                        or not functions['_participant_nonce_boundary'][0](ledger,native,frame)):
                    raise ValueError('unknown or changed original nonce helper')
                if ledger['delegated_direct_calls']>=_MAX_ROWS*_MAX_FRAMES:raise ValueError('nonce class observation budget')
                ledger['delegated_direct_calls']+=1;return
            if boundary:
                if not functions['_participant_lease_current'][0](native,native['lease']):
                    raise ValueError('actual original TLS lease changed at transport boundary')
                if not functions['_participant_transport_current'][0](parent_row['snapshot'],native):
                    raise ValueError('original closed transport boundary changed')
                # Exactly the old bank's named-head/own Session+Adapter
                # contract. Descendant globals/defaults were never qualified
                # by that bank and are NOT promoted into individual roles.
                if ledger['delegated_direct_calls']>=_MAX_ROWS*_MAX_FRAMES:
                    raise ValueError('closed transport boundary observation budget')
                ledger['delegated_direct_calls']+=1
                return
            raise ValueError('unlisted actual direct participant call')
        return
    if not functions['_participant_lease_current'][0](native,native['lease']):
        raise ValueError('actual original TLS clone/session/adapter lease changed')
    row=ledger['rows'][key]
    if frame.f_code is not row['code']or frame.f_globals is not row['namespace']:
        raise ValueError('actual participant Code/Globals mismatch')
    if not functions['_trace_below'][0](state,frame):return
    function=row['function'];role=row['native_role']
    if not row.get('header_role')and(type(function)is not FunctionType or type(function.__module__)is not str or type(function.__qualname__)is not str
            or type(function.__name__)is not str or function.__name__!=row['code'].co_name):
        raise ValueError('actual participant native metadata required')
    description_sha=None
    if row.get('header_role'):
        if functions['_requests_mapping_delegate'][0](state,row,frame,event):return
        if headers is not None and functions['_transport_header_delegate'][0](native,functions,headers,frame,event,arg,row['header_role']):return
        functions['_header_mapping_event'][0](state,row,frame,event,arg)
    elif row.get('cookie_clear'):
        functions['_cookie_clear_event'][0](state,frame,event,arg)
    elif row.get('logging_role'):
        if functions['_transport_debug_delegate'][0](state,row,frame,event,arg):return
        functions['_disabled_debug_event'][0](state,row,frame,event,arg)
    elif row.get('urllib'):
        if functions['_requests_mapping_delegate'][0](state,row,frame,event):return
        if not functions['_participant_urllib_current'][0](native['urllib'],native):
            raise ValueError('actual urllib aliases/default reference changed')
        if row.get('urlencode'):
            parent=frame.f_back;sdk=native['functions']['urlencode']
            try:
                if(parent is None or parent.f_code is not sdk[1]or parent.f_globals is not sdk[2]
                        or sdk[2].get('_urlencode')is not native['urllib']['module']
                        or frame.f_locals.get('quote_via')is not native['urllib']['rows']['quote']['function']):
                    raise ValueError('actual urllib urlencode caller/quote argument changed')
            finally:del parent
            description=functions['_participant_urllib_live_description'][0](native['urllib'],native)
            description_sha=digest(description)
            if description_sha!=digest(native['urllib']['rows']['urlencode']['manifest']):
                raise ValueError('urlencode entry/return description differs from original PRE')
            previous=row['entry_return_manifest_sha256']
            if previous is not None and previous!=description_sha:raise ValueError('urlencode occurrence descriptions differ')
            row['entry_return_manifest_sha256']=description_sha
    elif role is not None:
        if not functions['_native_market_frame_current'][0](native,role):
            raise ValueError('actual participant alias/default/receiver changed')
    elif row.get('transport'):
        if not functions['_participant_transport_current'][0](row['snapshot'],native):
            raise ValueError('original transport participant defaults/cells changed')
        owner=frame.f_locals.get('_self')if row['snapshot']['family']=='entry'else frame.f_locals.get('self')
        if owner is not None and not any(owner is value for value in ledger['owners']):
            # Entry closures bind the actual exchange, not arbitrary Entry
            # objects. Class-body helpers without self stay source-bound.
            raise ValueError('transport participant has another actual receiver')
    elif row.get('nonce_delegate'):
        if(frame.f_locals.get('self')is not native['receiver']
                or vars(row['delegate_owner']).get('fetch2')is not function
                or not functions['_native_frame_matches'][0](row['snapshot'],function,native['identity_current'])):
            raise ValueError('actual original nonce delegate receiver/slot/defaults changed')
    elif row.get('entry_getter'):
        if(vars(row['entry_class']).get('__get__')is not function
                or frame.f_locals.get('instance')is not native['receiver']
                or frame.f_locals.get('owner')is not type(native['receiver'])
                or not functions['_native_frame_matches'][0](row['snapshot'],function,native['identity_current'])):
            raise ValueError('actual original Entry getter owner/defaults/slot differs')
        entries=[]
        for sibling in row['entry_rows']:
            if not functions['_participant_transport_current'][0](sibling['snapshot'],native):
                raise ValueError('original getter Entry sibling changed')
            entries.append(sibling['snapshot']['edges'][0][2])
        if not any(frame.f_locals.get('self')is entry for entry in entries):
            raise ValueError('actual getter Entry is outside original closed bank')
    elif row.get('decoder_special'):
        if not state['decoder_call']['decoder_heads']['functions']['snapshot'][0](native['receiver'],state['decoder_call']['decoder_heads'])['valid']:
            raise ValueError('original decoder native whitespace/receiver changed')
    elif not functions['_native_frame_matches'][0](row['snapshot'],function,native['identity_current']):
        raise ValueError('actual decoder participant default changed')
    if role=='prepare_request_headers'and event=='return':
        functions['_header_mapping_parent_return'][0](state,frame)
    if event=='return':functions['_requests_mapping_return'][0](state,frame)
    if ledger['ordinal']>=_MAX_ROWS*_MAX_FRAMES:raise ValueError('participant occurrence budget exceeded')
    ledger['ordinal']+=1;ordinal=ledger['ordinal'];active=ledger['active'];stack=ledger['stack']
    if event=='call':
        if len(active)>=_MAX_FRAMES or id(frame)in active:raise ValueError('participant live frame budget/identity conflict')
        parent=frame.f_back;joined=None
        try:
            for _ in range(96):
                if parent is None:break
                item=active.get(id(parent))
                if item is not None:
                    if item['frame']is not parent:raise ValueError('participant frame identity reused')
                    joined=item['ordinal'];break
                parent=parent.f_back
        finally:del parent
        expected=None if not stack else stack[-1]['ordinal']
        if joined!=expected:raise ValueError('participant actual parent stack mismatch')
        item=dict(frame=frame,key=key,ordinal=ordinal,parent=joined)
        active[id(frame)]=item;stack.append(item);row['calls']+=1
        occurrence=ordinal;parent_id=0 if joined is None else joined
    elif event=='return':
        item=active.pop(id(frame),None)
        if item is None or item['frame']is not frame or not stack or stack[-1]is not item or item['key']!=key:
            raise ValueError('participant return lacks its actual same-frame call')
        stack.pop();row['returns']+=1;occurrence=item['ordinal'];parent_id=0 if item['parent']is None else item['parent']
        item.clear() # release strong frame reference immediately, including exceptional return
    else:raise ValueError('participant event outside call/return')
    # Native hashlib dispatch is already qualified by the existing codec
    # bootstrap and freshly checked by every frame default check above.
    identity=native['identity'];sha=identity['globals']['hashlib'].sha256
    if not functions['_native_identity_encoder_current'][0](identity):raise ValueError('participant digest dispatch changed')
    token=(ordinal.to_bytes(8,'big')+occurrence.to_bytes(8,'big')+parent_id.to_bytes(8,'big')
        +(b'C'if event=='call'else b'R')+key.encode('ascii')
        +(b''if description_sha is None else bytes.fromhex(description_sha)))
    ledger['chain']=sha(ledger['chain']+token).digest()


def _participant_qualify(state,phase,*,post_header=None,post_debug=None,post_cookie=None,post_requests=None,post_transport=None,post_urllib=None):
    """Original full double-description/source qualification OUTSIDE callback."""
    from trading.original_futures_phase_snapshot import resolve_phase
    from trading.native_training_qualification import _origin
    deadline = state.get('post_deadline')
    ledger=state['participants'];native=state['native'];functions=state['functions']
    if ledger['active']or ledger['stack']:raise ValueError('actual participant call/return incomplete')
    header=native['header_mapping']
    if header['scopes']or not functions['_header_mapping_current'][0](native,header,functions):
        raise ValueError('original session-header Mapping conversion incomplete or changed')
    if(type(post_header)is not dict or post_header['manifest']!=header['manifest']
            or any(post_header[key]is not header[key]for key in('session','headers','store'))
            or post_header['data']['generator_code']is not header['data']['generator_code']):
        raise ValueError('original session-header Source/receiver/iterator differs after call')
    logging_bank=native['disabled_debug'];post_logging=post_debug
    if(type(post_logging)is not dict or logging_bank['scopes']or not functions['_disabled_debug_current'][0](native,logging_bank,functions)
            or post_logging['manifest']!=logging_bank['manifest']
            or any(post_logging[key]is not logging_bank[key]for key in('logger','manager','lock'))):
        raise ValueError('original disabled SDK logging PRE/POST join failed')
    cookie_bank=native['cookie_clear']
    functions['_cookie_clear_state'][0](native,cookie_bank,functions)
    if(type(post_cookie)is not dict or cookie_bank['scopes']or post_cookie['manifest']!=cookie_bank['manifest']
            or post_cookie['jar']is not cookie_bank['jar']or post_cookie['session']is not cookie_bank['session']):
        raise ValueError('original SDK cookie clear-all PRE/POST join failed')
    requests_bank=native['requests_mapping']
    if(requests_bank['active']or requests_bank['calls']!=requests_bank['returns']or type(post_requests)is not dict
            or post_requests['session']is not requests_bank['session']
            or post_requests['data']['function']is not requests_bank['data']['function']
            or post_requests['data']['manifest']!=requests_bank['data']['manifest']
            or not functions['_requests_mapping_parent_current'][0](native,requests_bank,functions)):
        raise ValueError('original Requests shared mapping parent PRE/POST/return differs')
    transport_debug=native['transport_debug']
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    if(type(post_transport)is not dict or post_transport is transport_debug
            or post_transport['source_phase'] is not phase
            or post_transport['source_receiver'] is not native['receiver']
            or post_transport['data'] is not post_logging['data']
            or transport_debug['scopes']or transport_debug['active']or transport_debug['parents']
            or transport_debug['calls']!=transport_debug['returns']
            or not functions['_disabled_debug_current'][0](native,post_logging,functions,check_fetch_alias=True)
            or not functions['_transport_debug_current'][0](native,transport_debug,functions)
            or not functions['_transport_debug_current'][0](native,post_transport,functions)
            or post_transport['parent_data']['manifest']!=transport_debug['parent_data']['manifest']
            or any(post_transport[key]is not transport_debug[key]for key in('logger','manager','lock','pool_class','adapter_class','connection_class'))
            or any(post_transport['parent_data']['rows'][name]['function']is not item['function']
                or post_transport['parent_data']['rows'][name]['code']is not item['code']
                or post_transport['parent_data']['rows'][name]['defaults']is not item['defaults']
                for name,item in transport_debug['parent_data']['rows'].items())):
        raise ValueError('original HTTPS logging current PRE/POST/parent return join failed')
    qualified={};code_seen={}
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    urllib_post=post_urllib
    if not functions['_participant_lease_current'][0](native,native['lease']):
        raise ValueError('actual original TLS lease changed before final qualification')
    if(type(urllib_post)is not dict or urllib_post is native['urllib']
            or urllib_post['source_phase']is not phase or urllib_post['source_receiver']is not native['receiver']
            or not functions['_participant_urllib_current'][0](urllib_post,native,check_name=True)
            or urllib_post['module']is not native['urllib']['module']or urllib_post['namespace']is not native['urllib']['namespace']
            or any(row['function']is not native['urllib']['rows'][key]['function']for key,row in urllib_post['rows'].items())
            or urllib_post['rows']['urlencode']['manifest']!=native['urllib']['rows']['urlencode']['manifest']):
        raise ValueError('original urllib final double description differs from PRE')
    for key,row in ledger['rows'].items():
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        if 'alias_of'in row:continue
        if row['calls']!=row['returns']:raise ValueError('actual participant call/return count mismatch')
        if not row['calls']:continue
        if row.get('header_role'):
            if not header['complete']:raise ValueError('actual complete own header consumption missing')
            qualified[key]=dict(module=row['module'],qualname=row['qualname'],calls=row['calls'],returns=row['returns'],
                proof=dict(kind='closed_original_session_header_participant_v3',role=row['header_role'],
                    bank_sha256=digest(header['manifest']),complete_conversions=header['complete'],
                    actual_own_receiver_view_iterator_join=True,pre_call_return_post_verified=True,
                    source_authority_verified=False,owner_state_verified=False))
            continue
        if row.get('cookie_clear'):
            final=post_cookie['data']['rows']['http.cookiejar:CookieJar.clear']
            if(final['function']is not row['function']or final['binding'].manifest!=row['snapshot']['manifest']
                    or row['calls']!=cookie_bank['complete']):raise ValueError('cookie clear-all final description/occurrence mismatch')
            qualified[key]=dict(module='http.cookiejar',qualname='CookieJar.clear',calls=row['calls'],returns=row['returns'],
                proof=dict(kind='closed_original_sdk_cookie_clear_all_participant_v3',bank_sha256=digest(cookie_bank['manifest']),
                    complete_calls=cookie_bank['complete'],actual_sdk_own_jar_parent_join=True,arguments_all_none=True,
                    fresh_empty_dictionary_return_verified=True,source_authority_verified=False))
            continue
        if row.get('logging_role'):
            key_role='logging:'+row['logging_role'];post_row=post_logging['data']['rows'][key_role]
            if(post_row['function']is not row['function']or post_row['binding'].manifest!=row['snapshot']['manifest']):
                raise ValueError('logging final double description differs from actual occurrence')
            qualified[key]=dict(module='logging',qualname=row['logging_role'],calls=row['calls'],returns=row['returns'],
                proof=dict(kind='closed_original_disabled_sdk_debug_participant_v3',role=row['logging_role'],
                    bank_sha256=digest(logging_bank['manifest']),disabled_debug_returns=logging_bank['complete'],
                    actual_sdk_logger_parent_join=True,native_disabled_returns_verified=True,source_authority_verified=False))
            continue
        function=row['function'];role=row['native_role']
        if(role is not None and row['snapshot']is None
                and not isinstance(native['functions'][role][3],_ClassCellBinding)):
            raise ValueError('unqualified SDK DATA cannot issue an actual participant proof')
        if (function.__code__ is not row['code']or function.__globals__ is not row['namespace']
                or type(function.__module__)is not str or type(function.__qualname__)is not str):
            raise ValueError('participant changed after last observed return')
        if row.get('urlencode'):
            description=urllib_post['rows']['urlencode']['manifest']
            if row['entry_return_manifest_sha256']!=digest(description):
                raise ValueError('final urllib description differs from observed entry/return descriptions')
            proof=dict(kind='closed_original_urllib_urlencode_default_ref_v3',manifest=description,
                manifest_sha256=digest(description),entry_return_manifest_sha256=row['entry_return_manifest_sha256'])
        elif row.get('transport'):
            if not functions['_participant_transport_current'][0](row['snapshot'],native):
                raise ValueError('transport participant changed after last return')
            proof=dict(kind='original_closed_transport_prepost_binding_v1',
                profiles_sha256=digest(native['transport']['profiles']))
            family=row['snapshot']['family']
            if family is not None:
                proof.update(closed_family=family,actual_receiver_cell_join=True,
                    pre_call_return_post_defaults_verified=True,
                    defaults_sha256=[value.hex()for value in row['snapshot']['defaults']])
        elif row.get('decoder_special'):
            # The existing full source/closed native-regex dispatcher was
            # independently run before profiling and again by _market_post.
            proof=dict(kind='closed_original_native_whitespace_decoder_v1',
                code_sha256=state['decoder_call']['decoder_heads']['dispatch']['decode_code_sha256'])
        elif role is not None and isinstance(native['functions'][role][3],_ClassCellBinding):
            binding=native['functions'][role][3]
            if not binding.matches(function):raise ValueError('original class-cell participant changed')
            proof=dict(kind='closed_original_classcell_binding_v1',manifest_sha256=binding.sha256)
        else:
            if role is None and not row.get('urllib')and not row.get('nonce_delegate')and not row.get('entry_getter'):original,binding=_origin(function.__module__,function.__qualname__)
            else:original,binding=resolve_phase(phase,function.__module__,function.__qualname__)
            if original is not function or binding.manifest!=row['snapshot']['manifest']:
                raise ValueError('participant final double-description differs from actual call/return defaults')
            proof=dict(kind='original_double_description_participant_v1',manifest=binding.manifest,
                manifest_sha256=binding.sha256,
                profile=dict(module=function.__module__,qualname=function.__qualname__,manifest_sha256=binding.sha256))
        qualified[key]=dict(module=function.__module__,qualname=function.__qualname__,
            calls=row['calls'],returns=row['returns'],proof=proof)
        code_seen[key]=row['calls']
    if not qualified:raise ValueError('no actual original participants')
    ledger['qualified']=qualified;ledger['closed']=True
    return dict(kind='phase_endpoint_executed_participants_v2',qualified=qualified,
        cookie_clear_observations=dict(complete_calls=cookie_bank['complete'],arguments_all_none=True,fresh_empty_dictionary_return_verified=True,source_authority_verified=False),
        disabled_debug_observations=dict(complete_calls=logging_bank['complete'],native_disabled_returns_verified=True,source_authority_verified=False),
        header_mapping_observations=dict(complete_conversions=header['complete'],
            consumed_keys=header['complete']*len(header['store_snapshot']),
            actual_own_session_headers_store_verified=True,actual_view_iterator_return_join=True,
            source_authority_verified=False),
        bootstrap=ledger['bootstrap'],bootstrap_profiles=ledger['bootstrap_profiles'],
        closed_code_groups=[dict(family=ledger['rows'][keys[0]]['snapshot']['family'],
            candidate_keys=list(keys),observed_keys=[key for key in keys if ledger['rows'][key]['calls']])
            for keys in ledger['by_code'].values()if len(keys)>1],
        event_count=ledger['ordinal'],event_chain_sha256=ledger['chain'].hex(),
        same_frame_call_return_join=True,full_double_description_outside_callback=True,
        actual_occurrence_own_tls_slot_checks=True,
        transport_class_delegation=dict(kind='unchanged_original_named_transport_bank_with_shared_debug_v4',
            transport_disabled_debug=dict(kind='original_owned_HTTPS_disabled_debug_class_v1',
                parent=transport_debug['parent_data']['manifest'],counts=transport_debug['counts'],parent_counts=transport_debug['parent_counts'],
                calls=transport_debug['calls'],returns=transport_debug['returns'],complete_calls=transport_debug['complete'],
                same_frame_call_return_join=True,original_pool_adapter_join_verified=True,
                individual_descendant_qualification=False,source_authority_verified=False),
            direct_descendant_calls=ledger['delegated_direct_calls'],
            named_bank_profiles_sha256=digest(native['transport']['profiles']),
            named_targets_and_own_receivers_prepost_verified=True,
            descendant_global_dependencies_verified=False,descendant_defaults_verified=False,
            shared_protocol_roles=dict(kind='original_owned_prepare_request_shared_protocol_class_v2',
                parent=requests_bank['data']['manifest'],counts=requests_bank['counts'],calls=requests_bank['calls'],returns=requests_bank['returns'],
                same_frame_call_return_join=True,original_parent_own_session_verified=True,
                individual_descendant_qualification=False,source_authority_verified=False)),
        declared_only_not_qualified=sorted(key for key,row in ledger['rows'].items()if not row['calls']and 'alias_of'not in row),
        suppressed_bootstrap_qualified=True,between_endpoints_unchanged_verified=False,
        successful_check_cache_used=False,source_authority_verified=False)


def _native_market_heads(exchange,compiled,helpers,phase=None,participants=False,*,ticker_trace=None,heads_deadline=None):
    ticker_task = ticker_trace.owner if ticker_trace is not None else None

    def source_work_expired():
        if heads_deadline is not None and time.monotonic() >= heads_deadline:
            return True
        # Only the published timeout for this original request can stop its
        # source checks early. The worker still owns the final dispatch check.
        return (ticker_task is not None and ticker_task['dispatch_expired'] is True
                and ticker_task['worker_deadline_bound'] is True
                and ticker_task['work_future'] is ticker_task['future']
                and time.monotonic is _MONOTONIC)

    if source_work_expired():
        return None
    from trading.native_training_qualification import _origin
    from trading.original_futures_public_capture import _source_receiver
    receiver,local,generation,resolver,resolver_sha=_source_receiver(exchange)
    if phase is not None:
        from trading.original_futures_phase_snapshot import resolve_phase, phase_participant_data
        _origin=lambda module,name,compiled=None:resolve_phase(phase,module,name)
    if type(participants)is not bool or participants and phase is None:raise ValueError('explicit source participant phase required')
    if inspect.getattr_static(receiver,'id',None)!='binanceusdm':
        raise ValueError('this native market cohort requires original Binance UM')
    functions={};profiles={};aliases={}
    fixed,fixed_binding=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
    if getattr(receiver,'number',None)is not float:raise ValueError('original SDK float-number cohort required')
    names=helpers['_participant_sdk_names'][0](receiver)if participants else _SDK_NAMES+_PARSER_HEADS
    for name in names:
        if source_work_expired():
            return None
        actual=getattr(receiver,name,None)
        function=actual.__func__ if type(actual)is MethodType else actual
        if type(actual)is MethodType and actual.__self__ is not receiver:
            raise ValueError('own native market SDK receiver required')
        if(type(function)is not FunctionType or type(function.__module__)is not str
                or type(function.__qualname__)is not str or type(function.__name__)is not str
                or function.__module__ not in('ccxt.base.exchange','ccxt.binance','ccxt.binanceusdm','ccxt.base.decimal_to_precision')):
            raise ValueError('closed original native market SDK method required')
        if(function.__module__,function.__qualname__)==('ccxt.binance','binance.safe_market'):
            original,manifest=fixed('ccxt.binance','binance.safe_market',compiled=compiled)
            binding=_ClassCellBinding(original,manifest)
        elif participants:
            original=phase_participant_data(phase,function.__module__,function.__qualname__);binding=None
        else:original,binding=_origin(function.__module__,function.__qualname__,compiled=compiled)
        if function is not original:raise ValueError('actual original market SDK method required')
        functions[name]=_loaded_row(original,binding)
        aliases[name]=(receiver,name)
        profiles[name]=(dict(kind='unqualified_loaded_participant_DATA_v1',module=function.__module__,qualname=function.__qualname__)
            if binding is None else dict(module=function.__module__,qualname=function.__qualname__,manifest_sha256=binding.sha256))
    if source_work_expired():
        return None
    base_module=sys.modules['ccxt.base.exchange'];base=vars(base_module)['Exchange']
    parent,parent_binding=_origin('ccxt.base.exchange','Exchange.safe_market',compiled=compiled)
    if vars(base).get('safe_market')is not parent:raise ValueError('actual native safe_market super target required')
    functions['safe_market.super']=_loaded_row(parent,parent_binding);aliases['safe_market.super']=(base,'safe_market')
    profiles['safe_market.super']=dict(module='ccxt.base.exchange',qualname='Exchange.safe_market',manifest_sha256=parent_binding.sha256)
    profiles['classcell_role_head']=dict(module='bot_utils.funding_schedule',qualname='_bitget_transport_role',manifest_sha256=fixed_binding.sha256)
    from ccxt.base.precise import Precise
    if(type(Precise)is not type or Precise.__bases__!=(object,)
            or Precise.__new__ is not object.__new__ or Precise.__getattribute__ is not object.__getattribute__):
        raise ValueError('original native decimal helper class required')
    for name in _PRECISE_HEADS:
        if source_work_expired():
            return None
        if participants:
            function=phase_participant_data(phase,'ccxt.base.precise','Precise.'+name);binding=None
        else:function,binding=_origin('ccxt.base.precise','Precise.'+name,compiled=compiled)
        if getattr(Precise,name)is not function:raise ValueError('original native decimal helper alias required')
        key='Precise.'+name;functions[key]=_loaded_row(function,binding);aliases[key]=(Precise,name)
        profiles[key]=(dict(kind='unqualified_loaded_participant_DATA_v1',module='ccxt.base.precise',qualname='Precise.'+name)
            if binding is None else dict(module='ccxt.base.precise',qualname='Precise.'+name,manifest_sha256=binding.sha256))
    if source_work_expired():
        return None
    identity=helpers['_native_identity_encoder_sources'][0](compiled)
    frame_bindings = {}
    for name, row in functions.items():
        if source_work_expired():
            return None
        if not isinstance(row[3], _ClassCellBinding):
            frame_bindings[name] = helpers['_native_frame_binding'][0](
                row[0], row[3], identity, candidate_data=participants and row[3] is None)
    if source_work_expired():
        return None
    for key,row in identity['heads'].items():
        profiles['identity_encoder.'+key]=dict(module=row[0].__module__,qualname=row[0].__qualname__,manifest_sha256=row[3].sha256)
    for key,row in identity['prefix_heads'].items():
        profiles['identity_prefix.'+key]=dict(module=row[0].__module__,qualname=row[0].__qualname__,manifest_sha256=row[3].sha256)
    result=dict(exchange=exchange,receiver=receiver,local=local,generation=generation,resolver=resolver,
        resolver_sha=resolver_sha,functions=functions,profiles=profiles,aliases=aliases,precise=Precise,
        class_bases=tuple((cls,cls.__bases__)for cls in(type(receiver),sys.modules['ccxt.binance'].binance,base)),
        transport=helpers['native.transport'][0](receiver,_NATIVE_PATHS),frame_bindings=frame_bindings,participants=participants,
        frame_match=helpers['_native_frame_matches'],identity_current=helpers['_native_identity_encoder_current'],identity=identity)
    if source_work_expired():
        return None
    if participants:
        result['nonce_delegate_data']=phase_participant_data(phase,'ccxt.base.exchange','Exchange.fetch2')
        result['entry_getter_data']=phase_participant_data(phase,'ccxt.base.types','Entry.__get__')
        result['nonce_helpers_data']={name:phase_participant_data(phase,module,name)for module,name in(
            ('config.exchange_config','_maybe_refresh_exchange_clock'),('config.exchange_config','resync_time_difference'),
            ('config.exchange_config','is_clock_skew_error'),('bot_utils.api_budget','try_consume_api_call'),
            ('bot_utils.api_budget','record_api_error'))}
        result['lease']=helpers['_participant_lease_snapshot'][0](result)
        result['urllib']=helpers['_participant_urllib_prepare'][0](result,phase,helpers)
        if source_work_expired():
            return None
        result['header_mapping']=helpers['_header_mapping_prepare'][0](result,phase,helpers)
        result['requests_mapping']=helpers['_requests_mapping_prepare'][0](result,helpers)
        if source_work_expired():
            return None
        result['disabled_debug']=helpers['_disabled_debug_prepare'][0](result,phase,helpers)
        result['transport_debug']=helpers['_transport_debug_prepare'][0](result,phase,helpers,result['disabled_debug'])
        if source_work_expired():
            return None
        result['transport_headers']=helpers['_transport_header_prepare'][0](consumer=True)
        result['cookie_clear']=helpers['_cookie_clear_prepare'][0](result,phase,helpers)
    return result


def _native_market_current(native,functions):
    # Saved Python body/alias checks only. Called by the existing own callback.
    receiver=native['receiver']
    if not functions['_native_identity_encoder_current'][0](native['identity']):return False
    if receiver.number is not float:return False
    if any(cls.__bases__!=parents for cls,parents in native['class_bases']):return False
    precise=native['precise']
    if(type(precise)is not type or precise.__bases__!=(object,)
            or precise.__new__ is not object.__new__ or precise.__getattribute__ is not object.__getattribute__
            or precise.__setattr__ is not object.__setattr__):return False
    if (canonical is not functions['persistence.canonical'][0]
            or digest is not functions['persistence.digest'][0]
            or _native_leaf is not functions['runtime.leaf'][0]
            or time.monotonic_ns is not _MONOTONIC_NS or sys.getprofile is not _GETPROFILE
            or sys.setprofile is not _SETPROFILE or threading.get_ident is not _GETIDENT
            or os.getpid is not _GETPID):return False
    for name,row in native['functions'].items():
        function,code,namespace,binding=row
        if(function.__code__ is not code or function.__globals__ is not namespace
                or type(function.__name__)is not str or function.__name__!=code.co_name):return False
        if isinstance(binding,_ClassCellBinding)and not binding.matches(function):return False
        owner,alias=native['aliases'][name];actual=getattr(owner,alias,None)
        if type(actual)is MethodType:
            if actual.__self__ is not owner or actual.__func__ is not function:return False
        elif actual is not function:return False
        if 'Precise'in namespace and namespace['Precise']is not native['precise']:return False
    for key,row in functions.items():
        function,code,namespace,binding=row
        if(function.__code__ is not code or function.__globals__ is not namespace
                or type(function.__name__)is not str or function.__name__!=code.co_name):return False
        if '.'not in key and namespace.get(key)is not function:return False
        if key.split('.')[0]in('_NativeTrace','_OptionalNativeTrace','_PublicCallScope','_CatalogScope','_TickerWorkerScope','_ScanScope','_ClassCellBinding'):
            cls=namespace.get(key.split('.')[0])
            if(type(cls)is not type or cls.__bases__!=(object,)
                    or vars(cls).get(key.split('.')[1])is not function
                    or cls.__new__ is not object.__new__ or cls.__getattribute__ is not object.__getattribute__):return False
    return True


def _own_market_check_plan(functions):
    """Invocation-local key classification only; no checked function result."""
    # Read actual function builtins as DATA, without resolving a missing or
    # foreign newly-used builtin through LOAD_GLOBAL or a custom mapping.
    # Identity comparison only: never execute a changed optional plan callee.
    try:
        original_dispatch=(_OWN_PLAN_GLOBALS is globals and _NAME_TYPE_FACTORY is type
            and _OWN_PLAN_LEN is len)
    except NameError:
        original_dispatch=False
    if not original_dispatch:return None
    namespace=_OWN_PLAN_GLOBALS();current=namespace.get('_own_market_current')
    if (_NAME_TYPE_FACTORY(current)is not _OWN_PLAN_FUNCTION
            or current.__globals__ is not namespace
            or _NAME_TYPE_FACTORY(current.__builtins__)is not _OWN_PLAN_DICT
            or _NAME_TYPE_FACTORY(functions)is not _OWN_PLAN_DICT):return None
    actual=current.__builtins__
    if (namespace.get('type',actual.get('type'))is not _NAME_TYPE_FACTORY
            or namespace.get('len',actual.get('len'))is not _OWN_PLAN_LEN
            or namespace.get('str',actual.get('str'))is not _OWN_PLAN_STR
            or namespace.get('dict',actual.get('dict'))is not _OWN_PLAN_DICT
            or namespace.get('tuple',actual.get('tuple'))is not _OWN_PLAN_TUPLE):return None
    rows=[]
    for key in functions:
        if type(key)is not _OWN_PLAN_STR:return None
        if '.'not in key:rows.append((key,0,None,None))
        else:
            parts=key.split('.')
            if parts[0]in('_NativeTrace','_OptionalNativeTrace','_PublicCallScope','_CatalogScope','_TickerWorkerScope','_ScanScope','_ClassCellBinding'):
                rows.append((key,1,parts[0],parts[1]))
            else:rows.append((key,2,None,None))
    return functions,tuple(rows),current


def _own_market_current(functions,plan):
    if(canonical is not functions['persistence.canonical'][0]
            or digest is not functions['persistence.digest'][0]
            or _native_leaf is not functions['runtime.leaf'][0]):return False
    # Consume the actual live mapping in its actual order. A missing, replaced,
    # reordered or foreign key uses the original classification at that row.
    # Neither rows, alias values nor successful validation results are retained.
    planned=();count=0;position=0
    try:
        original_dispatch=(_OWN_PLAN_GLOBALS is globals and _NAME_TYPE_FACTORY is type
            and _OWN_PLAN_LEN is len)
    except NameError:
        original_dispatch=False
    if original_dispatch:
        namespace=_OWN_PLAN_GLOBALS();current=namespace.get('_own_market_current')
        if (_NAME_TYPE_FACTORY(current)is _OWN_PLAN_FUNCTION
                and current.__globals__ is namespace
                and _NAME_TYPE_FACTORY(current.__builtins__)is _OWN_PLAN_DICT
                and _NAME_TYPE_FACTORY(functions)is _OWN_PLAN_DICT
                and _NAME_TYPE_FACTORY(plan)is _OWN_PLAN_TUPLE
                and _OWN_PLAN_LEN(plan)==3 and plan[0]is functions and plan[2]is current
                and _NAME_TYPE_FACTORY(plan[1])is _OWN_PLAN_TUPLE):
            actual=current.__builtins__
            if (namespace.get('type',actual.get('type'))is _NAME_TYPE_FACTORY
                    and namespace.get('len',actual.get('len'))is _OWN_PLAN_LEN
                    and namespace.get('str',actual.get('str'))is _OWN_PLAN_STR
                    and namespace.get('dict',actual.get('dict'))is _OWN_PLAN_DICT
                    and namespace.get('tuple',actual.get('tuple'))is _OWN_PLAN_TUPLE):
                planned=plan[1];count=_OWN_PLAN_LEN(planned)
    for key,row in functions.items():
        function,code,namespace,binding=row
        if(function.__code__ is not code or function.__globals__ is not namespace
                or type(function.__name__)is not str or function.__name__!=code.co_name):return False
        prepared=planned[position]if position<count else None
        position+=1
        if prepared is not None and key is prepared[0]:
            if prepared[1]==0:
                if namespace.get(key)is not function:return False
            elif prepared[1]==1:
                cls=namespace.get(prepared[2])
                if type(cls)is not type or vars(cls).get(prepared[3])is not function:return False
        else:
            if '.'not in key:
                if namespace.get(key)is not function:return False
            elif(parts:=key.split('.'))[0]in('_NativeTrace','_OptionalNativeTrace','_PublicCallScope','_CatalogScope','_TickerWorkerScope','_ScanScope','_ClassCellBinding'):
                cls=namespace.get(parts[0])
                if type(cls)is not type or vars(cls).get(parts[1])is not function:return False
    return(time.monotonic_ns is _MONOTONIC_NS and sys.getprofile is _GETPROFILE
        and sys.setprofile is _SETPROFILE and threading.get_ident is _GETIDENT and os.getpid is _GETPID)


def _native_market_frame_current(native,role):
    row=native['functions'][role];function,code,namespace,binding=row
    if(function.__code__ is not code or function.__globals__ is not namespace
                or type(function.__name__)is not str or function.__name__!=code.co_name):return False
    if isinstance(binding,_ClassCellBinding):
        if not binding.matches(function):return False
    elif(native['frame_bindings'][role]is None
            or not native['frame_match'][0](native['frame_bindings'][role],function,native['identity_current'])):return False
    if any(cls.__bases__!=parents for cls,parents in native['class_bases']):return False
    owner,alias=native['aliases'][role];actual=getattr(owner,alias,None)
    if type(actual)is MethodType:
        if actual.__self__ is not owner or actual.__func__ is not function:return False
    elif actual is not function:return False
    if 'Precise'in namespace and namespace['Precise']is not native['precise']:return False
    return native['receiver'].number is float


def _decoder_heads(native,functions,profiles):
    # All source I/O in the already existing dispatch factory occurs before
    # profiling, never in a native frame callback.
    from trading.native_training_qualification import _origin
    compiled={};heads={};loaded={}
    for key,name in _DECODER_ROLES:
        function,code,namespace,binding=native['functions'][name]
        if binding is None:
            original,binding=_origin(function.__module__,function.__qualname__,compiled=compiled)
            if original is not function or binding.manifest!=native['frame_bindings'][name]['manifest']:
                raise ValueError('decoder bootstrap differs from original participant DATA')
            native['functions'][name]=(function,code,namespace,binding)
            native['profiles'][name]=dict(module=function.__module__,qualname=function.__qualname__,manifest_sha256=binding.sha256)
        heads[key]=(function,code,namespace);loaded[key]=native['profiles'][name]
    for key,name in (('loads','json.loads'),('snapshot','_json_decoder_snapshot'),
            ('event','_native_json_event'),('data','_data'),('policy','_native_json_policy'),
            ('integer','_native_json_integer'),('mode','_native_json_mode'),
            ('dispatch','_json_decoder_dispatch_sources'),('scanner','_native_json_scanner_current')):
        module='json'if name=='json.loads'else'trading.spot_upstream_capture';name='loads'if module=='json'else name
        function,binding=_origin(module,name,compiled=compiled)
        if function.__globals__.get(name)is not function:raise ValueError('existing decoder source alias changed')
        heads[key]=(function,function.__code__,function.__globals__)
        loaded[key]=dict(module=module,qualname=name,manifest_sha256=binding.sha256)
    dispatch=heads['dispatch'][0]();heads.update(dispatch['functions']);loaded.update(dispatch['profiles'])
    loaded['decode_code']=dict(kind='original_json_decoder_decode_code_only_v1',
        code_sha256=dispatch['decode_code_sha256'],native_whitespace_default_pattern=r'[ \t\n\r]*',
        native_whitespace_default_flags=120,defaults_qualified_by_codehash=False)
    result=dict(functions=heads,profiles=loaded,json_module=sys.modules['json'],dispatch=dispatch)
    tags={heads[key][1]:(tag,heads[key][2])for key,tag in(('decoder','native_json_decode'),
        ('loads','native_json_loads'),('ctor','native_json_ctor'),('decode_value','native_json_decode_value'),
        ('raw_decode','native_json_raw_decode'))}
    return result,tags


def _trace_below(state,frame):
    root=state['owner'];head=root['caller'];seen_native=False
    for _ in range(96):
        if frame is None:return False
        if _frame_is(frame,state['native']['functions'][state['method']]):
            if frame.f_locals.get('self')is not state['native']['receiver']:return False
            seen_native=True
        if _frame_is(frame,head):
            return seen_native and frame.f_locals.get(root['actor_local'])is root['actor']
        frame=frame.f_back
    return False


def _raw_members(value):
    if type(value)is list:return tuple(value)
    if type(value)is dict:
        if type(value.get('symbols'))is list:return tuple(value['symbols'])
        return (value,)
    return ()


def _trace_event(state,frame,event,arg):
    native=state['native'];receiver=native['receiver'];f=state['functions']
    # The closure prechecks every saved own/native Code+Globals+alias pointer
    # before entering this function. All decisive transitive helpers are saved.
    decoder=state['decoder_call'];code=frame.f_code
    saved=state['decoder_code_ids'].get(id(code))
    tag=saved[1]if saved is not None and saved[0]is code else state['decoder_tags'].get(code)
    if tag is not None and frame.f_globals is tag[1]and f['_trace_below'][0](state,frame):
        decoder['decoder_heads']['functions']['event'][0](decoder,frame,tag[0],
            'start'if event=='call'else'return',arg)
        return
    saved=state['native_code_ids'].get(id(code))
    role=saved[1]if saved is not None and saved[0]is code else state['codes'].get(code)
    if role is not None and role.startswith('Precise.'):return
    if role not in('deep_extend','extend')and frame.f_locals.get('self')is not receiver:return
    if role is None or frame.f_globals is not native['functions'][role][2]:return
    if not f['_trace_below'][0](state,frame):return
    if role=='safe_market'and event=='call':state['safe_market_calls']+=1
    elif role=='safe_market.super'and event=='call':
        parent=frame.f_back;child=native['functions']['safe_market']
        if parent is None or parent.f_code is not child[1]or parent.f_globals is not child[2]:
            state['reasons'].add('actual_safe_market_super_caller_unavailable')
        else:state['safe_market_super_calls']+=1
    if role=='fetch':
        if event=='call':
            url=frame.f_locals.get('url');method=frame.f_locals.get('method');body=frame.f_locals.get('body')
            if type(url)is not str or len(url)>4096 or '://'not in url:return
            authority,_,tail=url.split('://',1)[1].partition('/');path='/'+tail.partition('?')[0]
            if '@'in authority or path not in _NATIVE_PATHS or method!='GET'or body is not None:
                state['reasons'].add('nonpublic_or_unsupported_native_market_route');return
            if len(state['fetch_frames'])>=_MAX_FRAMES:
                state['reasons'].add('native_market_frame_budget');return
            record=dict(path=path,method=method,call_ns=time.monotonic_ns())
            state['fetch_frames'][id(frame)]=record
            decoder['raw_frames'][id(frame)]=record
        elif event=='return':
            record=state['fetch_frames'].pop(id(frame),None);decoder['raw_frames'].pop(id(frame),None)
            if record is None:return
            raw=f['_public_data'][0](arg,_RAW_KEYS)
            payload=canonical(raw)
            if state['bytes']+len(payload)>_MAX_CALL_BYTES:
                state['reasons'].add('native_market_payload_budget');return
            state['bytes']+=len(payload);record.update(return_ns=time.monotonic_ns(),raw=raw)
            state['documents'].append(record)
            decoder['raw_responses'].append(dict(fetch_id=id(frame),value=arg))
            for index,row in enumerate(f['_raw_members'][0](arg)):
                if len(state['members'])>=_MAX_ROWS:state['reasons'].add('native_market_row_budget');break
                state['members'][id(row)]=(row,len(state['documents'])-1,index,f['_public_data'][0](row,_RAW_KEYS))
        return
    if role==state['method']:
        if event=='call':
            state['native_starts']+=1;state['native_frame']=id(frame)
            state['arguments']={name:f['_public_data'][0](frame.f_locals[name])for name in('symbol','symbols','timeframe','since','limit','reload','params')if name in frame.f_locals}
        elif event=='return':
            if id(frame)!=state.get('native_frame'):state['reasons'].add('native_method_frame_join_missing');return
            state['native_returns']+=1;state['result']=arg
        return
    if role in('parse_ticker','parse_ohlcv','parse_market','parse_order_book')and event=='return':
        raw=next((frame.f_locals[k]for k in('ticker','ohlcv','market','orderbook')if k in frame.f_locals),None)
        member=state['members'].get(id(raw))
        if member is None or member[0]is not raw:return
        if f['_public_data'][0](raw,_RAW_KEYS)!=member[3]:
            state['reasons'].add('native_raw_changed_during_parser');return
        projected=f['_public_data'][0](arg,None if role=='parse_ohlcv'else _UNIFIED_KEYS)
        if len(state['parsed'])>=_MAX_ROWS:state['reasons'].add('native_parser_row_budget');return
        state['parsed'].append(dict(raw_object=raw,result_object=arg,document=member[1],raw_index=member[2],
            raw=member[3],unified=projected,role=role))
    elif role=='set_markets'and event=='return':
        state['catalog_set']=(frame.f_locals.get('markets'),arg)
    elif role=='deep_extend'and event=='return':
        args=frame.f_locals.get('args',())
        if type(args)is tuple:
            source=next((row for row in state['parsed']if any(x is row['result_object']for x in args)),None)
            if source is not None:
                state['catalog_merges'][id(arg)]=(arg,source)
    elif role=='extend'and event=='return':
        parent=frame.f_back;parser=native['functions']['parse_tickers']
        args=frame.f_locals.get('args',())
        if(parent is None or not f['_frame_is'][0](parent,parser)or type(args)is not tuple or len(args)!=2
                or args[1]is not parent.f_locals.get('params')):return
        parsed=next((row for row in state['parsed']if row['result_object']is args[0]),None)
        if parsed is None:return
        if not any(parent.f_locals.get(key)is args[0]for key in('parsedTicker','parsed')):return
        results=parent.f_locals.get('results')
        if type(results)is not list or type(arg)is not dict:return
        if len(state['ticker_merges'])>=_MAX_ROWS:raise ValueError('bounded native ticker transitions required')
        state['ticker_merges'][id(arg)]=(arg,parsed)
        context=state['ticker_aggregates'].setdefault(id(parent),dict(results=results,filtered=None))
        if context['results']is not results:raise ValueError('original ticker aggregate list changed')
    elif role=='filter_by_array':
        parent=frame.f_back;parser=native['functions']['parse_tickers']
        if parent is None or not f['_frame_is'][0](parent,parser):return
        context=state['ticker_aggregates'].get(id(parent))
        if context is None:return
        if event=='call':
            if(frame.f_locals.get('objects')is not context['results']or frame.f_locals.get('key')!='symbol'
                    or parent.f_locals.get('results')is not context['results']):return
            context['filter_frame']=id(frame);context['filter_inputs']=tuple(context['results'])
        elif event=='return'and id(frame)==context.get('filter_frame'):
            context['filtered']=arg
    elif role=='parse_tickers'and event=='return':
        context=state['ticker_aggregates'].get(id(frame));parent=frame.f_back
        if(context is None or context['filtered']is not arg or parent is None
                or not f['_frame_is'][0](parent,native['functions']['fetch_tickers'])
                or id(parent)!=state.get('native_frame')or frame.f_locals.get('results')is not context['results']):return
        before=context.get('filter_inputs',());after=tuple(context['results'])
        if len(before)!=len(after)or any(a is not b for a,b in zip(before,after,strict=True)):return
        state['ticker_aggregate_return']=arg


def _trace_result_members(state,result):
    # Native aggregate containers must retain the actual parsed/merge results.
    # Equal copied DTOs cannot substitute for the original SDK transition.
    if state['method']=='load_markets':
        transition=state.get('catalog_set')
        if transition is None or transition[1]is not result:return []
    if state['method']in('fetch_ticker','fetch_order_book')and type(result)is dict:values=(result,)
    elif type(result)is dict:values=tuple(result.values())
    elif type(result)is list:values=tuple(result)
    else:return []
    if state['method']=='fetch_tickers'and state.get('ticker_aggregate_return')is not result:return []
    rows=[]
    for value in values:
        parsed=next((row for row in state['parsed']if row['result_object']is value),None)
        if parsed is None:
            merge=state['catalog_merges'].get(id(value))
            if merge is not None and merge[0]is value:parsed=merge[1]
        if parsed is None:
            merged=state.get('ticker_merges',{}).get(id(value))
            if merged is not None and merged[0]is value:parsed=merged[1]
        if parsed is None:return []
        rows.append(dict(native_sha256=digest(parsed['raw']),
            unified=_public_data(value,None if state['method']=='fetch_ohlcv'else _UNIFIED_KEYS),
            document=parsed['document'],raw_index=parsed['raw_index']))
    return rows


_OWN_HEADS=('_transport_header_prepare', '_transport_header_current', '_transport_header_marker', '_transport_header_delegate', '_transport_header_owners', '_transport_header_source_frame', '_transport_response_header_lookup', '_transport_response_header_boundary', '_transport_response_consumer_handoff', '_transport_response_consumer_event', '_market_sort_event')+('_disabled_debug_logger_current', '_transport_debug_source_data', '_transport_debug_prepare', '_transport_debug_current', '_transport_debug_join', '_transport_debug_delegate', '_transport_debug_parent_return', '_transport_debug_reader_current')+('_requests_mapping_source_data','_requests_mapping_prepare','_requests_mapping_parent_current','_requests_mapping_delegate','_requests_mapping_return','_requests_mapping_reader_current')+('_cookie_clear_definitions','_cookie_clear_state','_cookie_clear_prepare','_cookie_clear_event','_cookie_clear_reader_current','_disabled_debug_dict_layout','_disabled_debug_dict_read','_disabled_debug_prepare','_disabled_debug_current','_disabled_debug_event','_disabled_debug_reader_current','_header_mapping_definitions', '_header_store_identity', '_header_mapping_prepare', '_header_mapping_current', '_header_mapping_scope', '_header_mapping_event', '_header_mapping_parent_return', '_header_manifest_native', '_header_mapping_reader_current', '_participant_sdk_names', '_participant_urllib_description', '_participant_urllib_prepare', '_participant_urllib_current', '_participant_urllib_live_description', '_participant_urllib_reader_current', '_participant_adapter_items', '_participant_lease_snapshot', '_participant_lease_current', '_participant_code_index', '_participant_frame_key', '_participant_nonce_boundary', '_participant_scalar', '_participant_bootstrap_current', '_participant_transport_snapshot', '_participant_transport_current', '_participant_begin', '_participant_event', '_participant_qualify')+('_public_data', '_frame_is', '_loaded_row', '_ClassCellBinding.__init__', '_ClassCellBinding.matches', '_native_market_heads', '_native_market_current', '_own_market_current', '_own_market_check_plan', '_native_market_frame_current', '_decoder_heads', '_trace_below', '_raw_members', '_trace_event', '_trace_result_members', '_market_group', '_market_post', '_native_trace_descriptor', '_NativeTrace.__init__', '_NativeTrace.__enter__', '_NativeTrace.__exit__', '_original_head', '_actual_head', '_scope_source_roles', '_ancestor', '_scope_actor', '_current_scan', '_source_profiles', '_ordinary_loss', '_emit_market_node', '_emit_native_node', '_node_reference', '_OptionalNativeTrace.__init__', '_OptionalNativeTrace.__enter__', '_OptionalNativeTrace.__exit__', 'observe_original_futures_public_call', '_PublicCallScope.__init__', '_PublicCallScope.__enter__', '_PublicCallScope.__exit__', 'invoke_original_futures_scan_entry', '_ScanScope.__init__', '_ScanScope.__enter__', '_ScanScope.__exit__', '_ScanScope.retain_timed_out_ticker_clone', '_inert_original_market_scope', '_set_original_market_profile', 'enable_original_futures_startup_market_capture', 'observe_original_futures_catalog', '_CatalogScope.__init__', '_CatalogScope.__enter__', '_CatalogScope.__exit__', '_catalog_snapshot', '_catalog_bootstrap', '_clone_policy_event', '_ticker_clone_selection', '_start_original_futures_startup_clones', 'finish_original_futures_startup_market', '_seal_original_market_clones', '_native_catalogue_receiver_join', '_link_original_futures_catalog', '_nested_code', 'original_futures_screener_gather_limit', 'original_futures_pool_submit', '_invoke_original_futures_pool_task', 'original_futures_indicator_scan_deadline', 'consume_original_futures_pool_result', 'begin_original_futures_indicator_math', 'finish_original_futures_indicator_math', '_worker_policy_event', '_install_worker_clone_observer', '_policy_numeric', '_parent_rows', '_scan_policy_event', '_install_scan_policy_observer', '_close_scan_policy_observer', 'record_original_futures_screener_tickers', 'record_original_futures_regime', 'link_original_futures_market_features', 'original_futures_ticker_data', 'original_futures_ticker_worker', '_TickerWorkerScope.__init__', '_TickerWorkerScope.__enter__', '_TickerWorkerScope.__exit__', '_ticker_cache_policy_event', 'invoke_original_futures_ticker_cache', '_link_original_futures_spread', '_market_json', '_market_profile', '_market_source_ref', 'validate_original_futures_market_source', 'original_futures_market_profiles_current', '_market_reference_dependencies', '_selected_original_clone_copy_event','_native_identity_encoder_sources','_native_identity_encoder_current',
 '_native_frame_binding','_native_frame_matches','_immutable_code_membership_graph','_cached_code_membership',
 '_diag_new','_diag_start','_diag_finish','_diag_flush','_native_fragment_codec')



# Bounded, in-memory diagnostics only. Failures do not grant or revoke source
# authority and never change the original source/SDK/guard call itself.
def _diag_new(owner,method):
    try:
        root=owner.get('root',owner);service=root['service_ref']();data=service._market_source_data
        ring=data.get('native_trace_costs')
        if type(ring)is not deque or ring.maxlen!=64 or type(method)is not str or method not in _NATIVE_ENTRY_METHODS:
            return None
        value=dict(kind='DIAGNOSTIC_ONLY',method=method,errors=0,authority=False,native_acceptance=False,
            finished=False,active_phase=None,phases={name:[0,0] for name in (
            'pre_group','pre_heads','own_guard','native_guard','trace_event','post_group','post_heads','descriptor')})
        # Keep an explicitly incomplete primitive snapshot while a worker runs;
        # a timeout may return the test before its original __exit__ completes.
        ring.append(value)
        return value
    except Exception:return None


def _diag_start(value,phase):
    try:
        if type(value)is not dict:return None
        if phase not in value['phases']:return None
        value['active_phase']=phase
        return _MONOTONIC_NS()
    except Exception:
        try:value['active_phase']=None;value['errors']=min(value['errors']+1,1000000)
        except Exception:pass
        return None


def _diag_finish(value,phase,start):
    try:
        if type(value)is not dict or type(start)is not int:return
        row=value['phases'][phase];delta=_MONOTONIC_NS()-start
        if type(row)is not list or len(row)!=2 or type(delta)is not int or not 0<=delta<=10**15:
            raise ValueError('diagnostic timing unavailable')
        row[0]=min(row[0]+1,1000000);row[1]=min(row[1]+delta,10**18)
        value['active_phase']=None
    except Exception:
        try:value['active_phase']=None;value['errors']=min(value['errors']+1,1000000)
        except Exception:pass


def _diag_flush(value):
    try:
        if type(value)is dict:value['active_phase']=None;value['finished']=True
    except Exception:pass


def _market_group(compiled=None,phase=None):
    # A fresh local compiler map for this PRE/POST, discarded afterwards.
    from trading.native_training_qualification import _origin
    functions={};profiles={};compiled={}if compiled is None else compiled
    if phase is not None:
        from trading.original_futures_phase_snapshot import resolve_phase
        _origin=lambda module,name,compiled=None:resolve_phase(phase,module,name)
    for name in _OWN_HEADS:
        function,binding=_origin(__name__,name,compiled=compiled)
        if '.'not in name and globals().get(name)is not function:
            raise ValueError('original native market own helper alias changed')
        if '.'in name:
            cls=globals().get(name.split('.')[0])
            if(type(cls)is not type or cls.__bases__!=(object,)
                    or vars(cls).get(name.split('.')[1])is not function
                    or cls.__new__ is not object.__new__ or cls.__getattribute__ is not object.__getattribute__):
                raise ValueError('original native market manager descriptor changed')
        functions[name]=_loaded_row(function,binding)
        profiles[name]=dict(module=__name__,qualname=name,manifest_sha256=binding.sha256)
    for key,module,name in(('persistence.canonical','trading.original_persistence_receipts','canonical'),
            ('persistence.digest','trading.original_persistence_receipts','digest'),
            ('runtime.sample','trading.original_futures_runtime_capture','_sample'),
            ('runtime.interval','trading.original_futures_runtime_capture','_interval'),
            ('runtime.leaf','trading.original_futures_runtime_capture','_leaf'),
            ('native.receiver','trading.original_futures_public_capture','_source_receiver'),
            ('native.transport','trading.original_futures_public_capture','_market_source_transport')):
        function,binding=_origin(module,name,compiled=compiled)
        functions[key]=_loaded_row(function,binding)
        profiles[key]=dict(module=module,qualname=name,manifest_sha256=binding.sha256)
    if canonical is not functions['persistence.canonical'][0]or digest is not functions['persistence.digest'][0]:
        raise ValueError('original market canonical/digest aliases changed')
    if _native_leaf is not functions['runtime.leaf'][0]:raise ValueError('original numeric projection alias changed')
    for actual,expected,module,name in((time.monotonic_ns,_MONOTONIC_NS,'time','monotonic_ns'),
            (sys.getprofile,_GETPROFILE,'sys','getprofile'),(sys.setprofile,_SETPROFILE,'sys','setprofile'),
            (sys.getsizeof,_CODE_GETSIZEOF,'sys','getsizeof'),
            (builtins.id,_CODE_ID,'builtins','id'),
            (threading.get_ident,_GETIDENT,'_thread','get_ident'),(os.getpid,_GETPID,'nt','getpid')):
        if actual is not expected or type(expected)is not BuiltinFunctionType or expected.__name__!=name:
            raise ValueError('original platform pointer changed')
    if (_MAX_ROWS!=8192 or _MAX_CALL_BYTES!=2097152 or _MAX_FRAMES!=128
            or _NATIVE_PATHS!=frozenset(('/fapi/v1/exchangeInfo','/fapi/v1/ticker/24hr',
                '/fapi/v1/klines','/fapi/v1/depth','/fapi/v1/time','/fapi/v1/ticker/bookTicker'))):
        raise ValueError('original market source limits/routes changed')
    return functions,profiles


class _MarketPostDeadlineExpired(TimeoutError):
    """The original SDK returned, but market qualification ran out of time."""


def _market_post(state):
    from trading.original_futures_phase_snapshot import begin_phase, direct_market_roles, end_phase, abort_phase, participant_phase
    compiled={};diagnostic=state.get('diagnostic');native=state['native']
    deadline = state.get('post_deadline')
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    roles = direct_market_roles(native['exchange'],participants=True)
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    phase=begin_phase('POST',roles)
    try:
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        participant_phase(phase)
        try:tick=_diag_start(diagnostic,'post_group')
        except Exception:tick=None
        try:functions,profiles=state['functions']['_market_group'][0](compiled=compiled,phase=phase)
        finally:
            try:_diag_finish(diagnostic,'post_group',tick)
            except Exception:pass
        if profiles!=state['helper_profiles']or any(functions[k][0]is not state['functions'][k][0]for k in functions):
            raise ValueError('original market source helper POST changed')
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        try:tick=_diag_start(diagnostic,'post_heads')
        except Exception:tick=None
        try:
            current = functions['_native_market_heads'][0](
                native['exchange'], compiled, functions, phase=phase, participants=True,
                heads_deadline=deadline)
        finally:
            try:_diag_finish(diagnostic,'post_heads',tick)
            except Exception:pass
        if deadline is not None and (current is None or time.monotonic() >= deadline):
            raise _MarketPostDeadlineExpired
        headers = native['transport_headers']
        if (headers['copies'] or headers['requests'] or headers['active'] or headers['calls'] != headers['returns']
                or headers['response_builds'] or headers['responses'] or headers['response_active']
                or any(calls != returns for calls, returns in headers['response_counts'].values())
                or headers['response_build_returns'] != headers['response_complete']
                or headers['response_send_returns'] != headers['response_complete']
                or headers['complete'] != headers['response_complete']
                or headers['consumers'] or headers['consumer_complete'] != headers['response_complete']
                or headers['raw_cleanup'] or headers['raw_cleanup_complete'] != headers['consumer_complete']
                or headers['market_sorts']
                or headers['response_counts']['encoding'][1] != headers['response_complete']
                or headers['response_counts']['redirect'][1] != headers['response_complete']
                or not functions['_transport_header_current'][0](headers,current['transport_headers'])):
            raise ValueError('original transport header PRE/POST or occurrence join changed')
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        decoder_post,_=functions['_decoder_heads'][0](current,functions,profiles)
        if(decoder_post['profiles']!=state['decoder_call']['decoder_heads']['profiles']
                or any(decoder_post['functions'][key][0]is not row[0]for key,row in state['decoder_call']['decoder_heads']['functions'].items())):
            raise ValueError('original decoder bootstrap POST changed')
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        state['participant_policy']=functions['_participant_qualify'][0](
            state,phase,post_header=current['header_mapping'],post_debug=current['disabled_debug'],
            post_cookie=current['cookie_clear'],post_requests=current['requests_mapping'],
            post_transport=current['transport_debug'],post_urllib=current['urllib'])
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        state['post_phase']=end_phase(phase);phase=None
    finally:
        if phase is not None:
            primary=sys.exc_info()[1]
            try:abort_phase(phase)
            except BaseException as cleanup:
                if primary is None or isinstance(primary,Exception)and not isinstance(cleanup,Exception):raise
                try:BaseException.add_note(primary,'original phase cleanup: '+type(cleanup).__name__)
                except BaseException:pass
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    if (current['receiver']is not native['receiver']or current['local']is not native['local']
            or current['generation']!=native['generation']or current['profiles']!=native['profiles']
            or any(current['functions'][k][0]is not native['functions'][k][0]for k in current['functions'])
            or current['transport']['profiles']!=native['transport']['profiles']
            or current['transport']['targets']!=native['transport']['targets']):
        raise ValueError('original native market receiver/TLS/source/transport POST changed')
    heads=state['decoder_call']['decoder_heads']
    state['decoder_call']['decoder_post']=heads['functions']['snapshot'][0](native['receiver'],heads)
    dispatch=heads['functions']['dispatch'][0]()
    if (dispatch['decode_code_sha256']!=heads['dispatch']['decode_code_sha256']
            or any(dispatch['functions'][k][0]is not heads['functions'][k][0]
                for k in('ctor','decode_value','raw_decode'))):
        raise ValueError('original market decoder POST source changed')
    return True


def _native_trace_descriptor(state):
    f=state['functions'];rows=f['_trace_result_members'][0](state,state.get('result'))
    if state['native_starts']!=1 or state['native_returns']!=1:
        state['reasons'].add('one_original_native_market_return_unavailable')
    if not rows:state['reasons'].add('actual_native_raw_parser_aggregate_join_unavailable')
    decoder=state['decoder_call'];policy=decoder['decoder_heads']['functions']['policy'][0](decoder)
    mode=decoder['decoder_heads']['functions']['mode'][0](policy)
    if mode=='unknown':state['reasons'].add('native_market_original_decoder_unknown')
    receiver_join=state['method']=='load_markets'or f['_native_catalogue_receiver_join'][0](
        state['owner'],state['native']['receiver'])
    if not receiver_join:state['reasons'].add('native_market_catalogue_receiver_unproven')
    return dict(kind='original_futures_native_market_call_v3',participants=state['participant_policy'],method=state['method'],
        arguments=state.get('arguments',{}),interval=state['interval'],
        original_native_starts=state['native_starts'],original_native_returns=state['native_returns'],
        public_documents=state['documents'],raw_parser_rows=rows,native_json_decoding=policy,
        source_profiles=state['helper_profiles'],native_profiles=state['native']['profiles'],
        transport_profiles=state['native']['transport']['profiles'],
        reason_codes=sorted(state['reasons']),native_result_object_join=bool(rows),
        receiver_catalogue_source_join=bool(receiver_join),
        classcell_dispatch=dict(closed_role='ccxt.binance.binance.safe_market',
            class_cell_mro_guard_current=state['native']['functions']['safe_market'][3].matches(
                state['native']['functions']['safe_market'][0]),
            builtin_super_pointer_current=(builtins.super is _SUPER and
                state['native']['functions']['safe_market'][2].get('super',_SUPER)is _SUPER),
            actual_child_calls=state['safe_market_calls'],actual_super_calls=state['safe_market_super_calls'],
            super_target='ccxt.base.exchange.Exchange.safe_market'),
        original_catalogue_set_return_join=state['method']=='load_markets'and state['catalog_set']is not None and state['catalog_set'][1]is state['result'],
        wire_JSON_types_verified=False,wire_timestamp_representation_verified=False,
        physical_HTTP_hops_verified=False,source_authority_verified=False)


class _NativeTrace:
    def __init__(self,owner,exchange,method):
        self.owner=owner;self.exchange=exchange;self.method=method
        self.state=None;self.facts=None;self.result=None;self.diagnostic=None;self.phase_pair=None
        self.scan_dispatch_veto = None
        self.pre_dispatch_aborted = False
        self.entry_ticker_pre_deadline = None
        self.regime_pre_deadline = None
        self.regime_post_deadline = None
        self.screener_scan_deadline = None
        self.spread_book_pre_deadline = None
        self.spread_book_post_deadline = None
        self.spread_book_bound = None
        self.ohlcv_scan_deadline = None
        self.ohlcv_post_aborted = False

    def __enter__(self):
        owner=self.owner
        if owner is None or not owner.get('active')or owner.get('closed'):return self
        if (owner['pid'],owner['thread'])!=(os.getpid(),threading.get_ident()):
            raise ValueError('actual original native market call actor required')
        try:self.diagnostic=_diag_new(owner,self.method)
        except Exception:self.diagnostic=None
        from trading.original_futures_phase_snapshot import begin_phase, direct_market_roles, end_phase, abort_phase, participant_phase
        compiled={};phase=None
        deadline = self.ohlcv_scan_deadline
        if deadline is None:
            deadline = self.regime_pre_deadline
        if deadline is None:
            deadline = self.screener_scan_deadline
        if deadline is None:
            deadline = self.entry_ticker_pre_deadline
        try:
            if deadline is not None and time.monotonic() >= deadline:
                self.pre_dispatch_aborted = True
                return self
            roles = direct_market_roles(self.exchange,participants=True)
            if deadline is not None and time.monotonic() >= deadline:
                self.pre_dispatch_aborted = True
                return self
            phase=begin_phase('PRE',roles)
            if deadline is not None and time.monotonic() >= deadline:
                self.pre_dispatch_aborted = True
                return self
            participant_phase(phase)
            try:tick=_diag_start(self.diagnostic,'pre_group')
            except Exception:tick=None
            try:functions,profiles=_market_group(compiled=compiled,phase=phase)
            finally:
                try:_diag_finish(self.diagnostic,'pre_group',tick)
                except Exception:pass
            book_deadline = self.spread_book_pre_deadline
            if book_deadline is not None and time.monotonic() >= book_deadline:
                bound = self.spread_book_bound
                if type(bound) is MethodType:
                    try:
                        receiver = functions['native.receiver'][0](self.exchange)[0]
                        if (bound.__self__ is receiver
                                and inspect.getattr_static(receiver, 'id', None) == 'binanceusdm'
                                and inspect.getattr_static(receiver, 'fetch_order_book', None) is bound.__func__):
                            from trading.native_training_qualification import _origin
                            original, _ = _origin('ccxt.binance', 'binance.fetch_order_book', compiled=compiled)
                            self.pre_dispatch_aborted = bound.__func__ is original
                    except Exception:
                        # Let normal PRE report the original alias or source failure.
                        pass
            if self.pre_dispatch_aborted or (deadline is not None and time.monotonic() >= deadline):
                self.pre_dispatch_aborted = True
                return self
            try:tick=_diag_start(self.diagnostic,'pre_heads')
            except Exception:tick=None
            try:
                ticker_trace=self if self.method=='fetch_ticker' and 'dispatch_expired' in owner else None
                native=functions['_native_market_heads'][0](self.exchange,compiled,functions,
                    phase=phase,participants=True,ticker_trace=ticker_trace,heads_deadline=deadline)
            finally:
                try:_diag_finish(self.diagnostic,'pre_heads',tick)
                except Exception:pass
            if deadline is not None and time.monotonic() >= deadline:
                self.pre_dispatch_aborted = True
                return self
            if native is None:
                if deadline is not None:
                    self.pre_dispatch_aborted = True
                    return self
                if ticker_trace is not self:
                    raise ValueError('unexpected empty native market PRE')
                owner['pre_dispatch_aborted']=True
                self.pre_dispatch_aborted=True
                return self
            pre_phase=end_phase(phase);phase=None
            if deadline is not None and time.monotonic() >= deadline:
                self.pre_dispatch_aborted = True
                return self
        finally:
            if phase is not None:
                primary=sys.exc_info()[1]
                try:abort_phase(phase)
                except BaseException as cleanup:
                    if primary is None or isinstance(primary,Exception)and not isinstance(cleanup,Exception):raise
                    try:BaseException.add_note(primary,'original phase cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
        if self.method not in _NATIVE_ENTRY_METHODS:raise ValueError('closed original market native method')
        heads,tags=functions['_decoder_heads'][0](native,functions,profiles)
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        decoder=dict(decoder_heads=heads,decoder_pre=heads['functions']['snapshot'][0](native['receiver'],heads),
            decoder_post=None,decoder_invalid=False,decoder_frames={},loads_frames={},dispatch_frames={},
            decoder_records=[],raw_frames={},raw_responses=[],receiver_id=id(native['receiver']))
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        start=time.monotonic_ns();before=functions['runtime.sample'][0]()
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        codes={row[1]:name for name,row in native['functions'].items()}
        proof=functions['_immutable_code_membership_graph']
        if(proof[0].__code__ is not proof[1]or proof[0].__globals__ is not proof[2]
                or proof[2].get('_immutable_code_membership_graph')is not proof[0]
                or proof[0].__defaults__ is not None or proof[0].__kwdefaults__ is not None
                or proof[0].__closure__ is not None or CodeType is not type(proof[1])
                or sys.getsizeof is not _CODE_GETSIZEOF):
            raise ValueError('original native code-map graph proof source changed')
        # Source qualification excludes line tables; prove all final keys with
        # the existing bounded proof. Failure preserves original lookups.
        immutable=proof[0]((tuple(codes),tuple(tags)),2097152,20000,64)is not None
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        native_ids={id(code):(code,role)for code,role in codes.items()}if immutable else{}
        decoder_ids={id(code):(code,tag)for code,tag in tags.items()}if immutable else{}
        state=dict(owner=owner,native=native,functions=functions,helper_profiles=profiles,method=self.method,
            codes=codes,native_code_ids=native_ids,decoder_code_ids=decoder_ids,
            decoder_call=decoder,decoder_tags=tags,active=False,thread=threading.get_ident(),
            native_starts=0,native_returns=0,fetch_frames={},documents=[],members={},parsed=[],
            safe_market_calls=0,safe_market_super_calls=0,
            catalog_set=None,catalog_merges={},ticker_merges={},ticker_aggregates={},ticker_aggregate_return=None,
            bytes=0,reasons=set(),start=start,before=before,
            interval=None,previous=sys.getprofile(),observer=None,result=None,diagnostic=self.diagnostic,pre_phase=pre_phase)
        plan_head=functions['_own_market_check_plan'];own_plan=None
        if(plan_head[0].__code__ is plan_head[1]and plan_head[0].__globals__ is plan_head[2]
                and plan_head[2].get('_own_market_check_plan')is plan_head[0]
                and plan_head[0].__defaults__ is None and plan_head[0].__kwdefaults__ is None
                and plan_head[0].__closure__ is None):
            own_plan=plan_head[0](functions)
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        state['participants']=functions['_participant_begin'][0](native,heads,functions)
        if deadline is not None and time.monotonic() >= deadline:
            self.pre_dispatch_aborted = True
            return self
        state['participants']['bootstrap_profiles']['source']=profiles
        participant_type=type;participant_function_type=FunctionType
        callback_error_types=((AssertionError,'AssertionError'),(AttributeError,'AttributeError'),
            (IndexError,'IndexError'),(KeyError,'KeyError'),(MemoryError,'MemoryError'),
            (NameError,'NameError'),(OverflowError,'OverflowError'),(RecursionError,'RecursionError'),
            (RuntimeError,'RuntimeError'),(StopIteration,'StopIteration'),(TypeError,'TypeError'),(ValueError,'ValueError'))
        callback_traceback_get=BaseException.__dict__['__traceback__'].__get__
        callback_dict=_OWN_PLAN_DICT;callback_str=_OWN_PLAN_STR;callback_tuple=_OWN_PLAN_TUPLE
        callback_len=_OWN_PLAN_LEN;callback_range=range;callback_any=any;callback_exception=Exception
        previous=state['previous'];self.state=state
        if previous is not None and not callable(previous):
            state['reasons'].add('foreign_native_profiler_unavailable');return self
        # Keep this exact dynamically-created callback and its own held source
        # bodies. Never compile/read sources, issue RPCs or mutate runtime input.
        def observe(frame,event,arg):
            if previous is not None:previous(frame,event,arg)
            if not state.get('active')or event not in('call','return'):return
            if _GETIDENT()!=state['thread']:return
            code=frame.f_code;saved=state['native_code_ids'].get(id(code))
            role=saved[1]if saved is not None and saved[0]is code else state['codes'].get(code)
            saved=state['decoder_code_ids'].get(id(code))
            decoder=(saved is not None and saved[0]is code)or code in state['decoder_tags']
            parent=frame.f_back
            # Ignore unrelated Requests/stdlib internals. A new/unrecognized
            # callee directly under a saved SDK head is checked fully, so a
            # transient changed-code/alias helper cannot hide from this filter.
            direct=False
            if event=='call'and parent is not None:
                parent_code=parent.f_code;known=state['native_code_ids'].get(id(parent_code))
                decoded=state['decoder_code_ids'].get(id(parent_code))
                direct=((known is not None and known[0]is parent_code)
                    or(decoded is not None and decoded[0]is parent_code)
                    or parent_code in state['codes']or parent_code in state['decoder_tags'])
            participant_known=id(code)in state['participants']['by_code']
            if parent is not None:
                direct=direct or id(parent.f_code)in state['participants']['by_code']
            transport=state['native']['transport_debug']
            transport_parent_known=any(code is item['code']for item in transport['parent_data']['rows'].values())
            transport_headers=state['native']['transport_headers']
            transport_header_known=id(code) in transport_headers['by_code'] or id(code) in transport_headers['consumer_by_code']
            if (role is None and not decoder and not direct and not participant_known
                    and not transport_parent_known and not transport_header_known):return
            try:
                bootstrap_head=state['functions']['_participant_bootstrap_current']
                helper=bootstrap_head[0]
                if(participant_type(helper)is not participant_function_type or helper.__code__ is not bootstrap_head[1]
                        or helper.__globals__ is not bootstrap_head[2]
                        or helper.__defaults__ is not None or helper.__kwdefaults__ is not None
                        or helper.__closure__ is not None or not helper(state)):
                    state['reasons'].add('participant_bootstrap_dispatch_changed');return
                diagnostic=state.get('diagnostic')
                try:tick=_diag_start(diagnostic,'own_guard')
                except Exception:tick=None
                try:own_current=state['functions']['_own_market_current'][0](state['functions'],own_plan)
                finally:
                    try:_diag_finish(diagnostic,'own_guard',tick)
                    except Exception:pass
                if not own_current:
                    state['reasons'].add('market_helper_actual_body_changed');return
                try:tick=_diag_start(diagnostic,'native_guard')
                except Exception:tick=None
                try:
                    current=(state['functions']['_native_market_current'][0](state['native'],state['functions'])
                        if role is None or role==state['method'] else
                        state['functions']['_native_market_frame_current'][0](state['native'],role))
                finally:
                    try:_diag_finish(diagnostic,'native_guard',tick)
                    except Exception:pass
                if not current:
                    state['reasons'].add('market_actual_alias_changed');return
                try:tick=_diag_start(diagnostic,'trace_event')
                except Exception:tick=None
                try:
                    state['functions']['_participant_event'][0](state,frame,event,arg)
                    state['functions']['_trace_event'][0](state,frame,event,arg)
                finally:
                    try:_diag_finish(diagnostic,'trace_event',tick)
                    except Exception:pass
            except Exception as error:
                state['reasons'].add('native_market_callback_unavailable')
                try:
                    note_owner=state['owner']
                    if 'native_callback_first_error'not in note_owner:
                        # One private primitive record only; never change capture
                        # validity, invoke exception getters or retain its frames.
                        note_owner['native_callback_first_error']=None
                        note={'kind':'original_futures_native_callback_error_v1','diagnostic_only':True,
                            'exception_class':'OTHER','profile_frame':None,'profile_parent_frame':None,'profile_ancestor_frames':[],
                            'traceback':[],'truncated':False,
                            'metadata_complete':False,'source_authority_verified':False,'native_acceptance':False}
                        note_owner['native_callback_first_error']=note
                        locations=[];known=[];cursor=None;observed_frame=None;profile_parent=None;profile_ancestor=None
                        try:
                            for cls,name in callback_error_types:
                                if participant_type(error)is cls:note['exception_class']=name;break
                            # Labels come only from held original/DATA Code+Globals;
                            # no f_locals, global payload values or exception text.
                            # Unmatched native __name__/Code names stay unbound.
                            examined_roles=0
                            for table,profiles in((state['functions'],state['helper_profiles']),
                                    (state['native']['functions'],state['native']['profiles'])):
                                for key,row in table.items():
                                    if examined_roles>=1024:break
                                    examined_roles+=1
                                    profile=profiles.get(key);module=None if participant_type(profile)is not callback_dict else profile.get('module')
                                    if participant_type(module)is callback_str and 0<callback_len(module)<=128:
                                        known.append((row[1],row[2],module))
                            for row in state['native']['identity']['heads'].values():
                                if examined_roles>=1024:break
                                examined_roles+=1
                                known.append((row[1],row[2],'trading.loaded_code_identity'))
                            for row in state['participants']['rows'].values():
                                if examined_roles>=1024:break
                                examined_roles+=1
                                snapshot=row['snapshot'];module=None
                                if participant_type(snapshot)is callback_dict:
                                    label=snapshot.get('role')
                                    if participant_type(label)is callback_dict:module=label.get('module')
                                    elif participant_type(label)is callback_tuple and callback_len(label)==2:module=label[0]
                                if row.get('urllib'):module='urllib.parse'
                                if participant_type(module)is callback_str and 0<callback_len(module)<=128:
                                    known.append((row['code'],row['namespace'],module))
                            factory=state['functions']['_NativeTrace.__enter__']
                            if callback_any(item is observe.__code__ for item in factory[1].co_consts)and callback_len(known)<1024:
                                known.append((observe.__code__,observe.__globals__,'trading.original_futures_market_capture'))
                            locations.append((frame,frame.f_lineno,event))
                            profile_parent=frame.f_back
                            if profile_parent is not None:
                                locations.append((profile_parent,profile_parent.f_lineno,'parent'))
                            profile_ancestor=profile_parent
                            for _ in callback_range(2):
                                profile_ancestor=None if profile_ancestor is None else profile_ancestor.f_back
                                if profile_ancestor is None:break
                                locations.append((profile_ancestor,profile_ancestor.f_lineno,'ancestor'))
                            cursor=callback_traceback_get(error,participant_type(error))
                            for _ in callback_range(8):
                                if cursor is None:break
                                locations.append((cursor.tb_frame,cursor.tb_lineno,'traceback'));cursor=cursor.tb_next
                            note['truncated']=cursor is not None
                            for observed_frame,line,location_event in locations:
                                actual_code=observed_frame.f_code;module='OTHER';qualname='OTHER';bound=False
                                # Unbound native names remain diagnostic DATA,
                                # never Source qualification. Base dict iteration
                                # avoids hashing/comparing a foreign globals key.
                                raw_namespace=observed_frame.f_globals;examined=0
                                if participant_type(raw_namespace)is callback_dict:
                                    for meta_key,meta_value in callback_dict.items(raw_namespace):
                                        if examined>=4096:break
                                        examined+=1
                                        if participant_type(meta_key)is callback_str and meta_key=='__name__':
                                            if participant_type(meta_value)is callback_str and 0<callback_len(meta_value)<=128:
                                                module=meta_value
                                            break
                                if participant_type(actual_code.co_qualname)is callback_str and 0<callback_len(actual_code.co_qualname)<=256:
                                    qualname=actual_code.co_qualname
                                for saved_code,namespace,saved_module in known:
                                    if actual_code is saved_code and observed_frame.f_globals is namespace:
                                        if participant_type(actual_code.co_qualname)is callback_str and 0<callback_len(actual_code.co_qualname)<=256:
                                            module=saved_module;qualname=actual_code.co_qualname;bound=True
                                        break
                                coordinate={'module':module,'qualname':qualname,'line':line,
                                    'source_bound':bound,'qualification':'held_role_coordinates'if bound else'unqualified_DATA'}
                                if location_event=='traceback':note['traceback'].append(coordinate)
                                elif location_event=='parent':note['profile_parent_frame']=coordinate
                                elif location_event=='ancestor':note['profile_ancestor_frames'].append(coordinate)
                                else:coordinate['event']=location_event;note['profile_frame']=coordinate
                            note['metadata_complete']=True
                        except callback_exception:
                            # Observation failure must not replace the existing
                            # product exception/loss or repeatedly inspect it.
                            pass
                        finally:
                            cursor=None;observed_frame=None;profile_parent=None;profile_ancestor=None;raw_namespace=None;locations.clear();known.clear()
                except callback_exception:pass
        state['observer']=observe
        try:sys.setprofile(observe);state['active']=True
        except BaseException as primary:
            state['active']=False
            try:
                if sys.getprofile()is observe:sys.setprofile(previous)
            except BaseException as cleanup:
                try:BaseException.add_note(primary,'original market profiler setup cleanup: '+type(cleanup).__name__)
                except BaseException:pass
            self.state=None;state.clear();raise
        return self
    def __exit__(self,kind,primary,tb):
        state=self.state
        dispatch_veto = self.scan_dispatch_veto
        ohlcv_deadline = self.ohlcv_scan_deadline
        screener_deadline = self.screener_scan_deadline
        ticker_deadline = self.entry_ticker_pre_deadline
        book_deadline = self.spread_book_pre_deadline
        if book_deadline is not None and self.spread_book_post_deadline is not None:
            book_deadline = min(book_deadline, self.spread_book_post_deadline)
        deadline = screener_deadline if screener_deadline is not None else book_deadline
        if deadline is None:
            deadline = ticker_deadline
        if deadline is None and primary is None:
            deadline = ohlcv_deadline if ohlcv_deadline is not None else self.regime_post_deadline
        self.ohlcv_scan_deadline = None
        self.entry_ticker_pre_deadline = None
        self.scan_dispatch_veto = None
        self.regime_post_deadline = None
        self.screener_scan_deadline = None
        self.spread_book_pre_deadline = None
        self.spread_book_post_deadline = None
        self.spread_book_bound = None
        if state is None:
            if self.pre_dispatch_aborted:
                try:
                    if primary is not None and primary is dispatch_veto:
                        from trading.market_filters import MarketRegimeDeadlineExpired
                        if type(primary) is MarketRegimeDeadlineExpired:
                            self.owner['losses'].add('original_market_regime_scan_deadline_before_dispatch')
                        elif self.method == 'fetch_order_book' and type(primary) is OriginalFuturesSpreadBookDeadlineExpired:
                            self.owner['losses'].add('original_spread_book_scan_deadline_before_dispatch')
                        elif self.method == 'fetch_ohlcv' and type(primary) is OriginalFuturesOhlcvDeadlineExpired:
                            self.owner['losses'].add('original_ohlcv_scan_deadline_before_dispatch')
                        elif self.method == 'fetch_tickers' and type(primary) is TimeoutError:
                            self.owner['losses'].add('original_ticker_scan_deadline_before_dispatch')
                        else:
                            self.owner['losses'].add('original_entry_ticker_deadline_before_dispatch')
                    else:
                        self.owner['losses'].add('original_native_market_call_escaped')
                finally:
                    try:_diag_flush(self.diagnostic)
                    except Exception:pass
                    self.diagnostic=None
            return False
        state['active']=False;interruption=None
        try:
            if sys.getprofile()is state['observer']:
                try:sys.setprofile(state['previous'])
                except BaseException as error:
                    state['reasons'].add('native_market_profiler_cleanup_unavailable')
                    if primary is None and not isinstance(error,Exception):interruption=error
            elif state['observer']is not None:state['reasons'].add('native_market_profiler_owner_changed')
            if (primary is not None and primary is dispatch_veto
                    and (self.method in ('fetch_ohlcv', 'fetch_tickers', 'fetch_ticker')
                         or (self.method == 'fetch_order_book'
                             and type(primary) is OriginalFuturesSpreadBookDeadlineExpired))
                    and state['native_starts'] == 0 and state['native_returns'] == 0):
                from trading.market_filters import MarketRegimeDeadlineExpired
                if self.method == 'fetch_order_book':
                    loss = 'original_spread_book_scan_deadline_before_dispatch'
                elif type(primary) is MarketRegimeDeadlineExpired:
                    loss = 'original_market_regime_scan_deadline_before_dispatch'
                elif self.method == 'fetch_ticker':
                    loss = 'original_entry_ticker_deadline_before_dispatch'
                else:
                    source = 'ohlcv' if self.method == 'fetch_ohlcv' else 'ticker'
                    loss = f'original_{source}_scan_deadline_before_dispatch'
                state['owner']['losses'].add(loss)
            else:
                if primary is not None:state['reasons'].add('original_native_market_call_escaped')
                try:
                    if deadline is not None:
                        state['post_deadline'] = deadline
                        if time.monotonic() >= deadline:
                            raise _MarketPostDeadlineExpired
                    from trading.native_training_qualification import OriginalQuoteSourceDeadlineExpired, original_quote_source_deadline
                    try:
                        with original_quote_source_deadline(deadline):
                            state['functions']['_market_post'][0](state)
                    except OriginalQuoteSourceDeadlineExpired as error:
                        if deadline is None:
                            raise
                        expired = _MarketPostDeadlineExpired()
                        for note in getattr(error, '__notes__', ()):
                            expired.add_note(note)
                        raise expired from error
                    if deadline is not None and time.monotonic() >= deadline:
                        raise _MarketPostDeadlineExpired
                    with original_quote_source_deadline(deadline):
                        clock_after=state['functions']['runtime.sample'][0]()
                    if deadline is not None and time.monotonic() >= deadline:
                        raise _MarketPostDeadlineExpired
                    state['interval']=dict(monotonic_before_ns=state['start'],monotonic_after_ns=time.monotonic_ns(),
                        clock_before=state['before'],clock_after=clock_after)
                    self.result=state['result']
                    try:tick=_diag_start(self.diagnostic,'descriptor')
                    except Exception:tick=None
                    try:
                        from trading.original_futures_phase_snapshot import seal_pair
                        with original_quote_source_deadline(deadline):
                            if deadline is not None and time.monotonic() >= deadline:
                                raise _MarketPostDeadlineExpired
                            self.facts=state['functions']['_native_trace_descriptor'][0](state)
                            if deadline is not None and time.monotonic() >= deadline:
                                raise _MarketPostDeadlineExpired
                            pair=seal_pair(state['pre_phase'],state['post_phase'],self.facts)
                        if deadline is not None and time.monotonic() >= deadline:
                            raise _MarketPostDeadlineExpired
                        self.phase_pair=pair
                    except TimeoutError as error:
                        if (not isinstance(error,_MarketPostDeadlineExpired)
                                and deadline is not None and time.monotonic() >= deadline):
                            raise _MarketPostDeadlineExpired from error
                        raise
                    finally:
                        try:_diag_finish(self.diagnostic,'descriptor',tick)
                        except Exception:pass
                except _MarketPostDeadlineExpired as expired:
                    self.facts=None;self.phase_pair=None
                    if screener_deadline is not None:
                        _ordinary_loss(state['owner'], 'original_screener_ticker_scan_deadline_during_post')
                    elif book_deadline is not None:
                        state['owner']['losses'].add('original_spread_book_scan_deadline_during_post')
                    elif ticker_deadline is not None:
                        # The cache worker owns the raw SDK result or exception.
                        state['owner']['losses'].add('original_entry_ticker_deadline_during_post')
                    elif ohlcv_deadline is not None and deadline is ohlcv_deadline:
                        self.ohlcv_post_aborted = True
                        state['owner']['losses'].add('original_ohlcv_scan_deadline_during_post')
                    else:
                        state['owner']['losses'].add('original_market_regime_scan_deadline_during_post')
                    if (screener_deadline is None and ticker_deadline is None and not self.ohlcv_post_aborted
                            and interruption is None and primary is None):
                        if book_deadline is not None:
                            interruption = OriginalFuturesSpreadBookDeadlineExpired(
                                'spread order book deadline expired during POST')
                        else:
                            from trading.market_filters import MarketRegimeDeadlineExpired
                            interruption = MarketRegimeDeadlineExpired('market regime scan deadline expired during POST')
                        if getattr(expired, '__notes__', None):
                            for note in expired.__notes__:
                                interruption.add_note(note)
                except Exception:
                    self.facts=None;self.phase_pair=None
                    state['owner']['losses'].add('native_market_post_or_projection_unavailable')
                except BaseException as error:
                    if primary is None and interruption is None:interruption=error
                    else:
                        target=primary if primary is not None else interruption
                        try:BaseException.add_note(target,'original market post: '+type(error).__name__)
                        except BaseException:pass
        finally:
            # A denied restoration leaves an inert callback holding only an
            # empty DATA dictionary and its previous delegate, never host/SDK.
            if state['reasons']:state['owner']['local_losses'].update(state['reasons'])
            try:_diag_flush(self.diagnostic)
            except Exception:pass
            self.diagnostic=None
            ledger=state.get('participants')
            if type(ledger)is dict:
                for item in ledger.get('active',{}).values():item.clear()
                ledger.clear()
            header=state.get('native',{}).get('header_mapping')
            if type(header)is dict:
                for scope in header.get('scopes',{}).values():scope.clear()
                header.get('scopes',{}).clear();header['store_snapshot']=()
            transport_headers=state.get('native',{}).get('transport_headers')
            if type(transport_headers)is dict:
                for scope in transport_headers['requests'].values():scope.clear()
                for key in ('copies','requests','active','response_builds','responses','response_active','consumers','raw_cleanup','market_sorts'):
                    transport_headers[key].clear()
            requests_bank=state.get('native',{}).get('requests_mapping')
            if type(requests_bank)is dict:requests_bank.get('active',{}).clear()
            logging_bank=state.get('native',{}).get('disabled_debug')
            if type(logging_bank)is dict:
                for scope in logging_bank.get('scopes',{}).values():scope.clear()
                logging_bank.get('scopes',{}).clear()
            transport_bank=state.get('native',{}).get('transport_debug')
            if type(transport_bank)is dict:
                for scope in transport_bank.get('scopes',{}).values():scope.clear()
                transport_bank.get('scopes',{}).clear();transport_bank.get('active',{}).clear();transport_bank.get('parents',{}).clear()
            cookie_bank=state.get('native',{}).get('cookie_clear')
            if type(cookie_bank)is dict:cookie_bank.get('scopes',{}).clear()
            state.clear();self.state=None
        if primary is None and interruption is not None:raise interruption
        return False


"""Working continuation of the original FUTURES market capture module."""

from uuid import uuid4

_MARKET_KIND='original_futures_market_source_observation_v1'
_MARKET_RECEIPT='original_futures_market_source_receipt_v1'
_PHASES=frozenset(('catalog','clone','screener_tickers','screener_indicators','regime',
    'entry_ticker','entry_order_book','entry_quality','entry_link','fragment'))
_TICKER_CLONE_BIRTHS=WeakKeyDictionary()


class _TickerCloneBirth(NamedTuple):
    wrapper: object
    thread: object
    local: object
    slot: dict
    generation: int
    bootstrap: object
    source: object
    receiver: object
    markets: dict
    original_copy_input: dict
    role: str
_FALSE=dict(source_authority_verified=False,account_truth_verified=False,
    paid_fee_knownness_verified=False,cash_label_qualified=False,serving_authorized=False)


def _original_head(module,name,compiled=None):
    from trading.native_training_qualification import _origin
    function,binding=_origin(module,name,compiled=compiled)
    return _loaded_row(function,binding)


def _actual_head(frame,row):
    return (_frame_is(frame,row)and row[0].__code__ is row[1]
        and row[0].__globals__ is row[2]and row[3].matches(row[0]))


def _scope_source_roles():
    compiled={};result={}
    for key,module,name in (
        ('service.scan','core.original_futures_capture_service','OriginalFuturesCaptureService.invoke_scan'),
        ('service.host','core.original_futures_capture_service','OriginalFuturesCaptureService._host'),
        ('scan','core.futures_bot_scan','FuturesScanMixin._scan_tick'),
        ('entry','core.futures_bot_scan','FuturesScanMixin._try_open_trade'),
        ('startup','core.futures_bot','FuturesBot._connect_with_retry'),
        ('ticker_get','bot_utils.ticker_cache','TickerCache.get'),
        ('ticker_get_body','bot_utils.ticker_cache','TickerCache._get'),
        ('ticker_submit','bot_utils.ticker_cache','_submit_ticker'),
        ('executor_submit','bot_utils.deadline_executor','submit_before_deadline'),
        ('entry_ticker','core.futures_bot_scan','FuturesScanMixin._entry_ticker'),
        ('ticker_normalize','bot_utils.ticker_cache','_normalize_ticker_price'),
        ('ticker_store','bot_utils.ticker_cache','TickerCache._store'),
        ('ticker_stale','bot_utils.ticker_cache','TickerCache._stale'),
        ('regime','trading.market_filters','get_market_regime'),
        ('market_filter','trading.market_filters','can_buy_now'),
        ('regime_cache','trading.market_filters','_cached_locked'),
        ('regime_exchange_cache','trading.market_filters','_cached_for_exchange'),
        ('screener','trading.screener','get_top_momentum_coins'),
        ('screener_body','trading.screener','_get_top_momentum_coins_impl'),
        ('indicators','trading.screener','_safe_get_indicators'),
        ('screener_clone','trading.screener','_clone_exchange'),
        ('tle_clone','bot_utils.thread_exchange','_build_clone'),
        ('tle_get','bot_utils.thread_exchange','ThreadLocalExchange._get_clone'),
        ('tle_attr','bot_utils.thread_exchange','ThreadLocalExchange.__getattr__'),
        ('quality','trading.entry_quality','score_futures_entry'),
        ('spread','core.futures_bot_scan','FuturesScanMixin._spread_pct_from_ticker'),
        ('signal','core.futures_bot_scan','FuturesScanMixin._assess_entry_signal'),
        ('cache_get','trading.market_filters','_LRUCache.get'),
        ('cache_set','trading.market_filters','_LRUCache.set'),
        ('deepcopy','copy','deepcopy'),
        ('native_set_markets','ccxt.base.exchange','Exchange.set_markets'),
        ('top','bot_utils.circuit_breaker','extract_valid_top_of_book'),
        ('quotes','bot_utils.circuit_breaker','has_valid_spread_quotes'),
        ('regime_closed','trading.market_filters','_closed_daily_bars'),
        ('daily_closed','trading.mechanical_entry_features','closed_daily_bars_at'),
        ('btc_week','trading.mechanical_entry_features','btc_seven_day_change'),
        ('signal_pure','trading.mechanical_entry_signal','assess_futures_entry_signal'),
        ('quality_finite','trading.entry_quality','_finite_float'),
        ('quality_component','trading.entry_quality','_component'),
        ('screener_quality','trading.screener','_apply_quality_filters'),
        ('screener_score','trading.screener','_score_candidates'),
    ):
        result[key]=_original_head(module,name,compiled)
    observer=_original_head('trading.futures_market_observation','active_futures_market_capture',compiled)
    _,_,observer_globals,_=observer
    if (any(observer_globals[name] is not globals()[name] for name in ('_SCAN','_TASK','_TICKER_TASK'))
            or any(result[key][2].get('active_futures_market_capture') is not observer[0]
                   for key in ('scan','entry','entry_ticker','ticker_get_body','regime','market_filter',
                               'screener_body','indicators'))):
        raise ValueError('original FUTURES market observer binding changed')
    result['market_observer']=observer
    return result


def _ancestor(frame,row,*,host=None,limit=96):
    cursor=frame
    for _ in range(limit):
        if cursor is None:return None
        if _frame_is(cursor,row)and(host is None or cursor.f_locals.get('self')is host):return cursor
        cursor=cursor.f_back
    return None


def _scope_actor(root):
    if (type(root)is not dict or root.get('active')is not True
            or(root.get('pid'),root.get('thread'))!=(os.getpid(),threading.get_ident())):
        raise ValueError('live original FUTURES scan actor required')
    service=root['service_ref']();host=root['host_ref']()
    from core.original_futures_capture_service import OriginalFuturesCaptureService
    if type(service)is not OriginalFuturesCaptureService or host is None or service.host is not host:
        raise ValueError('live own original FUTURES service required')
    if service._host.__func__ is not root['roles']['service.host'][0]:
        raise ValueError('original FUTURES service host checker changed')
    service._host()
    if service._exchange is not root['exchange']or service.scope!=root['scope']:
        raise ValueError('original FUTURES market scan scope changed')
    return service,host


def _current_scan(frame=None):
    root=_SCAN.get()
    if root is None:return None
    service,host=_scope_actor(root)
    if frame is not None and _ancestor(frame,root['roles']['scan'],host=host)is None:
        raise ValueError('actual original FUTURES scan caller required')
    return root


def _source_profiles(root):
    profiles=dict(root['helper_profiles'])
    profiles.update({'parent.'+key:dict(module=row[0].__module__,qualname=row[0].__qualname__,
        manifest_sha256=row[3].sha256)for key,row in root['roles'].items()})
    return profiles


def _ordinary_loss(root,code):
    # Predefined reasons only, never exception text/financial operands.
    if len(root['losses'])<32:root['losses'].add(code)
    else:root['losses'].add('original_market_loss_capacity')


def _emit_market_node(root,phase,payload,*,entry=None,symbol=None,direction=None,interval=None,pairs=(),carrier=None,
                      deadline_monotonic=None):
    from trading.native_training_qualification import (
        _ORIGINAL_QUOTE_SOURCE_DEADLINE, original_quote_source_deadline,
    )

    with original_quote_source_deadline(deadline_monotonic):
        deadline_monotonic = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        service,host=_scope_actor(root)
        if phase not in _PHASES:raise ValueError('closed original FUTURES market phase required')
        if len(root['nodes'])>=512:raise ValueError('bounded original FUTURES market node roster')
        from trading.original_futures_runtime_capture import _retain_original_futures_market_observation
        if entry is None:
            context = service._public_anchor_context
        else:
            operation = service._operation
            if operation is None or operation.context.scope != root['scope']:
                raise ValueError('actual own FUTURES entry operation required')
            context = operation.context
        body=dict(schema_version=1,kind=_MARKET_KIND,observation_id=uuid4().hex,
            invocation_id=context.invocation_id,context_request_sha256=context.request_sha256,
            scope=dict(root['scope']),entry_id=entry,symbol=symbol,direction=direction,
            scan_id=root['scan_id'],phase=phase,source_profiles=_source_profiles(root),
            observed_interval=interval or root['functions']['runtime.interval'][0](root['start'],root['before']),
            payload=payload,reason_codes=sorted(root['losses']|root['local_losses']),verification_flags=dict(_FALSE))
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        try:
            token=_retain_original_futures_market_observation(root,body,pairs,carrier)
        except TimeoutError:
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise _MarketPostDeadlineExpired from None
            raise
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        if entry is None:
            options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
            try:
                emission = service.retain_market_producer(token, **options)
            except TimeoutError:
                if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                    raise _MarketPostDeadlineExpired from None
                raise
        else:
            capture = operation.feature_capture
            if len(capture.observations) >= 1024:
                raise ValueError('bounded original Entry observation registry full')
            emission_index = len(operation.receipt_emissions)
            service._on_observation(token)
            if (service._operation is not operation
                    or len(operation.receipt_emissions) != emission_index + 1
                    or len(operation.observations) != emission_index + 1
                    or operation.observations[emission_index] is not token):
                raise ValueError('exact original Entry observation emission required')
            emission = operation.receipt_emissions[emission_index]
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        if emission is None or emission['accepted'] is not True:
            raise ValueError('original FUTURES market observation was not admitted')
        if entry is not None:
            capture.observations.append(token)
            capture.counts['market_sources'] = capture.counts.get('market_sources', 0) + 1
        root['nodes'].append((token,body,emission))
        return token,body


def _native_fragment_codec(module, name):
    if type(module)is not ModuleType or sys.modules.get(module.__name__)is not module:
        raise ValueError('original native fragment module required')
    function=vars(module).get(name)
    if(type(function)is not BuiltinFunctionType or function.__self__ is not module
            or function.__module__!=module.__name__ or function.__name__!=name):
        raise ValueError('original native fragment codec required')
    return function


def _emit_native_node(root,phase,facts,*,entry=None,symbol=None,direction=None,pairs=(),deadline_monotonic=None):
    # Canonical fragments preserve the complete observed source, not a DTO
    # containing only the selected result or a digest with missing operands.
    from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

    deadline = deadline_monotonic
    if phase == 'screener_tickers':
        deadline = root['deadline'] if deadline is None else min(deadline, root['deadline'])
    inherited = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if inherited is not None:
        deadline = inherited if deadline is None else min(deadline, inherited)
    options = {} if deadline is None else {'deadline_monotonic': deadline}
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    encoded=canonical(facts)
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    if len(encoded)<=128*1024:
        return _emit_market_node(root,phase,dict(native=facts,fragments=None),
            entry=entry,symbol=symbol,direction=direction,interval=facts['interval'],pairs=pairs,carrier=facts,
            **options)
    if len(encoded)>_MAX_CALL_BYTES:raise ValueError('bounded original market source document')
    try:
        import binascii
        import zlib
    except ImportError:
        packed=encoded
    else:
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        packed=_native_fragment_codec(zlib,'compress')(encoded,6)
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    compressed=type(packed)is bytes and len(packed)<len(encoded)
    document=packed if compressed else encoded
    chunk_bytes=49152 if compressed else 32768
    pieces=tuple(document[i:i+chunk_bytes]for i in range(0,len(document),chunk_bytes))
    if not 1<=len(pieces)<=64:raise ValueError('bounded original market manifest')
    manifest_id=uuid4().hex;links=[]
    encoding={'encoding':'zlib-base64-v1'} if compressed else {}
    encode_chunk=_native_fragment_codec(binascii,'b2a_base64') if compressed else None
    full_sha256 = sha256(encoded).hexdigest()
    for index,piece in enumerate(pieces):
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        chunk=(dict(zlib_base64=encode_chunk(piece,newline=False).decode('ascii'))
               if compressed else dict(utf8_hex=piece.hex()))
        token,body=_emit_market_node(root,'fragment',dict(manifest_id=manifest_id,
            index=index,count=len(pieces),full_sha256=full_sha256,full_bytes=len(encoded),
            **encoding,**chunk),entry=entry,symbol=symbol,direction=direction,
            interval=facts['interval'],**options)
        links.append(dict(observation_id=body['observation_id'],sha256=digest(body),index=index))
    if deadline is not None and time.monotonic() >= deadline:
        raise _MarketPostDeadlineExpired
    return _emit_market_node(root,phase,dict(native=None,fragments=dict(manifest_id=manifest_id,
        count=len(pieces),full_sha256=full_sha256,full_bytes=len(encoded),parts=links,**encoding)),
        entry=entry,symbol=symbol,direction=direction,interval=facts['interval'],pairs=pairs,carrier=facts,
        **options)


def _node_reference(node, *, deadline_monotonic=None):
    token,body=node[:2]
    from trading.original_futures_runtime_capture import OriginalFuturesFacts, inspect_original_futures_observation
    from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE, original_quote_source_deadline

    with original_quote_source_deadline(deadline_monotonic):
        deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()

        def check_time():
            if deadline is not None and time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired

        check_time()
        try:
            retained = inspect_original_futures_observation(token)
            check_time()
            market_reference = retained.market_reference if type(retained) is OriginalFuturesFacts else None
            if market_reference is None:
                actual = retained.to_native()
            else:
                actual_bytes = retained.canonical_bytes
                if type(actual_bytes) is not bytes:
                    raise ValueError('retained original market source bytes required')
        except TimeoutError:
            if deadline is not None and time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired from None
            raise
        check_time()
        if market_reference is None:
            actual_bytes = canonical(actual)
            check_time()
        body_bytes = canonical(body)
        check_time()
        if actual_bytes != body_bytes:
            raise ValueError('retained original market source DATA changed')
        if market_reference is None:
            market_reference = actual['observation_id'], actual['phase']
        elif market_reference != (body['observation_id'], body['phase']):
            raise ValueError('retained original market source reference changed')
        observation_id, phase = market_reference
        reference = dict(observation_id=observation_id, sha256=sha256(actual_bytes).hexdigest(), phase=phase)
        check_time()
        return reference


class _OptionalNativeTrace:
    """Ordinary observer setup failure cannot replace the original SDK call."""
    def __init__(self,owner,exchange,method):
        self.owner=owner;self.inner=_NativeTrace(owner,exchange,method);self.entered=False
    def __enter__(self):
        from trading.native_training_qualification import OriginalQuoteSourceDeadlineExpired, original_quote_source_deadline
        deadline = self.inner.ohlcv_scan_deadline
        if deadline is None:
            deadline = self.inner.regime_pre_deadline
        if deadline is None:
            deadline = self.inner.screener_scan_deadline
        if deadline is None:
            deadline = self.inner.spread_book_pre_deadline
        if deadline is None:
            deadline = self.inner.entry_ticker_pre_deadline
        try:
            if deadline is None:
                self.inner.__enter__()
            else:
                with original_quote_source_deadline(deadline):
                    self.inner.__enter__()
            self.entered=True
        except BaseException as primary:
            if (type(primary)is OriginalQuoteSourceDeadlineExpired and deadline is not None
                    and self.inner.state is None):
                self.inner.pre_dispatch_aborted=True
                self.entered=True
                return self.inner
            if self.inner.state is None:
                try:_diag_flush(self.inner.diagnostic)
                except Exception:pass
                self.inner.diagnostic=None
            if self.inner.state is not None:
                try:self.inner.__exit__(type(primary),None if isinstance(primary,Exception)else primary,primary.__traceback__)
                except BaseException as cleanup:
                    if isinstance(primary,Exception)and not isinstance(cleanup,Exception):raise
                    try:BaseException.add_note(primary,'original optional native setup cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            if not isinstance(primary,Exception):raise
            if self.owner is not None:_ordinary_loss(self.owner,'native_market_setup_unavailable')
        return self.inner
    def __exit__(self,kind,primary,tb):
        if not self.entered:return False
        return self.inner.__exit__(kind,primary,tb)


def observe_original_futures_public_call(exchange,method,bound=None):
    """Observe one already selected original public call; never select/call it."""
    return _PublicCallScope(exchange,method,bound)


class _PublicCallScope:
    def __init__(self,exchange,method,bound):
        self.exchange=exchange;self.method=method;self.bound=bound
        self.manager=None;self.owner=None;self.task=None;self.trace=None
    def __enter__(self):
        frame=inspect.currentframe().f_back
        self.task=_TASK.get()or _TICKER_TASK.get();root=_SCAN.get()
        self.owner=self.task if self.task is not None else root
        if self.owner is None:return None
        try:
            caller=_ancestor(frame,self.owner['caller'])
            if caller is None:raise ValueError('original lexical native source caller required')
            if self.task is not None:self.task['actor']=self.exchange
            self.manager=_OptionalNativeTrace(self.owner,self.exchange,self.method)
            if (self.task is None and self.method == 'fetch_tickers'
                    and _actual_head(frame, root['roles']['screener_body'])
                    and frame.f_locals.get('exchange') is root['exchange'] is self.exchange
                    and frame.f_locals.get('deadline_monotonic') is root['deadline']):
                self.manager.inner.screener_scan_deadline = root['deadline']
            if (self.task is None and self.method in ('fetch_ticker', 'fetch_ohlcv')
                    and frame.f_code is root.get('regime_fetch_code')
                    and frame.f_globals is root['roles']['regime'][2]
                    and frame.f_locals.get('exchange') is root['exchange'] is self.exchange):
                regime = _ancestor(frame, root['roles']['regime'])
                if (regime is not None and regime.f_locals.get('exchange') is self.exchange
                        and regime.f_locals.get('deadline_monotonic') is root['deadline']):
                    self.manager.inner.regime_pre_deadline = root['deadline']
            if (self.task is None and self.method == 'fetch_order_book'
                    and self.exchange is root.get('exchange') and _actual_head(frame, root['roles']['entry'])):
                local = frame.f_locals
                deadline = root['deadline']
                if (root['host_ref']() is local.get('self') and self.bound is not None
                        and local.get('original_book_fetch') is self.bound
                        and local.get('deadline_monotonic') is deadline):
                    self.manager.inner.spread_book_pre_deadline = deadline
                    self.manager.inner.spread_book_bound = self.bound
            task = self.task
            if (task is not None and task is _TASK.get() and self.method == 'fetch_ohlcv'
                    and frame is caller and _actual_head(frame, task['caller'])):
                local = frame.f_locals
                deadline = task['scan_deadline']
                if (type(deadline) is float and deadline is task['root']['deadline']
                        and local.get('scan_deadline') is deadline
                        and local.get('exchange') is self.exchange
                        and local.get('symbol') == task['symbol']
                        and local.get('timeframe') == task['timeframe']):
                    self.manager.inner.ohlcv_scan_deadline = deadline
            if (task is not None and task is _TICKER_TASK.get() and self.method == 'fetch_ticker'
                    and frame is caller and task['active'] is True and task['thread'] == threading.get_ident()
                    and task['worker_deadline_bound'] is True):
                local = frame.f_locals
                deadline = task['deadline']
                if (type(deadline) in (float, int) and local.get('deadline_monotonic') is deadline
                        and local.get('futures_ticker_task') is task
                        and local.get('ex') is self.exchange is task['exchange']
                        and local.get('symbol_full') == task['symbol']
                        and self.bound is not None and local.get('original_fetch') is self.bound):
                    self.manager.inner.entry_ticker_pre_deadline = deadline
            self.trace=self.manager.__enter__()
            if self.trace.entry_ticker_pre_deadline is not None and self.trace.pre_dispatch_aborted:
                task['pre_dispatch_aborted'] = True
            if self.bound is not None and self.trace.state is not None:
                native=self.trace.state['native'];actual=native['functions'][self.method][0]
                if(type(self.bound)is not MethodType or self.bound.__self__ is not native['receiver']
                        or self.bound.__func__ is not actual):
                    self.trace.state['reasons'].add('actual_selected_native_bound_method_changed')
            return self.trace
        except BaseException as primary:
            if self.manager is not None:
                try:self.manager.__exit__(type(primary),None if isinstance(primary,Exception)else primary,primary.__traceback__)
                except BaseException as cleanup:
                    if isinstance(primary,Exception)and not isinstance(cleanup,Exception):raise
                    try:BaseException.add_note(primary,'original public-call setup cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            self.manager=None
            if not isinstance(primary,Exception):raise
            self.owner['losses'].add('original_lexical_public_call_setup_unavailable')
            return None
    def __exit__(self,kind,primary,tb):
        if self.manager is None:return False
        self.manager.__exit__(kind,primary,tb)
        try:
            if self.trace.facts is not None:
                if len(self.owner['calls'])>=128:raise ValueError('bounded original native market calls')
                self.owner['calls'].append((self.trace.result,self.trace.facts,self.trace.phase_pair))
        except Exception:self.owner['losses'].add('original_native_call_metadata_unavailable')
        except BaseException as error:
            if primary is None:raise
            try:BaseException.add_note(primary,'original public call metadata: '+type(error).__name__)
            except BaseException:pass
        return False


def invoke_original_futures_scan_entry(host,row,regime,*,deadline_monotonic=None):
    frame=inspect.currentframe().f_back;root=_current_scan(frame)
    function=host._try_open_trade
    options={} if deadline_monotonic is None else {'deadline_monotonic':deadline_monotonic}
    if root is None:return function(row,regime,**options)
    service,actual_host=_scope_actor(root)
    if (actual_host is not host or not _actual_head(frame,root['roles']['scan'])
            or frame.f_locals.get('r')is not row or frame.f_locals.get('regime')is not regime
            or frame.f_locals.get('cand')is not root.get('screener_result')
            or deadline_monotonic is not frame.f_locals.get('deadline_monotonic')
            or deadline_monotonic is not root['deadline']
            or type(function)is not MethodType or function.__self__ is not host
            or function.__func__ is not root['roles']['entry'][0]):
        raise ValueError('actual original scan-selected FUTURES entry required')
    # Original finance/state operation and its private-read cap remain one
    # actual entry each, irrespective of how many candidates the scan tried.
    from core.original_spot_capture_service import OriginalEntryCapturePreparationDeadlineExpired
    try:
        result,operation=service.invoke_entry(function,args=(row,regime),kwargs=options,deadline=root['deadline'])
    except OriginalEntryCapturePreparationDeadlineExpired:
        _ordinary_loss(root, 'original_entry_capture_setup_scan_deadline')
        return None
    if len(root['operations'])>=30:raise ValueError('bounded original scan operation roster')
    root['operations'].append(operation)
    return result


class _ScanScope:
    def __init__(self,service,deadline):
        self.service=service;self.deadline=deadline;self.root=None;self.token=None;self.scope_token=None;self.context=None
        self.ticker_clone_birth=None
        self.deferred_ticker_clone_birth=None
    def __enter__(self):
        from trading.original_futures_runtime_capture import _begin_original_futures_market_scope
        from trading.native_training_qualification import (
            OriginalQuoteSourceDeadlineExpired, _require_quote_source_time, original_quote_source_deadline,
        )
        frame=inspect.currentframe().f_back;service=self.service
        with original_quote_source_deadline(self.deadline):
            roles=_scope_source_roles()
            if (not _actual_head(frame,roles['service.scan'])or frame.f_locals.get('self')is not service
                    or _SCAN.get()is not None or service._operation is not None
                    or getattr(service,'_market_sources_enabled',False)is not True):
                raise ValueError('original explicit idle FUTURES scan service required')
            service._host()
            functions,profiles=_market_group();start=time.monotonic_ns()
            root=dict(active=True,pid=os.getpid(),thread=threading.get_ident(),scan_id=uuid4().hex,
                service_ref=ref(service),host_ref=ref(service.host),exchange=service._exchange,
                scope=dict(service.scope),roles=roles,functions=functions,helper_profiles=profiles,
                deadline=self.deadline,start=start,before=functions['runtime.sample'][0](),
                caller=roles['scan'],actor_local='self',actor=service.host,
                losses=set(),local_losses=set(),nodes=[],calls=[],operations=[],cache_uses=[],
                clone_uses=[],selected_rows=[],quality=[],entry_tickers=[],catalog=None,
                prior_ticker_clone=_TICKER_CLONE_BIRTHS.get(service))
            root['regime_fetch_code']=_nested_code(roles['regime'][0],'fetch')
            self.scope_token=_begin_original_futures_market_scope(root)
        root['scope_token_ref']=ref(self.scope_token)
        self.root=root;self.context=_SCAN;self.token=self.context.set(root)
        self.observer=None
        try:
            with original_quote_source_deadline(self.deadline):
                _require_quote_source_time(self.deadline)
                try:_catalog_bootstrap(root)
                except _MarketPostDeadlineExpired as error:
                    raise OriginalQuoteSourceDeadlineExpired('original FUTURES catalog setup deadline expired') from error
                except OriginalQuoteSourceDeadlineExpired:raise
                except Exception:_ordinary_loss(root,'original_catalogue_setup_unavailable')
                _require_quote_source_time(self.deadline)
                try:self.observer=_install_scan_policy_observer(root)
                except OriginalQuoteSourceDeadlineExpired:raise
                except Exception:_ordinary_loss(root,'original_scan_observer_setup_unavailable')
                _require_quote_source_time(self.deadline)
        except BaseException as primary:
            root['active']=False
            try:
                if self.observer is not None:_close_scan_policy_observer(self.observer,primary)
            except BaseException as cleanup:
                try:BaseException.add_note(primary,'original market enter profiler cleanup: '+type(cleanup).__name__)
                except BaseException:pass
            finally:
                try:self.context.reset(self.token)
                except BaseException as cleanup:
                    try:BaseException.add_note(primary,'original market enter context cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
                _inert_original_market_scope(root)
            raise
        return root
    def __exit__(self,kind,primary,tb):
        root=self.root;interruption=None;birth=None;deferred_birth=None
        try:
            if self.observer is not None:_close_scan_policy_observer(self.observer,primary)
            try:
                from trading.native_training_qualification import (
                    OriginalQuoteSourceDeadlineExpired, original_quote_source_deadline,
                )
                try:
                    with original_quote_source_deadline(root['deadline']):
                        expired = time.monotonic() >= root['deadline']
                        if not expired:
                            _, profiles = _market_group()
                            expired = time.monotonic() >= root['deadline']
                            if not expired:
                                roles = _scope_source_roles()
                                expired = time.monotonic() >= root['deadline']
                                if not expired and (profiles != root['helper_profiles']
                                        or set(roles) != set(root['roles']) or any(
                                            roles[key][0] is not root['roles'][key][0]
                                            or roles[key][3].sha256 != root['roles'][key][3].sha256
                                            for key in roles)):
                                    raise ValueError('original FUTURES scan source POST changed')
                except OriginalQuoteSourceDeadlineExpired:
                    expired = True
                if (root.get('pool_tasks') and expired
                        and any(task['started'] is True and not task['consumed'] for task in root['pool_tasks'].values())):
                    _ordinary_loss(root, 'original_ohlcv_scan_deadline_with_unconsumed_workers')
                if expired:
                    _ordinary_loss(root, 'original_market_scan_deadline_before_source_post')
                elif primary is None and not root['local_losses']:
                    if root['losses'] <= {'original_ticker_cache_source_unavailable'}:
                        birth = root.get('timed_out_ticker_clone')
                    elif root['losses'] == {'original_entry_ticker_capture_deadline_before_clone_seal'}:
                        pending = root.get('deferred_ticker_clone')
                        if pending is not None:
                            clone_row, observed_birth = pending
                            if ('node' not in clone_row
                                    and any(row is clone_row for row in root['clone_uses'])):
                                deferred_birth = observed_birth
                if root['losses']or root['local_losses']:
                    service=root['service_ref']()
                    if service is not None:service._failures+=1
            except Exception:
                service=root['service_ref']()
                if service is not None:service._failures+=1
            except BaseException as error:
                if primary is None:interruption=error
                else:
                    try:BaseException.add_note(primary,'original market scan POST: '+type(error).__name__)
                    except BaseException:pass
        finally:
            root['active']=False
            try:self.context.reset(self.token)
            except BaseException as error:
                if primary is None and interruption is None:interruption=error
                else:
                    try:BaseException.add_note(primary if primary is not None else interruption,
                        'original market scan reset: '+type(error).__name__)
                    except BaseException:pass
            # Retained node origins keep this scope token, so its value cannot
            # retain node tokens/operations in return (WeakKeyDictionary cycle).
            _inert_original_market_scope(root)
        if primary is None and interruption is not None:raise interruption
        self.ticker_clone_birth=birth
        self.deferred_ticker_clone_birth=deferred_birth
        return False

    def retain_timed_out_ticker_clone(self):
        birth=self.ticker_clone_birth
        if birth is None:
            birth=self.deferred_ticker_clone_birth
        if birth is None:return
        frame=inspect.currentframe().f_back
        if(not _frame_is(frame,self.root['roles']['service.scan'])
                or frame.f_locals.get('self')is not self.service
                or frame.f_locals.get('scan_scope')is not self or self.root['active']):
            raise ValueError('completed original service scan required for ticker clone retention')
        if birth is self.deferred_ticker_clone_birth and self.service in _TICKER_CLONE_BIRTHS:
            return
        _TICKER_CLONE_BIRTHS[self.service]=birth


def _inert_original_market_scope(root):
    root['active']=False
    keep={'active','pid','thread','scan_id','scope','service_ref','host_ref',
        'roles','functions','helper_profiles','losses','local_losses','scope_token_ref'}
    for key in tuple(root):
        if key not in keep:root.pop(key)


def _set_original_market_profile(state):
    observer=state['observer']
    try:_SETPROFILE(observer)
    except BaseException as primary:
        state['active']=False
        try:
            if _GETPROFILE()is observer:_SETPROFILE(state['previous'])
        except BaseException as cleanup:
            try:BaseException.add_note(primary,'original market profiler setup cleanup: '+type(cleanup).__name__)
            except BaseException:pass
        finally:state.clear()
        raise
    return state


"""Original cold catalogue and observed real clone/data transitions."""


def enable_original_futures_startup_market_capture(host):
    """Explicit DEV opt-in before the existing original cold connect only."""
    from core.futures_bot import FuturesBot
    from bots.main_bot_futures import FuturesExchangeBot
    from trading.native_training_qualification import _origin
    initializer,initial_binding=_origin('core.futures_bot','FuturesBot.__init__')
    if(type(host)is not FuturesExchangeBot or FuturesExchangeBot.__bases__!=(FuturesBot,)
            or FuturesExchangeBot.__init__ is not initializer or host.BOT_NAME!='FUTURES'
            or type(host.simulation)is not bool or host.ex is not None
            or getattr(host,'_original_futures_market_bootstrap',None)is not None):
        raise ValueError('unconnected own original FUTURES host required')
    if not initial_binding.matches(initializer):raise ValueError('original FUTURES initializer changed')
    host._original_futures_market_catalog_enabled=True


def observe_original_futures_catalog(host,exchange):
    return _CatalogScope(host,exchange)


class _CatalogScope:
    def __init__(self,host,exchange):
        self.host=host;self.exchange=exchange;self.owner=None;self.manager=None;self.trace=None
    def __enter__(self):
        host=self.host;exchange=self.exchange
        if getattr(host,'_original_futures_market_catalog_enabled',False)is not True:return None
        try:
            roles=_scope_source_roles();frame=inspect.currentframe().f_back
            if not _actual_head(frame,roles['startup'])or frame.f_locals.get('self')is not host or frame.f_locals.get('raw_ex')is not exchange:
                raise ValueError('actual original cold FUTURES load_markets caller required')
            functions,profiles=_market_group()
            self.owner=dict(active=True,pid=os.getpid(),thread=threading.get_ident(),caller=roles['startup'],
                actor_local='self',actor=host,losses=set(),local_losses=set(),functions=functions,
                helper_profiles=profiles,host_ref=ref(host),exchange=exchange,roles=roles)
            self.manager=_OptionalNativeTrace(self.owner,exchange,'load_markets')
            self.trace=self.manager.__enter__();return self.trace
        except BaseException as primary:
            if self.manager is not None:
                try:self.manager.__exit__(type(primary),None if isinstance(primary,Exception)else primary,primary.__traceback__)
                except BaseException as cleanup:
                    if isinstance(primary,Exception)and not isinstance(cleanup,Exception):raise
                    try:BaseException.add_note(primary,'original cold catalogue setup cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
            self.manager=None
            if self.owner is not None:self.owner['active']=False
            if not isinstance(primary,Exception):raise
            host._original_futures_market_catalog_unavailable=True
            return None
    def __exit__(self,kind,primary,tb):
        if self.manager is None:return False
        try:
            self.manager.__exit__(kind,primary,tb)
            if(primary is None and self.trace.facts is not None and self.trace.result is self.exchange.markets
                    and not self.trace.facts['reason_codes']and not self.owner['losses']and not self.owner['local_losses']):
                from trading.original_futures_runtime_capture import _retain_original_futures_catalog_bootstrap
                token=_retain_original_futures_catalog_bootstrap(self.owner,self.trace.result,self.trace.facts)
                self.host._original_futures_market_bootstrap=token
                _start_original_futures_startup_clones(self.host,token,self.owner)
        except Exception:
            # In particular, failed observer retention must not enter the
            # original startup retry branch and manufacture another SDK RPC.
            self.owner['losses'].add('original_cold_catalogue_retention_unavailable')
            self.host._original_futures_market_catalog_unavailable=True
        except BaseException as error:
            if primary is None:raise
            try:BaseException.add_note(primary,'original cold catalogue metadata: '+type(error).__name__)
            except BaseException:pass
        finally:
            self.owner['active']=False;self.owner.pop('actor',None)
        return False


def _catalog_snapshot(markets, *, deadline_monotonic=None):
    from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

    inherited = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if inherited is not None:
        deadline_monotonic = inherited if deadline_monotonic is None else min(inherited, deadline_monotonic)
    if type(markets)is not dict or not 1<=len(markets)<=_MAX_ROWS:
        raise ValueError('bounded actual native market catalogue required')
    snapshot = {}
    for symbol, market in markets.items():
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        if type(symbol) is str and type(market) is dict:
            snapshot[symbol] = _public_data(market, _UNIFIED_KEYS)
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise _MarketPostDeadlineExpired
    return snapshot


def _catalog_bootstrap(root):
    from trading.original_futures_runtime_capture import _inspect_original_futures_catalog_bootstrap
    host=root['host_ref']();service=root['service_ref']()
    token=getattr(host,'_original_futures_market_bootstrap',None)
    if token is None:return None
    deadline = root['deadline']
    original=_inspect_original_futures_catalog_bootstrap(token,host,service._exchange)
    actual=original['receiver'];snapshot=original['snapshot']
    if(_catalog_snapshot(actual.markets, deadline_monotonic=deadline)!=snapshot or actual.markets is not original['markets']
            or original['facts']['reason_codes']):
        raise ValueError('actual original native catalogue changed since cold producer')
    retained=getattr(service,'_market_source_data',None)
    if retained is None:retained={};service._market_source_data=retained
    saved=retained.get('catalog')
    if saved is None or saved['bootstrap']is not token:
        node=_emit_native_node(root,'catalog',original['facts'],pairs=(original['phase_pair'],),
            deadline_monotonic=deadline)
        saved=dict(bootstrap=token,node=node,source=actual,markets=original['markets'],snapshot=snapshot)
        retained['catalog']=saved
    root['catalog']=saved
    for original_row in original.get('startup_clones',()):
        if(original_row['source']is actual and original_row['markets']is original_row['clone'].markets
                and _catalog_snapshot(original_row['markets'], deadline_monotonic=deadline)==snapshot):
            row=dict(original_row,catalogue=saved['node'],startup_bootstrap=token)
            if row['role'] == 'screener_clone':
                root.setdefault('startup_screener_clones', {})[id(row['clone'])] = row
            else:
                root['clone_uses'].append(row)
    for row in retained.get('clone_points',()):
        if(row['source']is actual and row['original_copy_input']is saved['markets']
                and row['markets']is row['clone'].markets
                and _catalog_snapshot(row['markets'], deadline_monotonic=deadline)==snapshot):
            _node_reference(row['node'], deadline_monotonic=deadline)
            root['clone_uses'].append(row)
    return saved


def _clone_policy_event(owner,frame,event,arg):
    root=owner.get('root',owner);roles=root['roles'];host=root['host_ref']()
    role=next((key for key in('tle_clone','screener_clone','deepcopy','native_set_markets','tle_get')
        if key in roles and _frame_is(frame,roles[key])),None)
    if role is None:return
    if owner.get('startup')is True:
        if _ancestor(frame,roles['startup'],host=host)is None:return
    elif owner is root:
        if _ancestor(frame,roles['scan'],host=host)is None:return
    elif _ancestor(frame,owner['work'])is None:return
    catalogue=root.get('catalog')
    if catalogue is None:return
    if role=='tle_get':
        if event=='return' and owner is _TICKER_TASK.get() and owner.get('root')is root:
            root['functions']['_ticker_clone_selection'][0](owner,frame,arg,catalogue)
    elif role in('tle_clone','screener_clone')and event=='call':
        owner.setdefault('clone_frames',{})[id(frame)]=dict(role=role,copies=[],sets=[])
    elif role in('deepcopy','native_set_markets')and event=='return':
        cursor=frame.f_back;context=None
        for _ in range(64):
            if cursor is None:break
            context=owner.get('clone_frames',{}).get(id(cursor))
            if context is not None:break
            cursor=cursor.f_back
        if context is None:return
        if role=='deepcopy'and frame.f_locals.get('x')is catalogue['markets']:
            context['copies'].append((frame.f_locals['x'],arg))
        elif role=='native_set_markets':
            context['sets'].append((frame.f_locals.get('self'),frame.f_locals.get('markets'),arg))
    elif role in('tle_clone','screener_clone')and event=='return':
        context=owner.get('clone_frames',{}).pop(id(frame),None)
        source=frame.f_locals.get('src');clone=frame.f_locals.get('clone')
        if(context is None or source is not catalogue['source']or clone is not arg
                or type(clone)is not type(source)or arg is source):return
        copies=[item for item in context['copies']if item[0]is catalogue['markets']]
        if len(copies)!=1:return
        copied=copies[0][1]
        valid=any(receiver is arg and markets is copied and returned is arg.markets
            for receiver,markets,returned in context['sets'])
        if valid and _catalog_snapshot(arg.markets, deadline_monotonic=owner.get('deadline', root.get('deadline')))==catalogue['snapshot']:
            owner.setdefault('clone_uses',[]).append(dict(source=source,clone=arg,markets=arg.markets,
                original_copy_input=catalogue['markets'],original_copy_result=copied,
                role=role,catalogue=catalogue['node']))


def _ticker_clone_selection(task,frame,receiver,catalogue):
    # This is the actual TLS publication/selection, after the constructor
    # returned. A retired constructor result never qualifies on its own.
    wrapper=task['exchange'];parent=frame.f_back
    if (receiver is None or frame.f_locals.get('self')is not wrapper or parent is None
            or not _frame_is(parent,task['root']['roles']['tle_attr'])
            or parent.f_locals.get('self')is not wrapper or parent.f_locals.get('name')!='fetch_ticker'
            or parent.f_back is None or not _frame_is(parent.f_back,task['caller'])):
        return
    attrs=vars(wrapper);local=attrs.get('_tls')
    if type(local)is not threading.local or attrs.get('_closed')is not False:return
    slot=vars(local);generation=slot.get('clone_generation')
    if (type(generation)is not int or generation!=attrs.get('_clone_generation')
            or slot.get('clone')is not receiver or receiver is catalogue['source']):
        return
    for row in task['clone_uses']:
        if row['clone']is receiver:
            deadline=task['deadline']
            if (deadline is not None and time.monotonic()<deadline and not task.get('closed')
                    and 'clone_birth_offer' not in task):
                # Only the caller can snapshot this offer. If it has already
                # returned, the worker cannot publish into any scan or service.
                birth=_TickerCloneBirth(wrapper,ref(threading.current_thread()),local,slot,generation,
                    catalogue['bootstrap'],row['source'],receiver,row['markets'],
                    row['original_copy_input'],row['role'])
                task['clone_birth_offer']=(task['work_future'],birth)
            return
    birth=task['root'].get('prior_ticker_clone')
    if (birth is not None and birth.wrapper is wrapper and birth.bootstrap is catalogue['bootstrap']
            and birth.thread()is threading.current_thread() and birth.local is local and birth.slot is slot
            and birth.generation==generation and birth.receiver is receiver
            and birth.source is catalogue['source'] and birth.original_copy_input is catalogue['markets']
            and birth.markets is receiver.markets
            and _catalog_snapshot(birth.markets, deadline_monotonic=task['deadline'])==catalogue['snapshot']):
        row=dict(source=birth.source,clone=receiver,markets=birth.markets,
            original_copy_input=birth.original_copy_input,role=birth.role,catalogue=catalogue['node'])
        task['clone_uses'].append(row)
        task['reused_clone']=row


def _start_original_futures_startup_clones(host,token,catalog_owner):
    from trading.original_futures_runtime_capture import _inspect_original_futures_catalog_bootstrap
    original=_inspect_original_futures_catalog_bootstrap(token,host,catalog_owner['exchange'])
    owner=dict(startup=True,active=True,pid=os.getpid(),thread=threading.get_ident(),
        host_ref=ref(host),roles=catalog_owner['roles'],functions=catalog_owner['functions'],
        helper_profiles=catalog_owner['helper_profiles'],losses=set(),local_losses=set(),clone_uses=[],
        catalog=dict(source=original['receiver'],markets=original['markets'],snapshot=original['snapshot'],node=None),
        bootstrap=token)
    previous=_GETPROFILE();state=dict(active=True,root=owner,previous=previous)
    handler=owner['functions']['_clone_policy_event'];current=owner['functions']['_own_market_current']
    plan_head=owner['functions']['_own_market_check_plan'];own_plan=None
    if(plan_head[0].__code__ is plan_head[1]and plan_head[0].__globals__ is plan_head[2]
            and plan_head[2].get('_own_market_check_plan')is plan_head[0]
            and plan_head[0].__defaults__ is None and plan_head[0].__kwdefaults__ is None
            and plan_head[0].__closure__ is None):
        own_plan=plan_head[0](owner['functions'])
    codes=frozenset(row[1]for row in owner['roles'].values())
    if previous is not None and not callable(previous):raise ValueError('own original startup profiler unavailable')
    copy_gate=owner['functions']['_selected_original_clone_copy_event'];copy_code=owner['roles']['deepcopy'][1]
    copy_other_codes=codes-{copy_code}
    def observe(frame,event,arg):
        if previous is not None:previous(frame,event,arg)
        if not state.get('active')or event not in('call','return'):return
        owner=state['root']
        if _GETIDENT()!=owner['thread']or frame.f_code not in codes:return
        parent=frame.f_back
        if frame.f_code is copy_code or event=='call'and parent is not None and parent.f_code is copy_code:
            if(copy_gate[0].__code__ is not copy_gate[1]or copy_gate[0].__globals__ is not copy_gate[2]
                    or copy_gate[2].get('_selected_original_clone_copy_event')is not copy_gate[0]):
                owner['local_losses'].add('original_copy_gate_actual_alias_changed');return
            if not copy_gate[0](owner,frame,event,copy_other_codes):return
        try:
            if(current[0].__code__ is not current[1]or current[0].__globals__ is not current[2]
                    or not current[0](owner['functions'],own_plan)):
                owner['local_losses'].add('startup_clone_actual_helper_changed');return
            for row in owner['roles'].values():
                if row[0].__code__ is not row[1]or row[0].__globals__ is not row[2]:
                    owner['local_losses'].add('startup_clone_actual_role_changed');return
            handler[0](owner,frame,event,arg)
        except Exception:owner['local_losses'].add('startup_clone_callback_unavailable')
    state['observer']=observe
    # Publish the pending own state BEFORE arm: even an escaping control at
    # helper return leaves original connect-finally a cleanup anchor.
    host._original_futures_market_startup_state=state
    try:_set_original_market_profile(state)
    except BaseException as primary:
        owner['active']=False
        if state:
            try:_close_scan_policy_observer(state,primary)
            except BaseException as cleanup:
                try:BaseException.add_note(primary,'startup clone setup cleanup: '+type(cleanup).__name__)
                except BaseException:pass
        if getattr(host,'_original_futures_market_startup_state',None)is state:
            del host._original_futures_market_startup_state
        raise


def finish_original_futures_startup_market(host,*,primary=None):
    """Finally of the original connect only; after its own resource cleanup."""
    state=getattr(host,'_original_futures_market_startup_state',None)
    if state is None:return
    owner=state['root'];frame=inspect.currentframe().f_back
    prepared = []
    complete = False
    stage_owner = None
    try:
        try:
            if(not _actual_head(frame,owner['roles']['startup'])or frame.f_locals.get('self')is not host
                    or frame.f_locals.get('market_startup_primary')is not primary):
                raise ValueError('actual original connect finally and primary required')
            from trading import screener
            if (primary is None and frame.f_locals.get('connected') is True
                    and not owner['losses'] and not owner['local_losses']
                    and screener._CLONE_POOL_KEY['source'] is None):
                stage_owner = object()
            if stage_owner is not None and screener._begin_startup_clone_pool(stage_owner):
                count = min(screener.MAX_PARALLEL_WORKERS, len(screener._SCREENER_TIMEFRAMES))
                try:
                    for _ in range(count):
                        prepared.append(screener._clone_exchange(host.ex))
                except Exception:
                    pass  # The ordinary scan can build its pool on demand.
                else:
                    complete = True
        finally:
            owner['active']=False
            _close_scan_policy_observer(state,primary if primary is not None else sys.exc_info()[1])
        current=_scope_source_roles()
        if any(current[key][0]is not row[0]or current[key][3].sha256!=row[3].sha256 for key,row in owner['roles'].items()):
            raise ValueError('original startup clone source POST changed')
        if not owner['losses']and not owner['local_losses']:
            from trading.original_futures_runtime_capture import _retain_original_futures_catalog_clones
            witnessed = {id(row['clone']) for row in owner['clone_uses'] if row['role'] == 'screener_clone'}
            prepared_ids = {id(clone) for clone in prepared}
            retained = _retain_original_futures_catalog_clones(owner['bootstrap'],owner)
            if prepared:
                try:
                    if complete and prepared_ids <= witnessed:
                        screener._publish_startup_clone_pool(host.ex, prepared, stage_owner)
                finally:
                    if prepared:
                        retained['startup_clones'] = tuple(
                            row for row in retained['startup_clones'] if id(row['clone']) not in prepared_ids
                        )
    except Exception:host._original_futures_market_catalog_unavailable=True
    except BaseException as error:
        if primary is None:raise
        try:BaseException.add_note(primary,'original startup clone observation: '+type(error).__name__)
        except BaseException:pass
    finally:
        if getattr(host,'_original_futures_market_startup_state',None)is state:
            del host._original_futures_market_startup_state
        owner['clone_uses'].clear();owner.pop('catalog',None)
        try:
            if prepared:
                screener._retire_clones_async(prepared)
        finally:
            if stage_owner is not None:
                screener._end_startup_clone_pool(stage_owner)


def _seal_original_market_clones(root, *, deadline_monotonic=None):
    from trading.native_training_qualification import _ORIGINAL_QUOTE_SOURCE_DEADLINE

    inherited = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
    if inherited is not None:
        deadline_monotonic = inherited if deadline_monotonic is None else min(deadline_monotonic, inherited)
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise _MarketPostDeadlineExpired
    service,_=_scope_actor(root);catalogue=root.get('catalog')
    if catalogue is None:return
    points=service._market_source_data.setdefault('clone_points',[])
    options={} if deadline_monotonic is None else {'deadline_monotonic':deadline_monotonic}
    for row in root['clone_uses']:
        if 'node'in row:continue
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        if(row['source']is not catalogue['source']or row['original_copy_input']is not catalogue['markets']
                or row['clone'].markets is not row['markets']
                or _catalog_snapshot(row['markets'], deadline_monotonic=deadline_monotonic)!=catalogue['snapshot']):
            raise ValueError('actual original native clone catalogue transition changed')
        node=_emit_market_node(root,'clone',dict(producer=_node_reference(catalogue['node'],**options),
            original_clone_policy=row['role'],actual_constructor_type_match=True,
            original_deepcopy_input_identity=True,actual_copy_output_consumed=True,
            actual_clone_market_output=True,original_catalogue_typed_values_equal=True),**options)
        row['node']=node
        points[:]=[old for old in points if old['clone']is not row['clone']]
        points.append(row)
        if len(points)>64:points.pop(0)


def _native_catalogue_receiver_join(owner,receiver):
    root=owner.get('root',owner);catalogue=root.get('catalog')
    if catalogue is None:return False
    if receiver is catalogue['source']:
        return receiver.markets is catalogue['markets']
    rows = tuple(root['clone_uses']) + tuple(owner.get('clone_uses', ()))
    for row in rows:
        if (row['clone'] is receiver and row['source'] is catalogue['source']
                and row['markets'] is receiver.markets and row['original_copy_input'] is catalogue['markets']):
            return True
    # A prepared screener clone becomes a receipt candidate only when the
    # native receiver belongs to the active, authenticated indicator worker.
    if (owner is not root and owner is _TASK.get() and owner['active']
            and owner['thread'] == threading.get_ident() and owner.get('actor') is receiver):
        row = root.get('startup_screener_clones', {}).get(id(receiver))
        if (row is not None and row['clone'] is receiver and row['source'] is catalogue['source']
                and row['markets'] is receiver.markets and row['original_copy_input'] is catalogue['markets']):
            owner.setdefault('clone_uses', []).append(row)
            return True
    return False


def _link_original_futures_catalog(root,frame,feature):
    catalogue=root.get('catalog')
    if catalogue is None:return None
    host=root['host_ref']();exchange=host.ex
    from bot_utils.thread_exchange import ThreadLocalExchange
    base=vars(exchange).get('_base')if type(exchange)is ThreadLocalExchange else exchange
    if base is not catalogue['source']or base.markets is not catalogue['markets']:
        return None
    symbol=feature['symbol'];market=base.markets.get(symbol)
    if type(market)is not dict or _public_data(market,_UNIFIED_KEYS)!=catalogue['snapshot'].get(symbol):return None
    # Real native method consumers may use their actual own clone. All such
    # clones must descend from the witnessed original cold catalogue.
    used=[row for row in root['clone_uses']if row['source']is base]
    if type(exchange)is ThreadLocalExchange and not used:return None
    _seal_original_market_clones(root)
    source_ref=_node_reference(catalogue['node'])
    return _emit_market_node(root,'catalog',dict(consumer_symbol=symbol,
        original_market=_public_data(market,_UNIFIED_KEYS),producer=source_ref,
        clone_sources=[_node_reference(row['node'])for row in used],
        actual_base_market_identity=True,actual_original_clone_copy_count=len(used),
        wire_catalogue_authority_verified=False),entry=feature['entry_id'],symbol=symbol,direction=feature['direction'])


"""Original existing WorkItem/Future source handoff. No executor is created."""


def _nested_code(function,name):
    from types import CodeType
    matches=[value for value in function.__code__.co_consts if type(value)is CodeType and value.co_name==name]
    if len(matches)!=1:raise ValueError('one original native pool code required')
    return matches[0]


def original_futures_screener_gather_limit(exchange, deadline, ordinary_limit):
    """Use the measured wait allowance only for an explicit native FUTURES scan."""
    root = _SCAN.get()
    if root is None:
        return ordinary_limit
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE,
        original_quote_source_deadline,
    )

    frame = sys._getframe(1)
    with original_quote_source_deadline(root['deadline']):
        effective_deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
        if time.monotonic() < effective_deadline:
            try:
                _current_scan(frame)
                if (not _actual_head(frame, root['roles']['screener_body'])
                        or exchange is not root['exchange'] or frame.f_locals.get('exchange') is not exchange
                        or deadline is not root['deadline'] or frame.f_locals.get('deadline_monotonic') is not deadline):
                    raise ValueError('actual original FUTURES screener gather and scan deadline required')
            except OriginalQuoteSourceDeadlineExpired:
                pass
            else:
                remaining = effective_deadline - time.monotonic()
                if remaining > 0:
                    return min(600.0, remaining)
    _ordinary_loss(root, 'original_ohlcv_scan_deadline_before_gather')
    return 0.0


def original_futures_pool_submit(pool,function,symbol,timeframe,deadline_monotonic=None,clock=None):
    from bot_utils.deadline_executor import NOT_ENQUEUED, submit_before_deadline

    root=_SCAN.get()
    if clock is None:clock=time.monotonic
    if root is None:
        if deadline_monotonic is None:return pool.submit(function,symbol,timeframe)
        future=submit_before_deadline(pool,deadline_monotonic,clock,function,symbol,timeframe)
        return None if future is NOT_ENQUEUED else future
    frame=inspect.currentframe().f_back
    head=root['roles']['screener_body']
    if not _frame_is(frame,head):
        raise ValueError('actual original FUTURES screener submit required')
    parent=head[0]
    code=_nested_code(parent,'_fetch_with_clone')
    if (function.__code__ is not code or function.__globals__ is not parent.__globals__
            or frame.f_locals.get('_fetch_with_clone')is not function
            or frame.f_locals.get('pool')is not pool or timeframe not in('15m','1h','4h')):
        raise ValueError('actual original screener task/arguments required')
    from concurrent.futures import ThreadPoolExecutor
    from concurrent.futures._base import Future
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, original_quote_source_deadline,
    )
    deadline=root['deadline']
    if deadline_monotonic is not None:
        deadline=deadline_monotonic if deadline is None else min(deadline,deadline_monotonic)
    compiled={}
    try:
        with original_quote_source_deadline(deadline):
            if not _actual_head(frame,head):
                raise ValueError('actual original FUTURES screener submit required')
            submit=_original_head('concurrent.futures.thread','ThreadPoolExecutor.submit',compiled)
            result=_original_head('concurrent.futures._base','Future.result',compiled)
            work=_original_head('concurrent.futures.thread','_WorkItem.run',compiled)
    except OriginalQuoteSourceDeadlineExpired:
        _ordinary_loss(root,'original_ohlcv_scan_deadline_before_submit')
        return None
    actual_submit=pool.submit
    if type(pool)is not ThreadPoolExecutor or type(actual_submit)is not MethodType or actual_submit.__func__ is not submit[0]:
        raise ValueError('existing original bounded screener executor required')
    gate=root['roles'].get('executor_submit')
    if gate is not None and (submit_before_deadline is not gate[0] or submit_before_deadline.__code__ is not gate[1]):
        raise ValueError('actual original executor submit gate required')
    tasks=root.setdefault('pool_tasks',{})
    if len(tasks)>=256:raise ValueError('bounded original pool DATA index')
    task=dict(root=root,active=True,pid=os.getpid(),thread=None,caller=root['roles']['indicators'],
        actor_local='exchange',actor=None,function=function,function_code=code,
        namespace=function.__globals__,symbol=symbol,timeframe=timeframe,scan_deadline=deadline,
        submit=submit,future_result=result,work=work,future=None,calls=[],losses=set(),local_losses=set(),
        started=False,finished=False,consumed=False,result=None,math=None,clone=None)
    if deadline is not None and time.monotonic()>=deadline:
        _ordinary_loss(root,'original_ohlcv_scan_deadline_before_submit')
        return None
    future=submit_before_deadline(pool,deadline,clock,_invoke_original_futures_pool_task,task,function,symbol,timeframe)
    if future is NOT_ENQUEUED:
        _ordinary_loss(root,'original_ohlcv_scan_deadline_before_submit')
        return None
    if type(future)is not Future:raise ValueError('actual original Future required')
    task['future']=future
    tasks[future]=task
    return future


def _invoke_original_futures_pool_task(task,function,symbol,timeframe):
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, _require_quote_source_time, original_quote_source_deadline,
    )

    frame=inspect.currentframe().f_back;work=task['work']
    item=None if frame is None else frame.f_locals.get('self')
    if (not _frame_is(frame,work)or getattr(item,'fn',None)is not _invoke_original_futures_pool_task
            or getattr(item,'args',None)!=(task,function,symbol,timeframe)
            or getattr(item,'kwargs',None)!={}or task['started']
            or function is not task['function']or function.__code__ is not task['function_code']
            or function.__globals__ is not task['namespace']
            or symbol!=task['symbol']or timeframe!=task['timeframe']):
        raise ValueError('actual own original WorkItem task required')
    if task['pid']!=os.getpid():raise ValueError('same original native pool process required')
    task['work_future']=item.future
    deadline=task.setdefault('scan_deadline', task['root'].get('deadline'))
    context=_TASK;token=None;observer=None;own_primary=None;dispatched=False
    try:
        with original_quote_source_deadline(deadline):
            if not _actual_head(frame,work):
                raise ValueError('actual own original WorkItem task required')
            task['started']=True;task['thread']=threading.get_ident()
            token=context.set(task)
            if deadline is not None:_require_quote_source_time(deadline)
            try:
                observer=_install_worker_clone_observer(task)
            except OriginalQuoteSourceDeadlineExpired:
                raise
            except Exception:
                task['losses'].add('original_worker_observer_setup_unavailable')
            try:
                if deadline is not None:_require_quote_source_time(deadline)
                dispatched=True
                value=function(symbol,timeframe)
                task['result']=value;task['finished']=True
                return value
            finally:
                if observer is not None:observer['active']=False
    except OriginalQuoteSourceDeadlineExpired:
        task['losses'].add('original_ohlcv_scan_deadline_during_worker' if dispatched
                           else 'original_ohlcv_scan_deadline_before_dispatch')
        task.update(started=True,thread=threading.get_ident(),result={},finished=True)
        return task['result']
    except BaseException as error:own_primary=error;raise
    finally:
        task['active']=False
        try:
            if observer is not None:_close_scan_policy_observer(observer,own_primary)
        finally:
            try:
                if token is not None:context.reset(token)
            finally:
                task.pop('actor',None)
                task.pop('mechanical',None)


def original_futures_indicator_scan_deadline():
    task = _TASK.get()
    if task is None:
        return None
    frame = sys._getframe(1)
    if (task['active'] and task['thread'] == threading.get_ident()
            and _frame_is(frame, task['caller'])):
        return task['scan_deadline']
    return None


def consume_original_futures_pool_result(future,result,symbol,timeframe):
    root=_SCAN.get()
    if root is None:return
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE,
        original_quote_source_deadline,
    )

    frame=inspect.currentframe().f_back
    task=None
    try:
        task=root.get('pool_tasks',{}).get(future)
        deadline=root['deadline']
        if task is not None and task['scan_deadline'] is not None:
            deadline=min(deadline,task['scan_deadline'])
        with original_quote_source_deadline(deadline):
            deadline=_ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
            if time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired
            _scope_actor(root)
            if not _actual_head(frame,root['roles']['screener_body']):
                raise ValueError('actual original screener Future recipient required')
            if time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired
            from concurrent.futures._base import FINISHED
            if (task is None or task['future']is not future or task.get('work_future')is not future
                    or not task['started']or not task['finished']
                    or task['consumed']or task['active']or future._state!=FINISHED
                    or future._exception is not None or future._result is not result or result is not task['result']
                    or (symbol,timeframe)!=(task['symbol'],task['timeframe'])
                    or frame.f_locals.get('future_map',{}).get(future)!=(symbol,timeframe)
                    or frame.f_locals.get('results',{}).get((symbol,timeframe))is not result
                    or not task['future_result'][3].matches(task['future_result'][0])
                    or not task['submit'][3].matches(task['submit'][0])or not task['work'][3].matches(task['work'][0])):
                raise ValueError('same actual completed Future result/recipient required')
            if time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired
            task['consumed']=True
            math_facts=task['math']
            if math_facts is None or len(task['calls'])!=1:
                raise ValueError('one actual native indicator call/math result required')
            actual,native,pair=task['calls'][0]
            if actual is not math_facts['bars_object']or math_facts['result_object']is not result:
                raise ValueError('native bars/math/Future result objects differ')
            if task.get('actual_math_return')is not result:
                raise ValueError('actual original mechanical math return required')
            for row in task.get('clone_uses', ()):
                if not any(used is row for used in root['clone_uses']):
                    root['clone_uses'].append(row)
            _seal_original_market_clones(root,deadline_monotonic=deadline)
            descriptor=dict(native=native,math=math_facts['facts'],
                handoff=dict(actual_work_item=True,original_submit=True,actual_completed_future=True,
                    actual_result_identity=True,original_recipient=True,worker_thread_distinct=task['thread']!=root['thread']),
                reason_codes=sorted(task['losses']|task['local_losses']))
            facts=dict(kind='original_futures_indicators_v1',symbol=symbol,timeframe=timeframe,
                interval=native['interval'],**descriptor)
            node=_emit_native_node(root,'screener_indicators',facts,symbol=symbol,pairs=(pair,),deadline_monotonic=deadline)
            if time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired
            # Local DATA preserves the very payload that was just sealed (possibly
            # as fragments). It carries no independent token/permission registry.
            local_facts=dict(full_native=facts,sha256=digest(facts))
            if time.monotonic() >= deadline:
                raise _MarketPostDeadlineExpired
            root.setdefault('indicator_nodes',{}).setdefault(symbol,{})[timeframe]=(
                node[0],node[1],local_facts)
    except (_MarketPostDeadlineExpired, OriginalQuoteSourceDeadlineExpired):
        _ordinary_loss(root,'original_ohlcv_scan_deadline_during_consume')
    except Exception:_ordinary_loss(root,'original_indicator_future_or_math_unavailable')
    finally:
        # The parent keeps the sealed source token, not executor/worker objects.
        if task is not None:
            task['calls'].clear();task['result']=None;task['math']=None
            task['future']=None;task['root']=None;task.pop('function',None)
            task.pop('work_future',None)
        root.get('pool_tasks',{}).pop(future,None)


def begin_original_futures_indicator_math(exchange,bars,last_closed):
    task=_TASK.get()
    if task is None:return None
    frame=inspect.currentframe().f_back;deadline=task.get('scan_deadline')
    try:
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        if (not _actual_head(frame,task['caller'])or task['thread']!=threading.get_ident()
                or frame.f_locals.get('exchange')is not exchange or frame.f_locals.get('bars')is not bars
                or frame.f_locals.get('last_closed')!=last_closed or type(last_closed)is not int
                or type(bars)is not list or not 0<=last_closed<len(bars)):
            raise ValueError('original native closed-prefix indicator operands required')
        roles={};compiled={};namespace=frame.f_globals
        for alias,module,name in(('_compute_indicators','trading.screener','_compute_indicators'),
                ('_ta_rsi','bot_utils.indicators','rsi'),('_ta_macd_signal','bot_utils.indicators','macd_signal'),
                ('_ta_atr','bot_utils.indicators','atr'),('_ta_ema','bot_utils.indicators','ema')):
            row=_original_head(module,name,compiled)
            if namespace.get(alias)is not row[0]:raise ValueError('original indicator numeric alias required')
            roles[alias]=row
        roles['closed_index']=_original_head('trading.ohlcv_validation','validate_recent_ohlcv',compiled)
        task['actor']=exchange
        selection=task.get('closed_selection')
        if selection is None or selection[0]is not bars or selection[1]!=last_closed:
            raise ValueError('actual original closed-index return required')
        spot='trading.spot_upstream_capture'
        factory=_original_head(spot,'_spot_mechanical_explicit_body',compiled)
        observer=_original_head(spot,'_observe_spot_mechanical_call',compiled)
        if (not factory[3].matches(factory[0])or not observer[3].matches(observer[0])):
            raise ValueError('original mechanical role PRE changed')
        function,descriptor=factory[0]()
        compute=roles['_compute_indicators']
        policies=tuple((alias,roles[alias][0],roles[alias][3])
            for alias in ('_ta_rsi','_ta_macd_signal','_ta_atr','_ta_ema'))
        math=dict(function=function,code=function.__code__,namespace=function.__globals__,
            descriptor=descriptor,factory=factory,observer=observer,starts=0,returns=0,
            result=None,invalid=False,caller=(task['caller'][0],task['caller'][3]),
            compute=(compute[0],compute[3]),policies=policies,bars=bars,last_index=last_closed)
        pending=dict(task=task,roles=roles,bars=bars,last_closed=last_closed,mechanical=math,
            bars_snapshot=_public_data(bars),namespace=namespace,caller=task['caller'])
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        if 'mechanical'in task:raise ValueError('one actual original mechanical call per worker task')
        task['mechanical']=math
        return pending
    except Exception as error:
        if isinstance(error, TimeoutError) and deadline is not None and time.monotonic() >= deadline:
            task['losses'].add('original_ohlcv_scan_deadline_during_math_pre')
        else:
            task['losses'].add('original_indicator_math_PRE_unavailable')
        return None


def finish_original_futures_indicator_math(pending,bars,last_closed,result):
    if pending is None:return
    task=pending['task'];frame=inspect.currentframe().f_back;deadline=task.get('scan_deadline')
    try:
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        if (not _actual_head(frame,pending['caller'])or frame.f_locals.get('bars')is not bars
                or bars is not pending['bars']or last_closed!=pending['last_closed']
                or result is not frame.f_locals.get('result')or type(result)is not dict
                or _public_data(bars)!=pending['bars_snapshot']):
            raise ValueError('actual unchanged closed-prefix indicator return required')
        profiles={}
        for alias,row in pending['roles'].items():
            if not row[3].matches(row[0]):raise ValueError('original indicator math POST changed')
            if alias.startswith('_')and pending['namespace'].get(alias)is not row[0]:
                raise ValueError('original indicator math alias POST changed')
            profiles[alias]=dict(module=row[0].__module__,qualname=row[0].__qualname__,manifest_sha256=row[3].sha256)
        math=pending['mechanical']
        if (math is not task.get('mechanical')or math['invalid']or math['starts']!=1
                or math['returns']!=1 or math['result']is not result):
            raise ValueError('one actual original mechanical computation return required')
        compiled={}
        mechanical_profiles=dict(mechanical_body=math['descriptor'])
        for key,role,profile in (
                ('factory','_spot_mechanical_explicit_body','mechanical_body_factory'),
                ('observer','_observe_spot_mechanical_call','mechanical_call_observer')):
            row=math[key];current=_original_head('trading.spot_upstream_capture',role,compiled)
            if (current[0]is not row[0]or current[1]is not row[1]or current[2]is not row[2]
                    or row[2].get(role)is not row[0]or current[3].sha256!=row[3].sha256
                    or not row[3].matches(row[0])):
                raise ValueError('original mechanical role source changed')
            mechanical_profiles[profile]=dict(module=row[0].__module__,qualname=role,
                                               manifest_sha256=row[3].sha256)
        actual,descriptor=math['factory'][0]()
        if (actual is not math['function']or actual.__code__ is not math['code']
                or actual.__globals__ is not math['namespace']or descriptor!=math['descriptor']):
            raise ValueError('original mechanical body source changed')
        profiles['mechanical']=mechanical_profiles
        from trading.original_futures_runtime_capture import _leaf
        outputs={key:_leaf(value)[0]for key,value in result.items()if type(key)is str}
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        # Preserve actual recursively consumed prefix, not just final bars.
        task['math']=dict(bars_object=bars,result_object=result,facts=dict(
            all_returned_rows=pending['bars_snapshot'],last_closed=last_closed,
            recursive_prefix=pending['bars_snapshot'][:last_closed+1],outputs=outputs,source_profiles=profiles))
    except Exception as error:
        if isinstance(error, TimeoutError) and deadline is not None and time.monotonic() >= deadline:
            task['losses'].add('original_ohlcv_scan_deadline_during_math_post')
        else:
            task['losses'].add('original_indicator_math_POST_or_result_unavailable')
    finally:task.pop('mechanical',None)


def _worker_policy_event(owner,frame,event,arg):
    math=owner.get('mechanical')
    if math is not None and frame.f_code is math['code']:
        observer=math['observer']
        try:
            if (observer[0].__code__ is not observer[1]or observer[0].__globals__ is not observer[2]
                    or observer[2].get('_observe_spot_mechanical_call')is not observer[0]
                    or not observer[3].matches(observer[0])):
                raise ValueError('original mechanical observer changed')
            caller=frame.f_back
            if caller is None or caller.f_locals.get('compute_mechanical_entry_features')is not math['function']:
                raise ValueError('actual original mechanical import alias required')
            observer[0](math,frame,'start'if event=='call'else event,arg)
        except Exception:math['invalid']=True
        return
    if event!='return':return
    root=owner['root'];_clone_policy_event(owner,frame,event,arg)
    math_roles=owner.get('math_roles',{})
    if 'closed_index'in math_roles and _frame_is(frame,math_roles['closed_index']):
        caller=_ancestor(frame,root['roles']['indicators'])
        if caller is not None and frame.f_locals.get('bars')is caller.f_locals.get('bars'):
            owner['closed_selection']=(caller.f_locals.get('bars'),arg)
    elif 'compute'in math_roles and _frame_is(frame,math_roles['compute']):
        caller=_ancestor(frame,root['roles']['indicators'])
        if caller is not None and frame.f_locals.get('bars')is caller.f_locals.get('bars'):
            owner['actual_math_return']=arg


def _selected_original_clone_copy_event(owner,frame,event,other_codes):
    """Select only the actual claimed top-level copy; no internal-copy grant.

    Original clone PRE/RETURN/POST and all other watched roles retain full
    checks. The copied market root is bound to its actual direct original
    clone frame, saved Code/Globals and previously registered clone context.
    """
    root=owner.get('root',owner);roles=root['roles'];copy_code=roles['deepcopy'][1]
    parent=frame.f_back
    if frame.f_code is copy_code:
        catalogue=root.get('catalog')
        if(catalogue is None or frame.f_locals.get('x')is not catalogue['markets']or parent is None
                or id(parent)not in owner.get('clone_frames',{})):return False
        return any(parent.f_code is roles[key][1]and parent.f_globals is roles[key][2]
            for key in('tle_clone','screener_clone'))
    if event=='call'and parent is not None and parent.f_code is copy_code:
        return frame.f_code in other_codes
    return True


def _immutable_code_membership_graph(value,byte_limit,node_limit,depth_limit):
    # Conservative retained hash/equality graph charge, not exact heap usage.
    # Strong proof-local refs prevent id reuse; heights preserve alias depth.
    active=set();done={};nodes=0;charge=0
    def visit(item,depth):
        nonlocal nodes,charge
        if depth>depth_limit:return None
        identity=id(item)
        if identity in active:return None
        saved=done.get(identity)
        if saved is not None:
            return saved[1]if depth+saved[1]<=depth_limit else None
        kind=type(item)
        if not any(kind is allowed for allowed in(type(None),type(Ellipsis),bool,int,float,complex,str,bytes,tuple,frozenset,CodeType)):return None
        nodes+=1
        if nodes>node_limit:return None
        charge+=_CODE_GETSIZEOF(item)
        if charge>byte_limit:return None
        if kind is CodeType:
            # CPython's supported constructors build exact localsplus tuples
            # from these var/cell/free names (codeobject.c:588-637).
            # Charge an upper bound for the hidden localsplus tuple as well.
            charge+=sum(_CODE_GETSIZEOF(names)for names in(item.co_varnames,item.co_freevars,item.co_cellvars))
            if charge>byte_limit:return None
            children=(item.co_name,item.co_qualname,item.co_filename,item.co_consts,item.co_names,
                item.co_varnames,item.co_freevars,item.co_cellvars,item.co_code,item.co_linetable,
                item.co_exceptiontable,item.co_argcount,item.co_posonlyargcount,item.co_kwonlyargcount,
                item.co_nlocals,item.co_stacksize,item.co_flags,item.co_firstlineno)
        elif kind is tuple or kind is frozenset:
            if len(item)>node_limit:return None
            children=item
        else:
            done[identity]=(item,0);return 0
        active.add(identity);height=0
        try:
            for child in children:
                child_height=visit(child,depth+1)
                if child_height is None:return None
                height=max(height,child_height+1)
        finally:active.remove(identity)
        done[identity]=(item,height);return height
    return charge if visit(value,0)is not None else None


def _cached_code_membership(code,own_codes,watched_codes,memo,proof):
    same=not memo or(memo['own']is own_codes and memo['watched']is watched_codes)
    if same and memo.get('enabled'):
        saved=memo['entries'].get(id(code))
        if saved is not None and saved[0]is code:return saved[1]
    # Preserve original membership AND original hash/equality failures first.
    member=code in own_codes or code in watched_codes
    if not memo:
        reference_charge=proof((own_codes,watched_codes),2097152,20000,64)
        memo.update(own=own_codes,watched=watched_codes,enabled=reference_charge is not None,
            entries={},bytes=0 if reference_charge is None else reference_charge)
    if not same or not memo['enabled']or type(code)is not CodeType:return member
    if len(memo['entries'])>=1024:return member
    charge=proof(code,65536,2048,64)
    if charge is not None and memo['bytes']+charge+256<=2097152:
        memo['entries'][id(code)]=(code,member);memo['bytes']+=charge+256
    return member


def _install_worker_clone_observer(owner):
    root=owner['root'];previous=sys.getprofile();functions=root['functions']
    if previous is not None and not callable(previous):raise ValueError('original worker profiler unavailable')
    compiled={}
    owner['math_roles']=dict(closed_index=_original_head('trading.ohlcv_validation','validate_recent_ohlcv',compiled),
        compute=_original_head('trading.screener','_compute_indicators',compiled))
    state=dict(active=True,root=owner,previous=previous)
    handler=functions['_worker_policy_event'];clone_handler=functions['_clone_policy_event']
    current=functions['_own_market_current']
    plan_head=functions['_own_market_check_plan'];own_plan=None
    if(plan_head[0].__code__ is plan_head[1]and plan_head[0].__globals__ is plan_head[2]
            and plan_head[2].get('_own_market_check_plan')is plan_head[0]
            and plan_head[0].__defaults__ is None and plan_head[0].__kwdefaults__ is None
            and plan_head[0].__closure__ is None):
        own_plan=plan_head[0](functions)
    membership=functions['_cached_code_membership'];proof=functions['_immutable_code_membership_graph']
    getsize=_CODE_GETSIZEOF;getid=_CODE_ID
    if builtins.id is not getid:raise ValueError('original worker code identity dispatch changed')
    own_codes=frozenset(row[1]for row in functions.values())
    watched_codes=frozenset(row[1]for row in tuple(root['roles'].values())+tuple(owner['math_roles'].values()))
    copy_gate=functions['_selected_original_clone_copy_event'];copy_code=root['roles']['deepcopy'][1]
    copy_other_codes=(own_codes|watched_codes)-{copy_code}
    roster=tuple(functions.values())+tuple(root['roles'].values())+tuple(owner['math_roles'].values())
    if any(type(row[1])is not CodeType or type(row[1].co_name)is not str for row in roster):
        raise ValueError('original worker code name unavailable')
    code_ids={getid(row[1]):row[1]for row in roster}
    prefix_rows={}
    for row in roster:
        code=row[1];key=(code.co_name,code.co_argcount,code.co_posonlyargcount,
            code.co_kwonlyargcount,code.co_flags)
        prefix_rows.setdefault(key,[]).append(row)
    prefix_rows={key:tuple(rows)for key,rows in prefix_rows.items()}
    # Preserve foreign constructor behavior: only use the name fast path
    # when the actually resolved constructor is original; otherwise use old lookup.
    watched_names=(frozenset([key[0]for key in prefix_rows])
        if frozenset is _NAME_FROZENSET_FACTORY else None)
    code_get=code_ids.get;prefix_get=prefix_rows.get
    def observe(frame,event,arg):
        if previous is not None:previous(frame,event,arg)
        if not state.get('active')or event not in('call','return'):return
        owner=state['root'];root=owner['root']
        if(not root.get('active')or owner.get('closed')or owner.get('thread')!=threading.get_ident()):return
        parent=frame.f_back
        if frame.f_code is copy_code or event=='call'and parent is not None and parent.f_code is copy_code:
            if(copy_gate[0].__code__ is not copy_gate[1]or copy_gate[0].__globals__ is not copy_gate[2]
                    or copy_gate[2].get('_selected_original_clone_copy_event')is not copy_gate[0]):
                owner['local_losses'].add('original_copy_gate_actual_alias_changed');return
            if not copy_gate[0](owner,frame,event,copy_other_codes):return
        parent=frame.f_back
        if(builtins.id is not getid or _CODE_ID is not getid
                or type(code_ids)is not dict or type(prefix_rows)is not dict
                or code_get.__self__ is not code_ids or prefix_get.__self__ is not prefix_rows
                or code_get.__name__!='get'or prefix_get.__name__!='get'):
            owner['local_losses'].add('worker_code_identity_dispatch_changed');return
        code=frame.f_code
        mechanical=owner.get('mechanical')
        mechanical_event=mechanical is not None and code is mechanical['code']
        selected=mechanical_event or code_get(getid(code))is code
        if not selected:
            name=code.co_name
            if type(name)is not str:
                owner['local_losses'].add('worker_unknown_code_name_nonexact');return
            if (watched_names is None or type is not _NAME_TYPE_FACTORY
                    or CodeType is not _NAME_CODETYPE_FACTORY or type(code)is not _NAME_CODETYPE_FACTORY
                    or name in watched_names):
                key=(name,code.co_argcount,code.co_posonlyargcount,code.co_kwonlyargcount,code.co_flags)
                selected=prefix_get(key)is not None
        if not selected and event=='call'and parent is not None:
            code=parent.f_code;selected=code_get(getid(code))is code
            if not selected:
                name=code.co_name
                if type(name)is not str:
                    owner['local_losses'].add('worker_unknown_code_name_nonexact');return
                if (watched_names is None or type is not _NAME_TYPE_FACTORY
                        or CodeType is not _NAME_CODETYPE_FACTORY or type(code)is not _NAME_CODETYPE_FACTORY
                        or name in watched_names):
                    key=(name,code.co_argcount,code.co_posonlyargcount,code.co_kwonlyargcount,code.co_flags)
                    selected=prefix_get(key)is not None
        if not selected:return
        # These legacy helpers do not select events. Check them before every
        # relevant handler; unrelated codec frames need only the active selector.
        for name,row in(('_cached_code_membership',membership),('_immutable_code_membership_graph',proof)):
            if(row[0].__code__ is not row[1]or row[0].__globals__ is not row[2]
                    or row[2].get(name)is not row[0]or row[0].__defaults__ is not None
                    or row[0].__kwdefaults__ is not None or row[0].__closure__ is not None):
                owner['local_losses'].add('worker_code_membership_source_changed');return
        if(CodeType is not type(proof[1])or _CODE_GETSIZEOF is not getsize
                or sys.getsizeof is not getsize):
            owner['local_losses'].add('worker_code_membership_dispatch_changed');return
        try:
            if(current[0].__code__ is not current[1]or current[0].__globals__ is not current[2]
                    or not current[0](root['functions'],own_plan)):
                owner['local_losses'].add('worker_actual_helper_alias_changed');return
            # The live _own_market_current above already checked every own
            # helper body/globals/actual alias for this event; keep role/math fresh.
            for row in tuple(root['roles'].values())+tuple(owner['math_roles'].values()):
                if row[0].__code__ is not row[1]or row[0].__globals__ is not row[2]:
                    owner['local_losses'].add('worker_source_actual_body_changed');return
            if event=='call'and not mechanical_event:clone_handler[0](owner,frame,event,arg)
            else:handler[0](owner,frame,event,arg)
        except Exception:owner['local_losses'].add('worker_policy_callback_unavailable')
    state['observer']=observe
    return _set_original_market_profile(state)


"""Actual original parent returns and cache generations; no policy recomputation."""


def _policy_numeric(value):
    # Original consumers accept Real, including pandas' scalar containers.
    # Preserve their actual numeric projection; native raw JSON is separate.
    result,status=_native_leaf(value)
    if status!='known_numeric':raise ValueError('actual finite original policy scalar required')
    return result


def _parent_rows(value):
    if type(value)is dict:return {key:_policy_numeric(item)for key,item in value.items()
        if key in('rsi_15m','rsi_1h','rsi_4h','change_percent','ema_ratio','vol_surge')}
    keys=('rsi_15m','rsi_1h','rsi_4h','change_percent','ema_ratio','vol_surge')
    return {key:_policy_numeric(value.get(key))for key in keys if value.get(key)is not None}


def _scan_policy_event(root,frame,event,arg):
    roles=root['roles'];role=next((key for key,row in roles.items()if _frame_is(frame,row)),None)
    if(frame.f_code is root['regime_fetch_code']and frame.f_globals is roles['regime'][2]
            and frame.f_locals.get('exchange')is root['exchange']):role='regime_fetch'
    if role is None or event not in('call','return'):return
    host=root['host_ref']()
    if _ancestor(frame,roles['scan'],host=host)is None:return
    _clone_policy_event(root,frame,event,arg)
    _ticker_cache_policy_event(root,frame,event,arg)
    if role=='regime_fetch'and event=='return':
        fg=frame.f_locals.get('fg')
        root['regime_producer']=dict(result=arg,ticker=frame.f_locals.get('ticker_24h'),
            bars=frame.f_locals.get('bars'),closed_bars=frame.f_locals.get('closed_bars'),
            raw_percentage=frame.f_locals.get('raw_percentage'),percentage_missing=frame.f_locals.get('percentage_missing'),
            btc_24h=frame.f_locals.get('btc_24h'),btc_7d=frame.f_locals.get('btc_7d'),
            original_vote=frame.f_locals.get('vote'),sentiment_effect_absent=(fg is None or type(fg)is int and 20<fg<65))
        use=root.get('active_regime_use')
        if use is not None and _ancestor(frame,roles['regime'])is use['frame']:
            use['producer']=root['regime_producer']
    elif role=='regime_cache'and event=='return':
        entry=frame.f_locals.get('entry');key=frame.f_locals.get('key')
        current=root.get('actual_regime_cache_write',{}).get(key,entry)
        item=dict(key=key,before=entry,actual_entry=entry,after=current,returned=arg,
            fetch=frame.f_locals.get('fetch_fn'),used_stale=frame.f_locals.get('actual_grace')is not None)
        root['cache_uses'].append(item)
        use=root.get('active_regime_use')
        if use is not None and _ancestor(frame,roles['regime'])is use['frame']:
            use['cache_uses'].append(item)
    elif role=='cache_set'and event=='return':
        parent=_ancestor(frame,roles['regime_cache'])
        if parent is not None and frame.f_locals.get('self')is parent.f_globals.get('_lru'):
            # Observe the original set() argument; never call get() from an
            # observer, because that would mutate original LRU recency.
            key=frame.f_locals.get('key');actual=frame.f_locals.get('value')
            cache=frame.f_locals['self']
            if vars(cache)['_d'].get(key)is actual:
                root.setdefault('actual_regime_cache_write',{})[key]=actual
    elif role=='regime'and event=='return':
        if frame.f_locals.get('exchange')is not root['exchange']:return
        root['regime_result']=arg
        root['regime_projection']=_public_data(arg)
        use=root.get('active_regime_use')
        if use is not None and use['frame']is frame:
            use.update(finished=True,result=arg,calls=tuple(root['calls'][use['call_start']:]))
            root['last_regime_use']=use;root['active_regime_use']=None
    elif role=='regime'and event=='call':
        if frame.f_locals.get('exchange')is not root['exchange']:return
        if root.get('active_regime_use')is not None:
            raise ValueError('one active original regime invocation required')
        use=dict(frame=frame,parent=frame.f_back,start=_MONOTONIC_NS(),
            cache_uses=[],call_start=len(root['calls']),finished=False,result=None,producer=None)
        root['active_regime_use']=use;root['regime_use_start']=use['start']
    elif role=='screener'and event=='return':
        if frame.f_locals.get('exchange')is not root['exchange']:return
        root['screener_result']=arg
    elif role=='quality'and event=='return':
        entry=_ancestor(frame,roles['entry'],host=host)
        if entry is None:return
        original_score=frame.f_locals.get('score')
        if(type(original_score)not in(int,float)or type(getattr(arg,'score',None))not in(int,float)
                or not math.isfinite(original_score)or arg.score!=original_score):
            root['local_losses'].add('actual_quality_constructor_operand_unknown');return
        names=('direction','confidence','rsi_15m','rsi_1h','rsi_4h','change_pct','btc_change_pct',
            'funding_rate_pct','oi_change_pct','spread_pct','regime')
        root['quality'].append(dict(entry_frame=id(entry),result=arg,
            inputs={key:(_public_data(frame.f_locals.get(key))if key in('direction','confidence','regime')
                or frame.f_locals.get(key)is None else _policy_numeric(frame.f_locals.get(key)))for key in names},
            actual_score=_policy_numeric(original_score),original_return=True))
    elif role=='spread'and event=='return':
        entry=_ancestor(frame,roles['entry'],host=host)
        if entry is None:return
        root.setdefault('spread_returns',[]).append(dict(entry_frame=id(entry),
            ticker=frame.f_locals.get('ticker'),value=arg))
    elif role=='top'and event=='return':
        entry=_ancestor(frame,roles['entry'],host=host)
        if entry is not None:root.setdefault('top_returns',[]).append(dict(
            entry_frame=id(entry),book=frame.f_locals.get('order_book'),result=arg))
    elif role=='signal'and event=='return':
        entry=_ancestor(frame,roles['entry'],host=host)
        if entry is not None:
            root.setdefault('signal_returns',[]).append(dict(entry_frame=id(entry),row=frame.f_locals.get('r'),
                result=arg,inputs=dict(direction=frame.f_locals.get('direction'),
                    funding_rate=(None if frame.f_locals.get('funding_rate')is None else
                        _policy_numeric(frame.f_locals.get('funding_rate'))),
                    btc_chg=(None if frame.f_locals.get('btc_chg')is None else
                        _policy_numeric(frame.f_locals.get('btc_chg'))))))


def _install_scan_policy_observer(root):
    functions=root['functions'];previous=sys.getprofile()
    if previous is not None and not callable(previous):
        raise ValueError('original scan profiler owner unavailable')
    state=dict(active=True,root=root,previous=previous)
    event_function=functions['_scan_policy_event'];current=functions['_own_market_current']
    plan_head=functions['_own_market_check_plan'];own_plan=None
    if(plan_head[0].__code__ is plan_head[1]and plan_head[0].__globals__ is plan_head[2]
            and plan_head[2].get('_own_market_check_plan')is plan_head[0]
            and plan_head[0].__defaults__ is None and plan_head[0].__kwdefaults__ is None
            and plan_head[0].__closure__ is None):
        own_plan=plan_head[0](functions)
    own_codes=frozenset(row[1]for row in functions.values())
    production_codes=frozenset(row[1]for row in root['roles'].values())
    copy_gate=functions['_selected_original_clone_copy_event'];copy_code=root['roles']['deepcopy'][1]
    copy_other_codes=(own_codes|production_codes|{root['regime_fetch_code']})-{copy_code}
    # Admit a small, immutable CODE-only table before profiling. Keep the
    # exact historical structural OR on all other identities and all misses.
    seed_get=None;seed_table=None;watched_hashes=None
    pending_admissions=None;native_ref=None
    native_size=_CODE_GETSIZEOF;native_frozen=_NAME_FROZENSET_FACTORY
    native_type=().__class__.__class__
    native_code=(lambda:None).__code__.__class__
    native_function=(lambda:None).__class__
    native_builtin=[].append.__class__
    native_frame=None
    native_id=None
    def plain_keys(mapping):
        for key in mapping:
            if native_type(key) is not ''.__class__:
                return False
        return True

    def inert_hash_graph(code):
        # Count repeated objects too. No extra identity reads are needed.
        pending=[(code,0)]
        nodes=0;charge=0
        scalars=(None.__class__,(...).__class__,False.__class__,(0).__class__,
                 (0.).__class__,(0j).__class__,''.__class__,b''.__class__)
        while pending:
            value,depth=pending.pop()
            kind=native_type(value)
            nodes+=1
            if nodes>1024 or depth>24:return False
            if kind is native_code:
                children=(value.co_name,value.co_consts,value.co_names,
                          value.co_linetable,value.co_exceptiontable)
            elif kind is ().__class__ or kind is native_frozen:
                children=value
            elif native_any(kind is item for item in scalars):
                children=()
            else:
                return False
            charge+=native_size(value)
            if charge>65536 or nodes+pending.__len__()+children.__len__()>1024:return False
            pending.extend((child,depth+1)for child in children)
        return True

    try:
        proof=None
        if (previous is None and own_plan is not None and native_type(functions) is {}.__class__
                and plain_keys(functions)):
            native_frame=_SCAN_FRAME_TYPE
            native_id=_CODE_ID
            proof=functions.get('_immutable_code_membership_graph')
        if (native_type(proof) is ().__class__ and proof.__len__()==4
                and native_type(current) is ().__class__ and current.__len__()==4
                and native_type(proof[0]) is native_function
                and proof[0].__globals__ is proof[2] is current[2]
                and native_type(proof[2]) is {}.__class__ and plain_keys(proof[2])
                and proof[0].__code__ is proof[1]
                and proof[2].get('_immutable_code_membership_graph') is proof[0]
                and proof[0].__defaults__ is None and proof[0].__kwdefaults__ is None
                and proof[0].__closure__ is None
                and native_type(proof[0].__builtins__) is {}.__class__ and plain_keys(proof[0].__builtins__)
                and native_type(native_id) is native_builtin and native_id.__name__=='id'
                and native_id.__self__ is builtins
                and native_type(_CODE_GETSIZEOF) is native_builtin and _CODE_GETSIZEOF.__name__=='getsizeof'
                and _CODE_GETSIZEOF.__self__ is sys and sys.getsizeof is _CODE_GETSIZEOF
                and native_type(builtins) is native_type(sys)
                and native_type(sys.modules) is {}.__class__ and plain_keys(sys.modules)
                and native_type(_NAME_FROZENSET_FACTORY) is native_type
                and native_type(own_codes) is native_type(production_codes) is _NAME_FROZENSET_FACTORY
                and _NAME_FROZENSET_FACTORY.__module__=='builtins' and _NAME_FROZENSET_FACTORY.__name__=='frozenset'
                and _NAME_FROZENSET_FACTORY.__flags__ & ((1<<8)|(1<<9))==1<<8
                and native_type(native_frame) is native_type and native_frame.__name__=='frame'
                and native_frame.__flags__ & ((1<<8)|(1<<9))==1<<8):
            namespace=proof[2]
            builtin_names=proof[0].__builtins__
            native_all=builtin_names.get('all')
            native_any=builtin_names.get('any')
            native_hash=builtin_names.get('hash')
            calls=(('id',native_id),('len',builtin_names.get('len')),('any',builtin_names.get('any')),
                   ('sum',builtin_names.get('sum')),('max',builtin_names.get('max')),
                   ('all',native_all),('hash',native_hash))
            scalars=(('type',native_type),('tuple',().__class__),('set',{0}.__class__),
                     ('frozenset',_NAME_FROZENSET_FACTORY),('bool',False.__class__),('int',(0).__class__),
                     ('float',(0.0).__class__),('complex',(0j).__class__),('str',''.__class__),
                     ('bytes',b''.__class__),('Ellipsis',...))
            if (builtin_names is builtins.__dict__
                    and namespace.get('CodeType') is native_code
                    and namespace.get('_CODE_GETSIZEOF') is _CODE_GETSIZEOF
                    and native_type(native_all) is native_builtin and native_all.__self__ is builtins
                    and native_all.__name__=='all'
                    and native_all(native_type(fn) is native_builtin and fn.__self__ is builtins and fn.__name__==name
                                   for name,fn in calls)
                    and native_all(namespace.get(name,builtin_names.get(name)) is value for name,value in calls+scalars)):
                codec=sys.modules.get('trading.loaded_code_identity')
                if native_type(codec) is native_type(sys):
                    codec_names=codec.__dict__
                    encoder=codec_names.get('_Encoder') if plain_keys(codec_names) else None
                    if native_type(encoder) is native_type and plain_keys(encoder.__dict__):
                        encoder_names=encoder.__dict__
                        seed_functions=(encoder_names.get('digest'),encoder_names.get('_charge'),encoder_names.get('_container'),
                                        codec_names.get('_code_prefix_digest'),codec_names.get('_immutable_code_prefix_charge'))
                        # No admission work or re-proofs run on the event path.
                        if native_all(native_type(fn) is native_function and fn.__globals__ is codec_names
                                      for fn in seed_functions):
                            pending=[fn.__code__ for fn in seed_functions];seeds={}
                            while pending and seeds.__len__()<32:
                                code=pending.pop()
                                if native_id(code) not in seeds:
                                    constants=code.co_consts
                                    if native_type(constants) is not ().__class__ or constants.__len__()>128:
                                        pending.append(code)
                                        break
                                    seeds[native_id(code)]=code
                                    pending.extend(child for child in constants if native_type(child) is native_code)
                            try:
                                if not pending and proof[0]((own_codes,production_codes,().__class__(seeds.values())),2097152,20000,64) is not None:
                                    # Only known negatives without a hash collision.
                                    # Rich comparison and every unknown lookup stay in the observer.
                                    watched_hashes={native_hash(code) for code in own_codes|production_codes}
                                    seed_table={key:code for key,code in seeds.items()
                                                if native_hash(code) not in watched_hashes}
                                    seed_get=seed_table.get
                            except Exception:
                                pass  # Optional proof must leave original dispatch available.
    except Exception:
        seed_get=None

    # The optional admission path uses CPython 3.12.10's original code hash
    # and its exact Localsplus name tuples. Keep the existing table on fallback.
    if seed_get is not None:
        try:
            implementation=sys.implementation
            weakref_module=sys.modules.get('_weakref')
            raw_ref=_RAW_REFERENCE_TYPE
            if (native_type(sys.hexversion) is (0).__class__ and sys.hexversion==0x030c0af0
                    and native_type(implementation) is SimpleNamespace
                    and plain_keys(implementation.__dict__)
                    and native_type(implementation.__dict__.get('name')) is ''.__class__
                    and implementation.__dict__.get('name')=='cpython'
                    and native_type(weakref_module) is native_type(sys) and plain_keys(weakref_module.__dict__)
                    and native_type(raw_ref) is native_type
                    and raw_ref.__flags__ & ((1<<8)|(1<<9))==1<<8
                    and raw_ref.__module__=='weakref' and raw_ref.__name__=='ReferenceType'
                    and weakref_module.__dict__.get('ref') is weakref_module.__dict__.get('ReferenceType') is raw_ref is ref
                    and native_size is _CODE_GETSIZEOF and native_frozen is _NAME_FROZENSET_FACTORY):
                native_ref=raw_ref
                pending_admissions={'PurePath.__hash__','_origin_source_occurrences','_describe'}
        except Exception:
            pass

    def observe(frame,event,arg):
        if previous is not None:previous(frame,event,arg)
        if not state.get('active')or event not in('call','return'):return
        root=state['root']
        if(root['pid'],root['thread'])!=(os.getpid(),threading.get_ident()):return
        parent=frame.f_back
        if frame.f_code is copy_code or event=='call'and parent is not None and parent.f_code is copy_code:
            if(copy_gate[0].__code__ is not copy_gate[1]or copy_gate[0].__globals__ is not copy_gate[2]
                    or copy_gate[2].get('_selected_original_clone_copy_event')is not copy_gate[0]):
                root['local_losses'].add('original_copy_gate_actual_alias_changed');return
            if not copy_gate[0](root,frame,event,copy_other_codes):return
        parent=frame.f_back
        if seed_get is None or native_type(frame) is not native_frame or native_type(event) is not ''.__class__:
            protected=(frame.f_code in own_codes or frame.f_code in production_codes
                or frame.f_code is root['regime_fetch_code']or event=='call'and parent is not None
                and(parent.f_code in own_codes or parent.f_code in production_codes))
        else:
            body=frame.f_code
            body_key=native_id(body)
            saved=seed_get(body_key)
            seeded=saved is body or saved is not None and native_type(saved) is native_ref and saved() is body
            protected=(not seeded and (body in own_codes or body in production_codes))
            protected=protected or body is root['regime_fetch_code']
            if not protected and not seeded and pending_admissions and native_type(body) is native_code:
                role=body.co_qualname
                if native_type(role) is ''.__class__ and role in pending_admissions:
                    pending_admissions.remove(role)
                    try:
                        if inert_hash_graph(body) and native_hash(body) not in watched_hashes:
                            seed_table[body_key]=native_ref(body)
                    except Exception:
                        pass
            if not protected and event=='call' and parent is not None:
                caller=parent.f_code
                saved=seed_get(native_id(caller))
                seeded=saved is caller or saved is not None and native_type(saved) is native_ref and saved() is caller
                protected=(not seeded and (caller in own_codes or caller in production_codes))
        if not protected:return
        try:
            if(current[0].__code__ is not current[1]or current[0].__globals__ is not current[2]
                    or not current[0](root['functions'],own_plan)):
                root['local_losses'].add('scan_actual_helper_alias_changed');return
            for row in root['roles'].values():
                if row[0].__code__ is not row[1]or row[0].__globals__ is not row[2]:
                    root['local_losses'].add('scan_policy_actual_code_changed');return
            if(event_function[0].__code__ is not event_function[1]
                    or event_function[0].__globals__ is not event_function[2]):
                root['local_losses'].add('scan_observer_actual_body_changed');return
            event_function[0](root,frame,event,arg)
        except Exception:root['local_losses'].add('scan_policy_callback_unavailable')
    state['observer']=observe
    return _set_original_market_profile(state)


def _close_scan_policy_observer(state,primary):
    state['active']=False;root=state['root'];interruption=None
    try:
        if sys.getprofile()is state['observer']:sys.setprofile(state['previous'])
        else:root['losses'].add('scan_policy_profiler_owner_changed')
    except Exception:root['losses'].add('scan_policy_profiler_restore_unavailable')
    except BaseException as error:
        if primary is None:interruption=error
        else:
            try:BaseException.add_note(primary,'original scan profiler restore: '+type(error).__name__)
            except BaseException:pass
    finally:state.clear()
    if primary is None and interruption is not None:raise interruption


def record_original_futures_screener_tickers(exchange,tickers):
    root=_SCAN.get()
    if root is None:return
    frame=inspect.currentframe().f_back
    try:
        if time.monotonic() >= root['deadline']:
            raise _MarketPostDeadlineExpired
        if(not _actual_head(frame,root['roles']['screener_body'])
                or frame.f_locals.get('exchange')is not exchange or exchange is not root['exchange']
                or frame.f_locals.get('tickers')is not tickers):
            raise ValueError('actual original screener ticker consumer required')
        matches=[call for call in root['calls']if call[0]is tickers and call[1]['method']=='fetch_tickers']
        if len(matches)!=1:raise ValueError('actual native aggregate ticker identity required')
        _,facts,pair=matches[0]
        node=_emit_native_node(root,'screener_tickers',facts,pairs=(pair,))
        if time.monotonic() >= root['deadline']:
            raise _MarketPostDeadlineExpired
        root['screener_tickers']=dict(result=tickers,node=node)
    except _MarketPostDeadlineExpired:
        _ordinary_loss(root, 'original_screener_ticker_scan_deadline_during_record')
    except Exception:_ordinary_loss(root,'screener_native_aggregate_source_unavailable')


def record_original_futures_regime(exchange,result):
    root=_SCAN.get()
    if root is None:return
    frame=inspect.currentframe().f_back;stage='consumed_return';deadline=root['deadline']
    try:
        if time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        actual_parent=(_actual_head(frame,root['roles']['scan'])
            and frame.f_locals.get('self')is root['host_ref']()and frame.f_locals.get('regime')is result)
        actual_filter=(_actual_head(frame,root['roles']['market_filter'])
            and frame.f_locals.get('exchange')is exchange and frame.f_locals.get('regime_data')is result
            and _ancestor(frame,root['roles']['scan'],host=root['host_ref']())is not None)
        if(not(actual_parent or actual_filter)or exchange is not root['exchange']
                or result is not root.get('regime_result')or type(result)is not dict or result.get('regime')=='UNKNOWN'):
            raise ValueError('actual original consumed BTC regime required')
        service,_=_scope_actor(root)
        _seal_original_market_clones(root,deadline_monotonic=deadline)
        cache=getattr(service,'_market_source_data',None)
        if cache is None:cache={};service._market_source_data=cache
        stage='cache_generation'
        actual=root.get('last_regime_use')
        if(actual is None or not actual['finished']or actual['parent']is not frame
                or not _frame_is(actual['frame'],root['roles']['regime'])or actual['result']is not result):
            raise ValueError('actual current original regime return required')
        uses=[use for use in actual['cache_uses']if use['returned']is not None
            and getattr(use['returned'],'value',None)is result]
        if len(uses)!=1:raise ValueError('one cache return within actual original regime call required')
        use=uses[0];generation=use['after'];old=cache.get('regime')
        stage='native_pair'
        calls=[(facts,pair) for obj,facts,pair in actual['calls']if facts['method']in('fetch_ticker','fetch_ohlcv')
            and facts['arguments'].get('symbol')=='BTC/USDT:USDT']
        if generation is not use['before']and not use['used_stale']:
            if len(calls)!=2:raise ValueError('original BTC ticker/daily producer pair required')
            stage='producer_return'
            producer=actual['producer']
            if producer is None or producer['result']is not result:
                raise ValueError('original regime constructor/cache return join required')
            stage='native_operands'
            if not all(any(obj is producer[key]and facts['method']==method for obj,facts,pair in actual['calls'])
                    for key,method in(('ticker','fetch_ticker'),('bars','fetch_ohlcv'))):
                raise ValueError('actual original regime native operands required')
            payload=dict(result=_public_data(result),calls=[facts for facts,_pair in calls],cache=dict(kind='original_regime_fetch',
                generation_written=True,stale_reuse=False),original_fallback_policy='original_BTC_ticker_else_closed_daily_v1',
                actual_operands=dict(original_native_return_joins=True,original_result_cache_identity=True,
                    closed_bars=_public_data(producer['closed_bars']),
                    actual_btc_24h=_public_data(producer['btc_24h']),actual_btc_7d=_public_data(producer['btc_7d']),
                    actual_vote=_public_data(producer['original_vote']),
                    window='original_native_closed_daily_pair'if producer['percentage_missing']else'original_native_24h_ticker',
                    sentiment_effect_absent=producer['sentiment_effect_absent']))
            node=_emit_market_node(root,'regime',payload,interval=root['functions']['runtime.interval'][0](
                actual['start'],root['before']),pairs=tuple(pair for _facts,pair in calls),carrier=payload,
                deadline_monotonic=deadline)
            cache_node=node
            sentiment_effect_absent=producer['sentiment_effect_absent']
        else:
            stage='hot_cache_ancestry'
            if(old is None or old['generation']is not use['before']or old['result']is not result
                    or generation is not use['before']and not use['used_stale']):
                raise ValueError('unobserved hot regime cache cannot acquire source origin')
            node=_emit_market_node(root,'regime',dict(result=_public_data(result),calls=[],
                cache=dict(kind='original_regime_stale_use'if use['used_stale']else'original_regime_cache_hit',
                    generation_written=False,stale_reuse=use['used_stale'],
                    producer=_node_reference(old['node'],deadline_monotonic=deadline))),
                interval=root['functions']['runtime.interval'][0](actual['start'],root['before']),
                deadline_monotonic=deadline)
            # Original stale policy may replace the wrapper generation. Keep
            # that real new object only after an observed original stale use.
            cache_node=old['node']
            sentiment_effect_absent=old['sentiment_effect_absent']
        if time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired
        cache['regime']=dict(generation=generation,result=result,node=cache_node,
            sentiment_effect_absent=sentiment_effect_absent)
        root['regime_sentiment_effect_absent']=sentiment_effect_absent
        root['regime_node']=node
    except _MarketPostDeadlineExpired:
        _ordinary_loss(root,'original_btc_regime_scan_deadline_during_record')
    except Exception:
        _ordinary_loss(root,'btc_regime_original_cache_or_producer_unavailable')
        _ordinary_loss(root,'btc_regime_stage_'+stage+'_unavailable')


def link_original_futures_market_features(value,frame,feature_token):
    root=_SCAN.get()
    if root is None:return None
    from trading.native_training_qualification import (
        _ORIGINAL_QUOTE_SOURCE_DEADLINE, OriginalQuoteSourceDeadlineExpired,
    )

    deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()

    def check_deadline():
        if deadline is not None and time.monotonic() >= deadline:
            raise _MarketPostDeadlineExpired

    try:
        check_deadline()
        _scope_actor(root)
        check_deadline()
        if(not _actual_head(frame,root['roles']['entry'])or frame.f_locals.get('self')is not root['host_ref']()
                or value['capture'].host is not root['host_ref']()):
            raise ValueError('actual original Raw6 feature consumer required')
        from trading.original_futures_runtime_capture import inspect_original_futures_observation
        check_deadline()
        feature=inspect_original_futures_observation(feature_token).to_native()
        check_deadline()
        row=frame.f_locals.get('r');regime=frame.f_locals.get('regime')
        symbol=feature['symbol'];entry=feature['entry_id'];direction=feature['direction'];links=[];dimensions={}
        native_tickers=root.get('screener_tickers');indicators=root.get('indicator_nodes',{}).get(symbol,{})
        if native_tickers is not None:
            ticker=native_tickers['result'].get(symbol)
            if type(ticker)is dict and _policy_numeric(ticker.get('percentage'))==_policy_numeric(row.get('change_percent')):
                links.append(_node_reference(native_tickers['node']))
                dimensions['change_pct']=dict(known=True,value=_policy_numeric(row.get('change_percent')))
        if root.get('regime_node')is not None and _public_data(regime)==root['regime_projection']:
            links.append(_node_reference(root['regime_node']))
            if frame.f_locals.get('btc_change_input_present')is True:
                dimensions['btc_change_pct']=dict(known=True,value=_policy_numeric(frame.f_locals.get('btc_change_input_raw')))
        indicator_good=len(indicators)==3
        for timeframe,key in(('15m','rsi_15m'),('1h','rsi_1h'),('4h','rsi_4h')):
            check_deadline()
            node=indicators.get(timeframe)
            if node is None:indicator_good=False;continue
            data=node[1]['payload'];native=data.get('native')
            if native is None:
                metadata=node[2]
                if(metadata['sha256']!=data['fragments']['full_sha256']
                        or digest(metadata['full_native'])!=metadata['sha256']):
                    raise ValueError('original fragmented indicator DATA binding differs')
                check_deadline()
                native=metadata['full_native']
            actual=native['math']['outputs'].get('rsi')
            if actual is None or _policy_numeric(row.get(key))!=actual:indicator_good=False
            links.append(_node_reference(node))
        quality=[item for item in root['quality']if item['entry_frame']==id(frame)
            and item['result']is frame.f_locals.get('quality')]
        signal=[item for item in root.get('signal_returns',())if item['entry_frame']==id(frame)and item['row']is row]
        if(len(quality)==1 and len(signal)==1 and frame.f_locals.get('use_llm')is False
                and type(signal[0]['result'])is tuple and signal[0]['result'][0]is True
                and signal[0]['result'][1]==frame.f_locals.get('confidence')and indicator_good
                and 'change_pct'in dimensions and 'btc_change_pct'in dimensions
                and root.get('regime_sentiment_effect_absent')is True):
            q=quality[0]
            for key,operand in(('funding_rate_pct',frame.f_locals.get('funding_rate')),
                    ('oi_change_pct',frame.f_locals.get('oi_change')),('spread_pct',frame.f_locals.get('entry_spread_pct'))):
                if q['inputs'][key]!=operand:raise ValueError('actual quality feature operands changed')
            qnode=_emit_market_node(root,'entry_quality',dict(inputs=q['inputs'],actual_score=q['actual_score'],
                actual_original_return=True,mechanical_signal=_public_data(signal[0]['result']),indicator_sources=links[:]),
                entry=entry,symbol=symbol,direction=direction)
            links.append(_node_reference(qnode));dimensions['score']=dict(known=True,value=q['actual_score'])
        check_deadline()
        spread=_link_original_futures_spread(root,frame,feature)
        if spread is not None:
            links.append(_node_reference(spread));dimensions['spread_bps']=dict(known=True,
                value=_policy_numeric(frame.f_locals['entry_spread_pct'])*100.0)
        check_deadline()
        catalog=_link_original_futures_catalog(root,frame,feature)
        if catalog is not None:links.append(_node_reference(catalog))
        check_deadline()
        payload=dict(feature_observation_id=feature['observation_id'],feature_sha256=digest(feature),
            entry_invocation_id=feature['entry_invocation_id'],sources=links,dimensions=dimensions,
            native_catalog_verified=catalog is not None,cohort='original_FUTURES_mechanical_Binance_UM_v1',
            missing_dimensions=sorted(set(('score','spread_bps','change_pct','btc_change_pct'))-set(dimensions)))
        return _emit_market_node(root,'entry_link',payload,entry=entry,symbol=symbol,direction=direction)
    except Exception as error:
        reason = ('original_market_feature_consumer_deadline'
                  if isinstance(error, (_MarketPostDeadlineExpired, OriginalQuoteSourceDeadlineExpired))
                  else 'original_market_feature_consumer_link_unavailable')
        _ordinary_loss(root,reason)
        value['capture'].counts['failures']+=1
        return None


"""Existing TickerCache worker/future and cache generation capture."""


def original_futures_ticker_data():
    task=_TICKER_TASK.get()
    if task is None:return None
    frame=inspect.currentframe().f_back
    root = task['root']
    role = root['roles']['ticker_get_body']
    local = frame.f_locals
    deadline = task['deadline']
    if (not _frame_is(frame, role) or local.get('self') is not task['cache']
            or local.get('ex') is not task['exchange'] or local.get('symbol_full') != task['symbol']
            or local.get('deadline_monotonic') is not deadline):
        raise ValueError('actual own original TickerCache submission required')
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE,
        _require_quote_source_time, original_quote_source_deadline,
    )
    try:
        with original_quote_source_deadline(deadline):
            if not _actual_head(frame, role):
                raise ValueError('actual own original TickerCache submission required')
            source_deadline = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
            if source_deadline is not None:
                _require_quote_source_time(source_deadline)
    except OriginalQuoteSourceDeadlineExpired:
        _ordinary_loss(root, 'original_entry_ticker_deadline_before_dispatch')
        raise
    return task


def original_futures_ticker_worker(task,exchange,symbol):
    return _TickerWorkerScope(task,exchange,symbol)


class _TickerWorkerScope:
    def __init__(self,task,exchange,symbol):
        self.task=task;self.exchange=exchange;self.symbol=symbol;self.token=None;self.observer=None;self.context=None
    def __enter__(self):
        task=self.task
        if task is None:return None
        from trading.native_training_qualification import (
            OriginalQuoteSourceDeadlineExpired, _require_quote_source_time, original_quote_source_deadline,
        )
        frame=inspect.currentframe().f_back;root=task['root'];get_role=root['roles']['ticker_get_body']
        code=_nested_code(get_role[0],'_owned_fetch');work=task['work']
        parent=frame.f_back;item=parent.f_locals.get('self');function=getattr(item,'fn',None)
        local=frame.f_locals
        if(frame.f_code is not code or frame.f_globals is not get_role[2]
                or not _frame_is(parent,work)or function is None
                or function.__code__ is not code or function.__globals__ is not get_role[2]
                or getattr(item,'args',None)!=()or getattr(item,'kwargs',None)!={}
                or local.get('ex')is not self.exchange or local.get('symbol_full')!=self.symbol
                or task['exchange']is not self.exchange or task['symbol']!=self.symbol or task['started']):
            raise ValueError('original own existing ticker WorkItem required')
        deadline_bound=(local.get('futures_ticker_task') is task
            and local.get('deadline_monotonic') is task['deadline'])
        deadline=task['deadline'] if deadline_bound else None
        try:
            with original_quote_source_deadline(deadline):
                if not _actual_head(parent,work):
                    raise ValueError('original own existing ticker WorkItem required')
                if deadline is not None:_require_quote_source_time(deadline)
                task['started']=True;task['thread']=threading.get_ident();task['active']=True
                task['work_future']=item.future
                task['worker_deadline_bound']=deadline_bound
                task['caller']=(function,code,get_role[2],get_role[3]);task['actor_local']='ex';task['actor']=self.exchange
                self.context=_TICKER_TASK;self.token=self.context.set(task)
                try:
                    self.observer=_install_worker_clone_observer(task)
                except Exception as error:
                    if deadline is not None and type(error) is OriginalQuoteSourceDeadlineExpired:
                        raise
                    task['losses'].add('original_ticker_worker_observer_setup_unavailable')
                if deadline is not None:_require_quote_source_time(deadline)
        except BaseException as primary:
            if self.token is not None:
                task['active']=False
                try:
                    if self.observer is not None:_close_scan_policy_observer(self.observer,primary)
                except BaseException as cleanup:
                    try:BaseException.add_note(primary,'original ticker enter profiler cleanup: '+type(cleanup).__name__)
                    except BaseException:pass
                finally:
                    try:self.context.reset(self.token)
                    except BaseException as cleanup:
                        try:BaseException.add_note(primary,'original ticker enter context cleanup: '+type(cleanup).__name__)
                        except BaseException:pass
                    task.pop('actor',None)
            if deadline is not None and type(primary) is OriginalQuoteSourceDeadlineExpired:
                task['losses'].add('original_entry_ticker_deadline_before_dispatch')
                raise TimeoutError(f'entry ticker deadline expired for {self.symbol}') from primary
            raise
        return task
    def __exit__(self,kind,primary,tb):
        if self.task is None:return False
        self.task['active']=False
        if primary is None:self.task['finished']=True
        try:
            if self.observer is not None:_close_scan_policy_observer(self.observer,primary)
        finally:self.context.reset(self.token)
        return False


def _ticker_cache_policy_event(root,frame,event,arg):
    task=_TICKER_TASK.get()
    if task is None or task.get('root')is not root or threading.get_ident()!=root['thread']:return
    roles=root['roles']
    submit_role=roles.get('ticker_submit')
    if event=='return' and submit_role is not None and _frame_is(frame,submit_role):
        parent=frame.f_back
        if (_frame_is(parent,roles['ticker_get_body'])
                and parent.f_locals.get('self')is task['cache']
                and frame.f_locals.get('pool')is task['cache']._pool
                and frame.f_locals.get('fetch')is parent.f_locals.get('_owned_fetch')
                and frame.f_locals.get('deadline')is task['deadline']
                and parent.f_locals.get('symbol_full')==task['symbol']):
            task['submitted_future']=arg
    elif _frame_is(frame,roles['ticker_store'])and event=='return':
        cache=frame.f_locals.get('self');symbol=frame.f_locals.get('symbol_full')
        if cache is not task['cache']or symbol!=task['symbol']or arg is not True:return
        generation=cache._cache.get(symbol)
        if(type(generation)is tuple and len(generation)==4 and generation[1]is frame.f_locals.get('snapshot')
                and generation[2]is task['exchange']):task['stored_generation']=generation
    elif _frame_is(frame,roles['ticker_get_body'])and event=='return':
        if frame.f_locals.get('self')is not task['cache']:return
        task['get_result']=arg;task['future']=frame.f_locals.get('future')
        if arg is None:
            local=frame.f_locals
            task['get_timeout']=local.get('te')
            if (local.get('deadline_monotonic') is task['deadline']
                    and frame.f_globals.get('_TICKER_CLOCK_NS') is _MONOTONIC_NS
                    and time.monotonic_ns is _MONOTONIC_NS):
                task['get_timeout_ns']=local.get('caught_after_ns')
        task['cached_generation']=frame.f_locals.get('cached')
        task['get_used_stale']=arg is not None and frame.f_locals.get('stale')is arg
        task['get_return_observed']=True
    elif _frame_is(frame,roles['ticker_stale'])and event=='return':
        if (_frame_is(frame.f_back,roles['ticker_get_body'])
                and frame.f_locals.get('self')is task['cache']
                and frame.f_locals.get('symbol_full')==task['symbol']
                and frame.f_locals.get('exchange')is task['exchange']and arg is not None):
            task['stale_generation']=frame.f_locals.get('stale');task['stale_result']=arg
    elif _frame_is(frame,roles['ticker_normalize'])and event=='return':
        task['normalization']=(frame.f_locals.get('ticker'),arg)


def invoke_original_futures_ticker_cache(host,symbol,*,timeout,deadline_monotonic=None,quote_timing=None):
    kwargs = dict(timeout=timeout, critical=False, allow_extended_rate_limit_stale=False)
    if deadline_monotonic is not None:
        kwargs['deadline_monotonic'] = deadline_monotonic
    if quote_timing is not None:
        kwargs['quote_timing'] = quote_timing
    root=_SCAN.get()
    if root is None:
        return host.ticker_cache.get(host.ex,symbol,**kwargs)
    frame=inspect.currentframe().f_back
    from trading.native_training_qualification import (
        OriginalQuoteSourceDeadlineExpired, _ORIGINAL_QUOTE_SOURCE_DEADLINE, original_quote_source_deadline,
    )
    try:
        with original_quote_source_deadline(deadline_monotonic):
            if(not _actual_head(frame,root['roles']['entry_ticker'])or frame.f_locals.get('self')is not host
                    or frame.f_locals.get('symbol_full')!=symbol or frame.f_locals.get('timeout')!=timeout
                    or frame.f_locals.get('quote_timing')is not quote_timing):
                raise ValueError('original entry ticker-cache caller required')
            _scope_actor(root)
            work = _original_head('concurrent.futures.thread', '_WorkItem.run')
            future_result = _original_head('concurrent.futures._base', 'Future.result')
            use_start = _MONOTONIC_NS()
            use_clock = root['functions']['runtime.sample'][0]()
            deadline_monotonic = _ORIGINAL_QUOTE_SOURCE_DEADLINE.get()
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise OriginalQuoteSourceDeadlineExpired('original ticker clock sample deadline expired')
    except OriginalQuoteSourceDeadlineExpired:
        _ordinary_loss(root, 'original_entry_ticker_deadline_before_dispatch')
        raise
    publication_options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
    kwargs.update(publication_options)
    task=dict(root=root,pid=root['pid'],thread=root['thread'],active=False,
        cache=host.ticker_cache,exchange=host.ex,symbol=symbol,started=False,finished=False,
        deadline=deadline_monotonic,dispatch_expired=False,pre_dispatch_aborted=False,
        calls=[],losses=set(),local_losses=set(),clone_uses=[],future=None,get_return_observed=False,
        stored_generation=None,cached_generation=None,stale_generation=None,normalization=None,
        work=work,future_result=future_result)
    context=_TICKER_TASK;token=context.set(task);own_primary=None
    source_token = None
    deferred_clone = False
    try:
        if deadline_monotonic is not None:
            source_token = _ORIGINAL_QUOTE_SOURCE_DEADLINE.set(deadline_monotonic)
        result=host.ticker_cache.get(host.ex,symbol,**kwargs)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        if not task['get_return_observed']or task['get_result']is not result:
            raise ValueError('original actual ticker-cache return required')
        service,_=_scope_actor(root);data=getattr(service,'_market_source_data',None)
        if data is None:data={};service._market_source_data=data
        points=data.get('ticker_points', [])
        if len(points)>64:raise ValueError('bounded original ticker provenance DATA index')
        next_points = None
        generation=task['stored_generation']
        reused=task.get('reused_clone')
        if task['calls']:
            from concurrent.futures._base import FINISHED
            future=task['future'];native_result,facts,pair=task['calls'][0]
            normalization=task['normalization']
            if(len(task['calls'])!=1 or not task['started']or not task['finished']or task['active']
                    or future is None or future._state!=FINISHED or future._exception is not None
                    or task.get('submitted_future')is not future or task['work_future']is not future
                    or future._result is not native_result or normalization is None
                    or normalization[0]is not native_result or normalization[1]is not result
                    or generation is None or generation[2]is not host.ex
                    or task['losses']or task['local_losses']):
                raise ValueError('actual original ticker worker/Future/normalization/store chain required')
            for key in('symbol','bid','ask','last'):
                if canonical(_public_data(native_result.get(key)))!=canonical(_public_data(result.get(key))):
                    raise ValueError('original ticker normalization changed spread operands')
            if reused is not None:
                birth=root['prior_ticker_clone'];attrs=vars(host.ex)
                if (attrs.get('_clone_generation')!=birth.generation or attrs.get('_closed')is not False
                        or attrs.get('_tls')is not birth.local or attrs.get('_base')is not birth.source
                        or birth.slot.get('clone')is not birth.receiver
                        or birth.slot.get('clone_generation')!=birth.generation
                        or birth.source.markets is not birth.original_copy_input
                        or _catalog_snapshot(birth.original_copy_input,
                                             deadline_monotonic=deadline_monotonic)!=root['catalog']['snapshot']):
                    raise ValueError('original ticker clone changed before receipt')
                root['clone_uses'].append(reused)
                _seal_original_market_clones(root, **publication_options)
                if _TICKER_CLONE_BIRTHS.get(service)is birth:
                    del _TICKER_CLONE_BIRTHS[service]
                root['prior_ticker_clone']=None
            node=_emit_native_node(root,'entry_ticker',facts,symbol=symbol,pairs=(pair,),**publication_options)
            next_points = [point for point in points if point['cache']is not task['cache']or point['symbol']!=symbol]
            next_points.append(dict(cache=task['cache'],symbol=symbol,generation=generation,node=node,
                snapshot=_public_data(generation[1],_UNIFIED_KEYS)))
        else:
            used_stale=task['get_used_stale']
            if used_stale:
                if task.get('stale_result')is not result:
                    raise ValueError('actual original stale ticker return required')
                generation=task['stale_generation']
            elif task['future']is None:
                generation=task['cached_generation']
            else:
                raise ValueError('original ticker fetch has no native source chain')
            matches=[point for point in points if point['cache']is task['cache']and point['symbol']==symbol
                and point['generation']is generation and _public_data(generation[1],_UNIFIED_KEYS)==point['snapshot']]
            if len(matches)!=1:raise ValueError('genuine observed original ticker cache generation required')
            original=matches[0]
            if _public_data(result,_UNIFIED_KEYS)!=original['snapshot']:
                raise ValueError('original cache copy changed spread operands')
            node=_emit_market_node(root,'entry_ticker',dict(cache_use=dict(
                original_generation=True,stale=used_stale,
                producer=_node_reference(original['node'],**publication_options)),result=_public_data(result,_UNIFIED_KEYS)),symbol=symbol,
                interval=root['functions']['runtime.interval'][0](use_start,use_clock),**publication_options)
        root['clone_uses'].extend(row for row in task['clone_uses'] if row is not reused)
        try:
            _seal_original_market_clones(root, **publication_options)
        except _MarketPostDeadlineExpired:
            if (task['calls'] and reused is None and 'deferred_ticker_clone' not in root
                and root.get('prior_ticker_clone') is None and service not in _TICKER_CLONE_BIRTHS
                and not root['losses'] and not root['local_losses']):
                catalogue = root.get('catalog')
                offer = task.get('clone_birth_offer')
                if (catalogue is not None and catalogue['bootstrap'] is not None
                        and type(offer) is tuple and len(offer) == 2
                        and offer[0] is task['work_future'] is task['future'] and type(offer[1]) is _TickerCloneBirth):
                    birth = offer[1]
                    pending = [row for row in root['clone_uses'] if 'node' not in row
                               and row.get('startup_bootstrap') is not catalogue['bootstrap']]
                    if len(pending) == 1 and len(task['clone_uses']) == 1 and pending[0] is task['clone_uses'][0]:
                        clone_row = pending[0]
                        wrapper = host.ex
                        attrs = vars(wrapper)
                        worker = birth.thread()
                        if (birth.wrapper is wrapper and worker is not None and worker.is_alive()
                                and attrs.get('_tls') is birth.local and attrs.get('_base') is birth.source
                                and attrs.get('_closed') is False and attrs.get('_clone_generation') == birth.generation
                                and birth.slot.get('clone') is birth.receiver
                                and birth.slot.get('clone_generation') == birth.generation
                                and birth.bootstrap is catalogue['bootstrap'] and birth.receiver is clone_row['clone']
                                and birth.source is clone_row['source'] is catalogue['source']
                                and birth.markets is clone_row['markets'] is birth.receiver.markets
                                and birth.original_copy_input is clone_row['original_copy_input'] is catalogue['markets']
                                and clone_row['catalogue'] is catalogue['node'] and birth.role == clone_row['role']):
                            root['deferred_ticker_clone'] = (clone_row, birth)
                            _ordinary_loss(root, 'original_entry_ticker_capture_deadline_before_clone_seal')
                            deferred_clone = True
            raise
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        snapshot=_public_data(result,_UNIFIED_KEYS)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise _MarketPostDeadlineExpired
        # A retained native fact alone does not qualify a later cache hit.
        if next_points is not None:
            data['ticker_points'] = next_points
        root['entry_tickers'].append(dict(result=result,node=node,symbol=symbol,original_snapshot=snapshot))
        return result
    except _MarketPostDeadlineExpired:
        if not deferred_clone:
            _ordinary_loss(root,'original_entry_ticker_capture_deadline_before_publication')
        raise
    except Exception as error:
        offer=task.get('clone_birth_offer')
        if (type(error)is TimeoutError and error is task.get('get_timeout')
                and task['losses'] <= {'original_entry_ticker_deadline_before_dispatch'}
                and not task['local_losses'] and offer is not None and offer[0]is task['future']):
            root['timed_out_ticker_clone']=offer[1]
        # Reuse the original cache timeout sample rather than sampling a clock
        # in the exception handler. Late work is never licensed by this signal.
        caught_ns=task.get('get_timeout_ns')
        if (type(error)is _TIMEOUT_ERROR and error is task.get('get_timeout')
                and type(deadline_monotonic) is float and task['deadline'] is deadline_monotonic
                and task.get('work_future') is task['future'] and task['future'] is not None
                and type(caught_ns) is int and 0<=caught_ns<2**63
                and caught_ns/1_000_000_000>=deadline_monotonic):
            task['dispatch_expired']=True
        # An ordinary observation loss can preserve only a timely quote.
        if 'result' in locals() and deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            _ordinary_loss(root,'original_entry_ticker_capture_deadline_before_publication')
            raise _MarketPostDeadlineExpired from error
        _ordinary_loss(root,'original_ticker_cache_source_unavailable')
        if 'result'in locals():return result
        raise
    except BaseException as error:own_primary=error;raise
    finally:
        task['active']=False
        try:
            context.reset(token)
            # A late Future cannot publish into this already returned use.
            task['closed']=True
        finally:
            if source_token is not None:
                _ORIGINAL_QUOTE_SOURCE_DEADLINE.reset(source_token)


def _link_original_futures_spread(root,frame,feature):
    if root['scope']['mode']!='LIVE':return None
    symbol=feature['symbol'];ticker=frame.f_locals.get('entry_ticker')
    spread=frame.f_locals.get('entry_spread_pct')
    actual=[item for item in root.get('spread_returns',())if item['entry_frame']==id(frame)
        and item['ticker']is ticker and item['value']==spread]
    if len(actual)!=1 or type(spread)not in(int,float)or type(spread)is bool or not math.isfinite(spread):return None
    prior=[item for item in root['entry_tickers']if item['symbol']==symbol]
    if not prior:return None
    source=prior[-1];links=[_node_reference(source['node'])];kind='original_native_ticker'
    if source['result']is not ticker:
        book=frame.f_locals.get('ob');top=frame.f_locals.get('top')
        calls=[(facts,pair) for result,facts,pair in root['calls']if result is book and facts['method']=='fetch_order_book']
        if len(calls)!=1 or type(top)is not tuple or len(top)!=2:return None
        if not any(item['entry_frame']==id(frame)and item['book']is book and item['result']is top
                for item in root.get('top_returns',())):return None
        if(type(ticker)is not dict or ticker.get('bid')!=top[0]or ticker.get('ask')!=top[1]):return None
        node=_emit_native_node(root,'entry_order_book',calls[0][0],entry=feature['entry_id'],symbol=symbol,
            direction=feature['direction'],pairs=(calls[0][1],))
        links.append(_node_reference(node));kind='original_native_book_fallback'
    elif _public_data(ticker,_UNIFIED_KEYS)!=source['original_snapshot']:return None
    return _emit_market_node(root,'entry_ticker',dict(actual_spread_pct=spread,
        actual_spread_bps=spread*100.0,conversion='original_percent_times_100_once',
        kind=kind,sources=links,actual_original_spread_return=True,
        bid=_public_data(ticker.get('bid')),ask=_public_data(ticker.get('ask'))),
        entry=feature['entry_id'],symbol=symbol,direction=feature['direction'])


"""Closed native market observation schema and fresh reader profiles."""


def _market_json(value,depth=0):
    stack = [(depth, (value,).__iter__())]
    while stack:
        level, siblings = stack[-1]
        for item in siblings:
            if level > 24:
                raise ValueError('bounded original market DATA nesting')
            if item is None:
                continue
            kind = type(item)
            if kind in (bool, str, int) or kind is float and math.isfinite(item):
                continue
            if kind is list:
                if len(item) > 8192:
                    raise ValueError('bounded original market DATA rows')
                children = item
            elif kind is dict:
                if len(item) > 8192:
                    raise ValueError('bounded canonical original market DATA keys')
                if any is _ORIGINAL_ANY and type is _NAME_TYPE_FACTORY and str is _OWN_PLAN_STR:
                    # The scan observer sees every suspension of a key generator.
                    for key in item:
                        if type(key) is not str:
                            raise ValueError('bounded canonical original market DATA keys')
                elif any(type(key) is not str for key in item):
                    raise ValueError('bounded canonical original market DATA keys')
                children = item.values()
            else:
                raise ValueError('closed finite original market JSON DATA required')
            stack.append((level + 1, children.__iter__()))
            break
        else:
            stack.pop()


def _market_profile(profiles):
    for value in profiles.values():
        if (type(value) is not dict or set(value) != {'module', 'qualname', 'manifest_sha256'}
                or type(value['module']) is not str or type(value['qualname']) is not str):
            raise ValueError('closed original market source profile required')
        from trading.native_finance_receipt_contract import _hex
        _hex(value['manifest_sha256'])


def _market_source_ref(value):
    from trading.native_finance_receipt_contract import _hex
    if type(value)is not dict or set(value)!={'observation_id','sha256','phase'}or value['phase']not in _PHASES:
        raise ValueError('closed original market source reference required')
    _hex(value['observation_id'],32);_hex(value['sha256'])


def validate_original_futures_market_source(value):
    from trading.native_finance_receipt_contract import _shape,_scope,_text,_hex,_clock
    _shape(value,('schema_version','kind','observation_id','invocation_id','context_request_sha256',
        'scope','entry_id','symbol','direction','scan_id','phase','source_profiles','observed_interval',
        'payload','reason_codes','verification_flags'))
    if type(value['schema_version'])is not int or value['schema_version']!=1 or value['kind']!=_MARKET_KIND:
        raise ValueError('closed original FUTURES market observation required')
    _hex(value['observation_id'],32);_hex(value['context_request_sha256']);_hex(value['scan_id'],32)
    _text(value['invocation_id'],256);_scope(value['scope'])
    if value['scope']['bot']!='FUTURES'or value['scope']['market_type']!='swap':
        raise ValueError('original FUTURES swap market scope required')
    _text(value['entry_id'],64,nullable=True);_text(value['symbol'],80,nullable=True)
    if value['direction']not in(None,'LONG','SHORT')or(value['entry_id']is None)!=(value['direction']is None):
        raise ValueError('exact original producer or entry market subject required')
    if value['verification_flags']!=_FALSE or any(type(v)is not bool or v for v in value['verification_flags'].values()):
        raise ValueError('market observation cannot grant financial/source authority')
    if value['phase']not in _PHASES:raise ValueError('closed original FUTURES market phase required')
    if type(value['source_profiles'])is not dict or not value['source_profiles']or len(value['source_profiles'])>256:
        raise ValueError('bounded original market source profile roster')
    _market_profile(value['source_profiles'])
    interval=value['observed_interval']
    _shape(interval,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after'))
    if(any(type(interval[key])is not int or interval[key]<0 for key in('monotonic_before_ns','monotonic_after_ns'))
            or interval['monotonic_after_ns']<interval['monotonic_before_ns']):
        raise ValueError('actual ordered original market source span required')
    _clock(interval['clock_before']);_clock(interval['clock_after'])
    reasons=value['reason_codes']
    if type(reasons)is not list or len(reasons)>64 or reasons!=sorted(set(reasons))or any(type(x)is not str or len(x)>128 for x in reasons):
        raise ValueError('bounded canonical original market reason codes')
    payload=value['payload'];_market_json(payload)
    if type(payload)is not dict:raise ValueError('closed original market payload required')
    if value['phase']=='fragment':
        fields=('manifest_id','index','count','full_sha256','full_bytes')
        compressed='encoding'in payload
        _shape(payload,fields+(('encoding','zlib_base64') if compressed else ('utf8_hex',)))
        _hex(payload['manifest_id'],32);_hex(payload['full_sha256'])
        if(type(payload['index'])is not int or type(payload['count'])is not int
                or not 0<=payload['index']<payload['count']<=64
                or type(payload['full_bytes'])is not int or not 131072<payload['full_bytes']<=2097152):
            raise ValueError('bounded exact original source fragment required')
        chunk=payload['zlib_base64' if compressed else 'utf8_hex']
        if type(chunk)is not str or not 0<len(chunk)<=65536:
            raise ValueError('bounded exact original source fragment required')
        if compressed:
            import binascii
            if payload['encoding']!='zlib-base64-v1':
                raise ValueError('known original native fragment encoding required')
            packed=_native_fragment_codec(binascii,'a2b_base64')(chunk,strict_mode=True)
            if not packed or _native_fragment_codec(binascii,'b2a_base64')(packed,newline=False).decode('ascii')!=chunk:
                raise ValueError('canonical original native fragment Base64 required')
        elif len(chunk)%2 or chunk.strip('0123456789abcdef'):
            raise ValueError('bounded exact original source fragment required')
    elif value['phase']=='entry_link':
        _shape(payload,('feature_observation_id','feature_sha256','entry_invocation_id','sources','dimensions',
            'native_catalog_verified','cohort','missing_dimensions'))
        _hex(payload['feature_observation_id'],32);_hex(payload['feature_sha256']);_text(payload['entry_invocation_id'],256)
        if value['entry_id']is None or type(payload['sources'])is not list or not 1<=len(payload['sources'])<=128:
            raise ValueError('actual bounded original entry consumer DAG required')
        for item in payload['sources']:_market_source_ref(item)
        if(type(payload['dimensions'])is not dict or set(payload['dimensions'])-{'score','spread_bps','change_pct','btc_change_pct'}
                or type(payload['native_catalog_verified'])is not bool
                or payload['cohort']!='original_FUTURES_mechanical_Binance_UM_v1'):
            raise ValueError('closed original market feature projection cohort required')
        for item in payload['dimensions'].values():
            _shape(item,('known','value'))
            if item['known']is not True or type(item['value'])not in(int,float)or not math.isfinite(item['value']):
                raise ValueError('actual finite original market feature projection required')
        if payload['missing_dimensions']!=sorted({'score','spread_bps','change_pct','btc_change_pct'}-set(payload['dimensions'])):
            raise ValueError('exact original missing feature roster required')
    elif 'native'in payload:
        _shape(payload,('native','fragments'))
        if(payload['native']is None)==(payload['fragments']is None):
            raise ValueError('one original native body or complete fragment manifest required')
        if payload['fragments']is not None:
            manifest=payload['fragments']
            fields=('manifest_id','count','full_sha256','full_bytes','parts')
            if type(manifest)is dict and 'encoding'in manifest:
                _shape(manifest,fields+('encoding',))
                if manifest['encoding']!='zlib-base64-v1':
                    raise ValueError('known original native fragment encoding required')
            else:
                _shape(manifest,fields)
            _hex(manifest['manifest_id'],32);_hex(manifest['full_sha256'])
            if(type(manifest['count'])is not int or not 1<=manifest['count']<=64
                    or type(manifest['full_bytes'])is not int or not 131072<manifest['full_bytes']<=2097152
                    or type(manifest['parts'])is not list or len(manifest['parts'])!=manifest['count']):
                raise ValueError('bounded complete original native manifest required')
            for index,part in enumerate(manifest['parts']):
                _shape(part,('observation_id','sha256','index'));_hex(part['observation_id'],32);_hex(part['sha256'])
                if type(part['index'])is not int or part['index']!=index:raise ValueError('ordered original native fragments required')
    elif value['phase']=='regime':
        _shape(payload,('result','calls','cache','original_fallback_policy','actual_operands')if 'original_fallback_policy'in payload else('result','calls','cache'))
    elif value['phase']=='catalog':
        _shape(payload,('consumer_symbol','original_market','producer','clone_sources','actual_base_market_identity',
            'actual_original_clone_copy_count','wire_catalogue_authority_verified'))
        _market_source_ref(payload['producer'])
        if payload['actual_base_market_identity']is not True or payload['wire_catalogue_authority_verified']is not False:
            raise ValueError('actual original catalogue DATA join required')
    elif value['phase']=='clone':
        _shape(payload,('producer','original_clone_policy','actual_constructor_type_match',
            'original_deepcopy_input_identity','actual_copy_output_consumed',
            'actual_clone_market_output','original_catalogue_typed_values_equal'))
        _market_source_ref(payload['producer'])
        if payload['original_clone_policy']not in('tle_clone','screener_clone')or any(
                payload[key]is not True for key in('actual_constructor_type_match','original_deepcopy_input_identity',
                'actual_copy_output_consumed','actual_clone_market_output','original_catalogue_typed_values_equal')):
            raise ValueError('original native clone transition required')
    elif value['phase']=='entry_ticker':
        if 'cache_use'in payload:_shape(payload,('cache_use','result'))
        else:_shape(payload,('actual_spread_pct','actual_spread_bps','conversion','kind','sources',
            'actual_original_spread_return','bid','ask'))
    elif value['phase']=='entry_quality':
        _shape(payload,('inputs','actual_score','actual_original_return','mechanical_signal','indicator_sources'))
    else:raise ValueError('closed original native market phase payload required')
    if len(canonical(value))>2097152:raise ValueError('original market observation byte limit')
    return value


def original_futures_market_profiles_current(profiles):
    """Fresh bounded reader check; code-only decoder descriptor stays explicit."""
    from core.original_spot_preentry_reader import _profiles_current
    from trading.native_training_qualification import _origin
    # Existing decoder/core/trading/native-SDK profile semantics are reused.
    # Only these actually consumed additional Python roles are admitted; no
    # generic stdlib or bot_utils source-directory wildcard is introduced.
    additional=frozenset((
        ('urllib.parse','quote_plus'),('urllib.parse','quote'),('urllib.parse','quote_from_bytes'),
        ('bot_utils.ticker_cache','TickerCache.get'),('bot_utils.ticker_cache','TickerCache._get'),
        ('bot_utils.ticker_cache','TickerCache._store'),('bot_utils.ticker_cache','TickerCache._stale'),
        ('bot_utils.ticker_cache','_submit_ticker'),
        ('bot_utils.deadline_executor','submit_before_deadline'),
        ('bot_utils.ticker_cache','_normalize_ticker_price'),
        ('bot_utils.thread_exchange','_build_clone'),('bot_utils.thread_exchange','ThreadLocalExchange._get_clone'),
        ('bot_utils.thread_exchange','ThreadLocalExchange.__getattr__'),
        ('bot_utils.indicators','rsi'),('bot_utils.indicators','macd_signal'),
        ('bot_utils.indicators','atr'),('bot_utils.indicators','ema'),('copy','deepcopy'),
        ('bot_utils.circuit_breaker','extract_valid_top_of_book'),('bot_utils.circuit_breaker','has_valid_spread_quotes'),
        ('bot_utils.funding_schedule','_bitget_transport_role'),
        ('concurrent.futures.thread','ThreadPoolExecutor.submit'),
        ('concurrent.futures.thread','_WorkItem.run'),('concurrent.futures._base','Future.result')))
    pending=[profiles];compiled={};ordinary=[];identity=None
    encoder_roles=frozenset(('trading.loaded_code_identity',name)for name in(
        '_Encoder.__init__','_Encoder._charge','_Encoder.digest','_Encoder._container','_python_identity'))
    while pending:
        value=pending.pop()
        if type(value)is dict:
            if set(value)=={'module','qualname','manifest_sha256'}:
                role=(value['module'],value['qualname'])
                if role in encoder_roles:
                    if identity is None:
                        factory,_=_origin(__name__,'_native_identity_encoder_sources',compiled=compiled)
                        current,_=_origin(__name__,'_native_identity_encoder_current',compiled=compiled)
                        if(globals().get('_native_identity_encoder_sources')is not factory
                                or globals().get('_native_identity_encoder_current')is not current):return False
                        identity=factory(compiled)
                        if not current(identity):return False
                    matches=[row for row in identity['heads'].values()
                        if(row[0].__module__,row[0].__qualname__)==role]
                    if len(matches)!=1 or matches[0][3].sha256!=value['manifest_sha256']:return False
                elif role==('ccxt.binance','binance.safe_market'):
                    fixed,_=_origin('bot_utils.funding_schedule','_bitget_transport_role',compiled=compiled)
                    _,manifest=fixed(*role,compiled=compiled)
                    if manifest!=value['manifest_sha256']:return False
                elif role in additional:
                    _,binding=_origin(*role,compiled=compiled)
                    if binding.sha256!=value['manifest_sha256']:return False
                else:ordinary.append(value)
            elif value.get('kind')=='closed_original_urllib_urlencode_default_ref_v3':
                helper,binding=_origin(__name__,'_participant_urllib_reader_current',compiled=compiled)
                if helper is not _participant_urllib_reader_current or not helper(value)or not binding.matches(helper):return False
            elif type(value.get('kind'))is str and value['kind']=='closed_original_sdk_cookie_clear_all_v3':
                head=globals().get('_cookie_clear_reader_current')
                if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                        or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_cookie_clear_reader_current'
                        or head.__name__!='_cookie_clear_reader_current'or head.__globals__ is not globals()):return False
                helper,binding=_origin(__name__,'_cookie_clear_reader_current',compiled=compiled)
                if helper is not head or not helper(value)or not binding.matches(helper):return False
            elif type(value.get('kind'))is str and value['kind']=='closed_original_disabled_sdk_debug_v3':
                head=globals().get('_disabled_debug_reader_current')
                if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                        or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_disabled_debug_reader_current'
                        or head.__name__!='_disabled_debug_reader_current'or head.__globals__ is not globals()):return False
                helper,binding=_origin(__name__,'_disabled_debug_reader_current',compiled=compiled)
                if helper is not head or not helper(value)or not binding.matches(helper):return False
            elif type(value.get('kind'))is str and value['kind']=='closed_original_session_header_mapping_v3':
                head=globals().get('_header_mapping_reader_current')
                if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                        or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_header_mapping_reader_current'
                        or head.__name__!='_header_mapping_reader_current'or head.__globals__ is not globals()):return False
                helper,binding=_origin(__name__,'_header_mapping_reader_current',compiled=compiled)
                if helper is not head or not helper(value)or not binding.matches(helper):return False
            elif type(value.get('kind'))is str and value['kind']=='closed_original_requests_header_parent_v3':
                head=globals().get('_requests_mapping_reader_current')
                if(type(head)is not FunctionType or type(head.__module__)is not str or type(head.__qualname__)is not str
                        or type(head.__name__)is not str or head.__module__!=__name__ or head.__qualname__!='_requests_mapping_reader_current'
                        or head.__name__!='_requests_mapping_reader_current'or head.__globals__ is not globals()):return False
                helper,binding=_origin(__name__,'_requests_mapping_reader_current',compiled=compiled)
                if helper is not head or not helper(value)or not binding.matches(helper):return False
            elif 'mechanical_body'in value:
                if set(value)!={'mechanical_body','mechanical_body_factory','mechanical_call_observer'}:return False
                ordinary.append(value)
            elif 'decode_code'in value or 'native_whitespace_default_pattern'in value:
                ordinary.append(value)
            else:pending.extend(value.values())
        elif type(value)is list:pending.extend(value)
    return _profiles_current(ordinary,compiled=compiled)


def _market_reference_dependencies(body, *, deadline_monotonic=None):
    from trading.native_training_qualification import _require_quote_source_time

    pending=[body['payload']];result=[]
    while pending:
        if deadline_monotonic is not None:_require_quote_source_time(deadline_monotonic)
        item=pending.pop()
        if type(item)is dict:
            if set(item)=={'observation_id','sha256','phase'}:
                _market_source_ref(item);result.append(item)
            elif set(item)=={'observation_id','sha256','index'}:
                result.append(dict(observation_id=item['observation_id'],sha256=item['sha256'],phase='fragment'))
            else:pending.extend(item.values())
        elif type(item)is list:pending.extend(item)
    if deadline_monotonic is not None:_require_quote_source_time(deadline_monotonic)
    if len(result)>128:raise ValueError('bounded original selected source dependency edges')
    return result

_DEBUG_PROPERTY=builtins.property
_register_futures_market_capture(sys.modules[__name__])
