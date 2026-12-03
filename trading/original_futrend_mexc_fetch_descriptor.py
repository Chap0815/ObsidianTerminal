"""MEXC fetch-order source and transport descriptor; no receipt authority."""
import ast
import inspect
import sys
from hashlib import sha256
from pathlib import Path
from types import FunctionType, MethodType, ModuleType

# The actual Precise functions resolve these builtin names at runtime.
_PIN_BUILTINS = sys.modules['builtins']
_PIN_OBJECT = object
_PRECISE_BUILTINS = (('str',str),('int',int),('len',len),('abs',abs),
                     ('list',list),('range',range),('divmod',divmod))


def inspect_mexc_entry_fetch_descriptor(exchange, native, symbol, *, previous=None):
    """Bind a genuine existing MEXC fetch receiver and transport; issue no request."""
    from trading.native_training_qualification import _origin
    from importlib import import_module
    mexc_module=import_module('ccxt.mexc')
    from trading.original_persistence_receipts import canonical
    if type(symbol) is not str or not 0 < len(symbol) <= 64 or type(native) is not MethodType:
        raise ValueError('actual MEXC bound fetch and symbol required')
    matcher,mb=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    codec=sys.modules.get('trading.loaded_code_identity')
    if type(codec) is not ModuleType:raise ValueError('original matcher module unavailable')
    ns=vars(codec);klass=ns.get('FrozenFunction');mc=matcher.__code__;mg=matcher.__globals__
    if (type(klass) is not type or vars(klass).get('matches') is not matcher
            or mg is not ns or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
            or matcher.__closure__ is not None):raise ValueError('original matcher changed')
    def checked(binding,fn):
        if (sys.modules.get('trading.loaded_code_identity') is not codec or vars(codec) is not mg
                or mg.get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
                or matcher.__code__ is not mc or matcher.__globals__ is not mg
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None or type(binding) is not klass):
            raise ValueError('original matcher changed before call')
        return matcher(binding,fn)
    # Check the original helper bodies immediately before using them. Their
    # returned objects remain private PRE/POST state, never serialized authority.
    helpers={}
    for key,mod,name in (
        ('receiver','trading.original_futures_public_capture','_source_receiver'),
        ('transport','trading.original_futures_public_capture','_source_transport'),
        ('https','bot_utils.funding_schedule','_bitget_transport'),
        ('https_role','bot_utils.funding_schedule','_bitget_transport_role'),
        ('router','trading.spot_cash_native_collect','_receiver'),
        ('same_lease','trading.spot_cash_native_collect','_same_lease')):
        fn,binding=_origin(mod,name)
        module=sys.modules.get(mod)
        if type(module) is not ModuleType or vars(module).get(name) is not fn or not checked(binding,fn):
            raise ValueError('original fetch source helper required')
        helpers[key]=(fn,binding,module,name)
    def call(key,*args,**kwargs):
        fn,binding,module,name=helpers[key]
        if sys.modules.get(module.__name__) is not module or vars(module).get(name) is not fn or not checked(binding,fn):
            raise ValueError('original fetch helper changed before call')
        return fn(*args,**kwargs)
    receiver,local,generation,receiver_fn,receiver_sha=call('receiver',exchange)
    routed,router,router_profiles=call('router',exchange)
    if (type(receiver) is not mexc_module.mexc or routed is not receiver or native.__self__ is not receiver):
        raise ValueError('actual existing MEXC receiver required')
    if helpers['https'][0].__globals__.get('_bitget_transport_role') is not helpers['https_role'][0]:
        raise ValueError('original HTTPS role dispatch required')
    transport=call('transport',receiver,previous=None if previous is None else previous['transport'])
    https=call('https',receiver,previous=None if previous is None else previous['https'])
    markets=inspect.getattr_static(receiver,'markets',None)
    if type(markets) is not dict:raise ValueError('actual MEXC markets required')
    markets_by_id=inspect.getattr_static(receiver,'markets_by_id',None)
    if type(markets_by_id) is not dict or not markets_by_id:
        raise ValueError('original warm MEXC market index required')
    market=markets.get(symbol)
    if (type(market) is not dict or market.get('symbol')!=symbol or type(market.get('id')) is not str
            or not 0<len(market['id'])<=80 or market.get('swap') is not True
            or market.get('contract') is not True or market.get('spot') is not False):
        raise ValueError('actual MEXC swap market required')
    # Bind the actual fetch parser and its direct method-dispatch dependencies.
    # No output value or private order is inspected or retained here.
    parser_specs={
        **{name:('ccxt.mexc','mexc.'+name) for name in ('fetch_order','parse_order','parse_order_side','parse_order_type','parse_order_status','parse_order_time_in_force','get_tif_from_raw_order_type','parse_trade')},
        **{name:('ccxt.base.exchange','Exchange.'+name) for name in ('safe_order','safe_string','safe_string_2','safe_integer','safe_integer_n','safe_number','safe_number_2','safe_value','safe_market','parse_number','iso8601','extend','market','load_markets','deep_extend','omit_zero','parse_trades','parse_trades_helper','reduce_fees_by_currency','safe_bool','safe_dict','safe_list','safe_currency_code','safe_market_structure','safe_currency','array_concat','is_dictionary','common_currency_code','safe_currency_structure','filter_by_symbol_since_limit','parse_ws_trade','sort_by_2','to_array','filter_by_value_since_limit','create_ccxt_trade_id','safe_integer_2','safe_trade','safe_value_2','array_slice','filter_by_limit','value_is_defined','parsed_fee_and_fees','parse_fee_numeric')},
    }
    parser={};parser_bindings={};parser_profiles={}
    for name,(mod,path) in parser_specs.items():
        fn,binding=_origin(mod,path)
        actual=inspect.getattr_static(receiver,name,None)
        if type(actual) is staticmethod:actual=actual.__func__
        if actual is not fn or not checked(binding,fn):raise ValueError('actual MEXC fetch parser dispatch changed')
        parser[name]=fn;parser_bindings[name]=binding;parser_profiles[name]=binding.sha256
    number_to_string,number_binding=_origin('ccxt.base.decimal_to_precision','number_to_string')
    if (inspect.getattr_static(receiver,'number_to_string',None) is not number_to_string
            or not checked(number_binding,number_to_string)):
        raise ValueError('actual MEXC number-to-string dispatch changed')
    reduce_fees=inspect.getattr_static(receiver,'reduceFees',None)
    if type(reduce_fees) is not bool:
        raise ValueError('actual MEXC fee reduction mode required')
    parser['number_to_string']=number_to_string;parser_bindings['number_to_string']=number_binding
    parser_profiles['number_to_string']=number_binding.sha256
    # Precise is called both by MEXC.parse_order and Exchange.safe_order.
    # These are normal/static methods in the installed 4.5.64 source; each
    # source, descriptor, defaults and globals are checked again at POST.
    precise_module=sys.modules.get('ccxt.base.precise')
    exchange_module=sys.modules.get('ccxt.base.exchange')
    if type(precise_module) is not ModuleType or type(exchange_module) is not ModuleType:
        raise ValueError('original Precise modules required')
    precise=vars(precise_module).get('Precise')
    if (type(precise) is not type or precise.__module__!='ccxt.base.precise'
            or precise.__name__!='Precise' or vars(mexc_module).get('Precise') is not precise
            or vars(exchange_module).get('Precise') is not precise
            or sys.modules.get('builtins') is not _PIN_BUILTINS
            or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT
            or precise.__bases__!=(_PIN_OBJECT,) or precise.__new__ is not _PIN_OBJECT.__new__
            or precise.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or precise.__setattr__ is not _PIN_OBJECT.__setattr__
            or any(name in vars(precise) for name in ('integer','decimals','base'))):
        raise ValueError('original Precise class and aliases required')
    precise_names=('__init__','__str__','reduce','mul','div','add','sub','gt','equals',
        'string_mul','string_div','string_add','string_sub','string_equals','string_gt')
    precise_globals=vars(precise_module);builtin_globals=vars(_PIN_BUILTINS)
    for name,original in _PRECISE_BUILTINS:
        if builtin_globals.get(name) is not original or precise_globals.get(name,original) is not original:
            raise ValueError('original Precise builtin dispatch required')
    precise_functions={};precise_bindings={};precise_profiles={}
    for name in precise_names:
        fn,binding=_origin('ccxt.base.precise','Precise.'+name)
        actual=vars(precise).get(name)
        if type(actual) is staticmethod:actual=actual.__func__
        if (actual is not fn or fn.__builtins__ is not builtin_globals
                or not checked(binding,fn)):raise ValueError('original Precise dispatch changed')
        precise_functions[name]=fn;precise_bindings[name]=binding;precise_profiles[name]=binding.sha256
    # fetch_order calls load_markets() without operands. Reject changed
    # reload/default params before an unbound cold-market branch is possible.
    defaults=parser['load_markets'].__defaults__
    if (type(defaults) is not tuple or len(defaults)!=2 or defaults[0] is not False
            or type(defaults[1]) is not dict or defaults[1]):
        raise ValueError('original warm load_markets defaults required')
    if native.__func__ is not parser['fetch_order'] or inspect.getattr_static(receiver,'number',None) is not float:
        raise ValueError('actual MEXC fetch or numeric dispatch changed')
    ctor,cb=_origin('ccxt.base.types','Entry.__init__');getter,gb=_origin('ccxt.base.types','Entry.__get__')
    entry_class=ctor.__globals__.get('Entry')
    if (type(entry_class) is not type or vars(entry_class).get('__init__') is not ctor
            or vars(entry_class).get('__get__') is not getter):raise ValueError('original Entry class required')
    name='contractPrivateGetOrderGetOrderId'
    snake='contract_private_get_order_get_order_id'
    module=sys.modules.get('ccxt.abstract.mexc')
    if type(module) is not ModuleType:raise ValueError('original MEXC Entry module required')
    owner=vars(module).get('ImplicitAPI')
    if (type(owner) is not type or owner.__module__!='ccxt.abstract.mexc' or owner.__name__!='ImplicitAPI'
            or owner not in type(receiver).__mro__ or vars(module).get('Entry') is not entry_class):
        raise ValueError('original MEXC Entry owner required')
    descriptor=vars(owner).get(snake)
    if type(descriptor) is not entry_class or vars(owner).get(name) is not descriptor:
        raise ValueError('original MEXC Entry descriptor and aliases required')
    path=Path(module.__file__).resolve(strict=True)
    with path.open('rb') as f: raw=f.read(2*1024*1024+1)
    if len(raw)>2*1024*1024:raise ValueError('MEXC Entry source too large')
    classes=[x for x in ast.parse(raw).body if type(x) is ast.ClassDef and x.name=='ImplicitAPI']
    if len(classes)!=1:raise ValueError('unique MEXC Entry class required')
    calls=[x.value for x in classes[0].body if type(x) is ast.Assign
        and any(type(t) is ast.Name and t.id==name for t in x.targets)]
    metadata=['order/get/{order_id}',['contract','private'],'GET',{'cost':2}]
    if (len(calls)!=1 or type(calls[0]) is not ast.Call or type(calls[0].func) is not ast.Name
            or calls[0].func.id!='Entry' or calls[0].keywords or len(calls[0].args)!=4
            or canonical([ast.literal_eval(x) for x in calls[0].args])!=canonical(metadata)):
        raise ValueError('MEXC route source differs')
    function=descriptor.unbound_method
    if (canonical([descriptor.path,descriptor.api,descriptor.method,descriptor.config])!=canonical(metadata)
            or type(function) is not FunctionType or function.__globals__ is not ctor.__globals__
            or function.__qualname__!='Entry.__init__.<locals>.unbound_method'
            or not any(code is function.__code__ for code in ctor.__code__.co_consts)
            or function.__code__.co_freevars!=('self',) or function.__closure__ is None
            or len(function.__closure__)!=1 or function.__closure__[0].cell_contents is not descriptor
            or type(function.__defaults__) is not tuple or len(function.__defaults__)!=1
            or type(function.__defaults__[0]) is not dict or function.__defaults__[0]
            or function.__kwdefaults__ is not None or not checked(cb,ctor) or not checked(gb,getter)):
        raise ValueError('MEXC Entry closure/defaults differ')
    # Exchange.__init__ installs the genuine unbound Entry function on the
    # concrete class for the camel alias; do not treat it as the Entry object.
    if vars(type(receiver)).get(name) is not function or inspect.getattr_static(receiver,name,None) is not function:
        raise ValueError('original installed MEXC method differs')
    bound=getattr(receiver,name)
    if type(bound) is not MethodType or bound.__self__ is not receiver or bound.__func__ is not function:
        raise ValueError('MEXC Entry bound receiver differs')
    method_sha=parser_bindings['fetch_order'].sha256
    with path.open('rb') as f:post=f.read(2*1024*1024+1)
    if post!=raw or sys.modules.get('ccxt.abstract.mexc') is not module or Path(module.__file__).resolve(strict=True)!=path:
        raise ValueError('MEXC Entry source changed')
    if (vars(owner).get(snake) is not descriptor or vars(owner).get(name) is not descriptor
            or vars(type(receiver)).get(name) is not function or inspect.getattr_static(receiver,name,None) is not function or not checked(cb,ctor) or not checked(gb,getter)
            or canonical([descriptor.path,descriptor.api,descriptor.method,descriptor.config])!=canonical(metadata)):
        raise ValueError('MEXC Entry binding changed')
    for name,fn in parser.items():
        actual=inspect.getattr_static(receiver,name,None)
        if type(actual) is staticmethod:actual=actual.__func__
        if actual is not fn or not checked(parser_bindings[name],fn):raise ValueError('MEXC fetch parser changed')
    if (sys.modules.get('ccxt.base.precise') is not precise_module or vars(precise_module).get('Precise') is not precise
            or vars(mexc_module).get('Precise') is not precise or vars(exchange_module).get('Precise') is not precise):
        raise ValueError('original Precise class aliases changed')
    if (sys.modules.get('builtins') is not _PIN_BUILTINS or vars(_PIN_BUILTINS) is not builtin_globals
            or builtin_globals.get('object') is not _PIN_OBJECT or precise.__bases__!=(_PIN_OBJECT,)
            or precise.__new__ is not _PIN_OBJECT.__new__
            or precise.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or precise.__setattr__ is not _PIN_OBJECT.__setattr__
            or any(name in vars(precise) for name in ('integer','decimals','base'))):
        raise ValueError('original Precise object dispatch changed')
    for name,original in _PRECISE_BUILTINS:
        if builtin_globals.get(name) is not original or precise_globals.get(name,original) is not original:
            raise ValueError('original Precise builtin dispatch changed')
    for name,fn in precise_functions.items():
        actual=vars(precise).get(name)
        if type(actual) is staticmethod:actual=actual.__func__
        if (actual is not fn or fn.__builtins__ is not builtin_globals
                or not checked(precise_bindings[name],fn)):raise ValueError('original Precise POST dispatch changed')
    if previous is not None:
        if (type(previous) is not dict or previous.get('receiver') is not receiver
                or previous.get('local') is not local or previous.get('generation') != generation
                or previous.get('receiver_fn') is not receiver_fn or previous.get('receiver_sha') != receiver_sha
                or previous.get('market') is not market or previous.get('markets') is not markets
                or previous.get('markets_by_id') is not markets_by_id
                or previous.get('symbol') != symbol or previous.get('native_id') != market['id']
                or previous.get('reduce_fees') is not reduce_fees
                or previous.get('route_sha256') != sha256(canonical(metadata)).hexdigest()
                or previous.get('entry_source_sha256') != sha256(raw).hexdigest()
                or previous.get('parser_profiles') != parser_profiles
                or previous.get('precise') is not precise or previous.get('precise_profiles') != precise_profiles
                or previous.get('router_profiles') != router_profiles
                or not call('same_lease',previous['router'],router)):
            raise ValueError('actual MEXC fetch PRE/POST binding changed')
        before=previous['parser']
        if type(before) is not dict or before.keys()!=parser.keys() or any(before[n] is not parser[n] for n in parser):
            raise ValueError('actual MEXC fetch parser identities changed')
    return dict(kind='futrend_mexc_entry_fetch_descriptor_v1',receiver=receiver,local=local,generation=generation,
        receiver_fn=receiver_fn,receiver_sha=receiver_sha,router=router,router_profiles=router_profiles,
        transport=transport,https=https,market=market,markets=markets,markets_by_id=markets_by_id,
        symbol=symbol,native_id=market['id'],reduce_fees=reduce_fees,
        parser=parser,parser_profiles=parser_profiles,precise=precise,precise_profiles=precise_profiles,entry_source_sha256=sha256(raw).hexdigest(),
        route_sha256=sha256(canonical(metadata)).hexdigest(),entry_init_sha256=cb.sha256,
        entry_get_sha256=gb.sha256,fetch_sha256=method_sha,source_authority_verified=False)
