"""Original FUTURES public funding/OI source data. No cash or serving grant.

Only called by the existing explicit OriginalFuturesRuntimeCapture. There is
no network operation here. The native SDK/helper calls remain exactly once.
"""
from contextvars import ContextVar
import ast as _ROUTE_AST
import builtins
import inspect
from hashlib import sha256
import math
import os
import sys
import threading
import time
from types import BuiltinFunctionType,MethodType,FunctionType as _ROUTE_FUNCTION_TYPE
from weakref import ref

from trading.original_persistence_receipts import canonical, digest

_FUNDING_SOURCE = ContextVar('original_futures_public_source_data', default=None)
_ORIGINAL_BUILTINS=builtins
_ORIGINAL_ANY=any
_ORIGINAL_TYPE=type
# Immutable dispatch heads only: no source tree, route result or cache survives.
_ROUTE_AST_KIND=(0).__class__.__class__
_ROUTE_AST_PINS=(_ROUTE_AST,_ROUTE_AST.parse,
    _ROUTE_AST.parse.__code__ if _ROUTE_AST_KIND(_ROUTE_AST.parse)is _ROUTE_FUNCTION_TYPE else None,
    _ROUTE_AST.literal_eval,
    _ROUTE_AST.literal_eval.__code__ if _ROUTE_AST_KIND(_ROUTE_AST.literal_eval)is _ROUTE_FUNCTION_TYPE else None,
    _ROUTE_AST.Module,_ROUTE_AST.ClassDef,_ROUTE_AST.Assign,_ROUTE_AST.Name,_ROUTE_AST.Call,().__class__)
_ROUTE_AST_PINS_ROOT=_ROUTE_AST_PINS
_PUBLIC_FIELDS = frozenset(('symbol','fundingRate','lastFundingRate','fundingTime',
    'nextFundingTime','nextUpdate','fundingRateInterval','ratePeriod','collectCycle',
    'nextSettleTime','fundingTimestamp','nextFundingTimestamp','interval','timestamp',
    'time','ts','openInterestValue','sumOpenInterestValue','sumOpenInterestUsd',
    'openInterestAmount','openInterest','sumOpenInterest','size','holdVol'))
_SDK_MODULES = frozenset(('ccxt.base.exchange','ccxt.binance','ccxt.binanceusdm',
    'ccxt.mexc','ccxt.bitget'))


def _public_scalar(value):
    if value is None or type(value) is bool:return value
    if type(value) in (int,float) and math.isfinite(value):return value
    if type(value) is str and len(value)<=256:return value
    return {'unavailable':'unsupported_scalar'}


def _public_row(row, scalar=None):
    if type(row) is not dict:return None
    if scalar is None:raise ValueError('PRE-bound public scalar projector required')
    return {key:scalar(row[key]) for key in sorted(_PUBLIC_FIELDS) if key in row}


def _public_tree(row, functions, *, depth=0):
    """Bounded public fields, preserving nesting used by the actual parser."""
    if depth>8:raise ValueError('bounded native public nesting required')
    if type(row) is dict:
        result=functions['_public_row'](row,functions['_public_scalar'])
        for key in ('data','openInterestList','list'):
            if key in row and type(row[key]) in (dict,list):
                result[key]=functions['_public_tree'](row[key],functions,depth=depth+1)
        return result
    if type(row) is list:
        if len(row)>64:raise ValueError('bounded selected native public list required')
        return [functions['_public_tree'](value,functions,depth=depth+1) for value in row]
    return functions['_public_scalar'](row)


def _same_frame(frame,function):
    return frame.f_code is function.__code__ and frame.f_globals is function.__globals__


def _source_groups():
    """Prebind the complete consumed own helper group; no callback source I/O."""
    from trading.native_training_qualification import _origin
    names=('_public_scalar','_public_row','_public_tree','_same_frame',
        '_source_groups','_source_receiver','_source_methods','_source_transport','_source_current',
        '_source_below','_source_members','_source_event','_source_project','_source_project_legacy',
        '_history_row','_history_members','_history_wire_verified','_history_source_event','_history_source_project',
        '_history_decoder_sources','_history_decoder_current',
        '_carry_original_futures_oi_point','_finish_original_futures_oi_history','_new_original_futures_source_cache',
        '_begin_original_futures_public_source','_close_original_futures_public_source',
        '_source_policy_group','_source_policy_sites','_source_policy_current','_source_policy_event')
    functions={};sha={};compiled={}
    for name in names:
        function,binding=_origin(__name__,name,compiled=compiled)
        if globals().get(name) is not function:raise ValueError('original public source helper alias differs')
        functions[name]=function;sha[name]=binding.sha256
    for name in ('_publish','_base','_record_original_futures_public_source',
            '_inspect_original_futures_public_origin','validate_original_futures_public_source',
            'validate_original_futures_observation','inspect_original_futures_observation',
            '_link_original_futures_public_source','_inspect_original_futures_public_link_origin',
            'validate_original_futures_public_source_link','_sample','_interval'):
        function,binding=_origin('trading.original_futures_runtime_capture',name,compiled=compiled)
        functions['runtime.'+name]=function;sha['runtime.'+name]=binding.sha256
    for name in ('oi_history_policy_descriptor','_oi_history_number','_oi_history_utc',
            '_oi_history_interval','select_binance_oi_history','oi_history_selection_descriptor','validate_binance_oi_history_source'):
        function,binding=_origin('trading.oi_history_policy',name,compiled=compiled)
        functions['history.'+name]=function;sha['history.'+name]=binding.sha256
    for name in ('_json_decoder_dispatch_sources','_json_decoder_snapshot','_native_json_event',
            '_native_json_policy','_native_json_mode','_native_json_integer','_native_json_scanner_current',
            '_data','_loaded'):
        function,binding=_origin('trading.spot_upstream_capture',name,compiled=compiled)
        if function.__globals__.get(name) is not function:
            raise ValueError('existing original decoder helper alias changed')
        functions['decoder.'+name]=function;sha['decoder.'+name]=binding.sha256
    function,binding=_origin('json','loads',compiled=compiled)
    if function.__globals__.get('loads') is not function:
        raise ValueError('existing original JSON loads alias changed')
    functions['decoder.json.loads']=function;sha['decoder.json.loads']=binding.sha256
    for name in ('canonical','digest'):
        function,binding=_origin('trading.original_persistence_receipts',name,compiled=compiled)
        functions['persistence.'+name]=function;sha['persistence.'+name]=binding.sha256
    if (functions['decoder._data'].__globals__.get('canonical') is not functions['persistence.canonical']
            or functions['decoder._json_decoder_dispatch_sources'].__globals__.get('_loaded') is not functions['decoder._loaded']):
        raise ValueError('existing decoder transitive DATA helper alias changed')
    return functions,sha


def _source_receiver(exchange):
    from trading.native_training_qualification import _origin
    function,binding=_origin('bot_utils.funding_schedule','_native_receiver')
    receiver,local,generation=function(exchange)
    sdk=sys.modules.get('ccxt')
    venue=inspect.getattr_static(receiver,'id',None)
    module=sys.modules.get('ccxt.'+str(venue))
    cls=None if module is None else vars(module).get(venue)
    if (venue not in ('binanceusdm','mexc','bitget') or sdk is None
            or vars(sdk).get('__version__')!='4.5.64' or type(receiver) is not cls
            or vars(sdk).get(venue) is not cls or not binding.matches(function)):
        raise ValueError('existing pinned native FUTURES SDK receiver required')
    return receiver,local,generation,function,binding.sha256


def _source_methods(receiver):
    from trading.native_training_qualification import _origin
    result={};compiled={}
    names=('fetch','load_markets','fetch_markets','fetch_funding_rate','parse_funding_rate',
            'fetch_open_interest','parse_open_interest')
    if inspect.getattr_static(receiver,'id',None)=='binanceusdm':
        names+=('fetch_open_interest_history','parse_open_interests_history','parse_json','on_json_response')
    for name in names:
        actual=getattr(receiver,name,None)
        if type(actual) is not MethodType or actual.__self__ is not receiver:
            raise ValueError('native public SDK bound method required')
        function=actual.__func__
        if function.__module__ not in _SDK_MODULES:
            raise ValueError('closed native public SDK source required')
        original,binding=_origin(function.__module__,function.__qualname__,compiled=compiled)
        if function is not original:raise ValueError('original native public SDK source differs')
        result[name]=(function,binding.sha256,function.__module__,function.__qualname__)
    return result


def _source_transport(receiver,previous=None):
    """Reuse existing checked source binders; never authorize or make an RPC."""
    from trading.native_training_qualification import _origin
    venue=inspect.getattr_static(receiver,'id',None)
    module='trading.spot_cash_native_collect'
    name='_futures_private_bindings' if venue=='binanceusdm' else '_native_bindings'
    if venue=='bitget':module='bot_utils.funding_schedule';name='_bitget_funding_bindings'
    binder,binding=_origin(module,name)
    if previous is not None and (binder is not previous['binder'] or binding.sha256!=previous['binder_manifest']):
        raise ValueError('existing native source binder changed')
    result=binder(receiver,compiled={}) if venue=='binanceusdm' else binder(receiver)
    if venue=='binanceusdm':
        functions,profiles,targets,roles,selfheal=result
    elif venue=='mexc':profiles,targets,roles,selfheal=result
    else:
        profiles={key:row[2].sha256 for key,row in result['targets'].items()}
        profiles.update({'transport.'+key:row[1] for key,row in result['transport']['roles'].items()})
        profiles.update({'helper.'+key:row[1] for key,row in result['helper_roles'].items()})
        targets=tuple(getattr(row[1],'__func__',row[1]) for row in result['targets'].values())
    current=dict(binder=binder,binder_manifest=binding.sha256,profiles=profiles,targets=targets)
    if previous is not None and (profiles!=previous['profiles'] or len(targets)!=len(previous['targets'])
            or any(a is not b for a,b in zip(targets,previous['targets'],strict=True))):
        raise ValueError('existing native source route/transport closure changed')
    if not binding.matches(binder):raise ValueError('existing native source binder POST changed')
    return current


def _market_source_transport(receiver,admitted_paths):
    """Bind the same native UM transport for market DATA without private capture metadata."""
    import ccxt
    import ast
    import importlib
    from pathlib import Path
    from types import FunctionType
    from ccxt.base.types import Entry
    from trading.native_training_qualification import _origin
    module=sys.modules.get('ccxt.binanceusdm');klass=vars(ccxt).get('binanceusdm')
    collector=importlib.import_module('trading.spot_cash_native_collect')
    if (vars(collector).get('SDK_PIN')!='4.5.64'
            or ccxt.__version__!=vars(collector).get('SDK_PIN')
            or type(receiver)is not klass or module is None
            or vars(module).get('binanceusdm')is not klass
            or inspect.getattr_static(receiver,'id',None)!='binanceusdm'
            or receiver.enableRateLimit is not True):
        raise ValueError('exact rate-limited original Binance UM market receiver required')
    compiled={};functions={};bindings={};profiles={};targets=[]
    specs={'manager':('contextlib','contextmanager'),
        'tls_classcell_role':('bot_utils.funding_schedule','_bitget_transport_role')}
    for name in('_bytes','_hash','_native_fetch2','_trace_frame',
            '_futures_private_clock_entry','_futures_private_session'):
        specs[name]=('trading.spot_cash_native_collect',name)
    for key,(source,qualname)in specs.items():
        function,binding=_origin(source,qualname,compiled=compiled)
        if source=='trading.spot_cash_native_collect'and function.__globals__.get(qualname)is not function:
            raise ValueError('original native transport helper alias changed')
        functions[key]=function;bindings[key]=binding;profiles[key]=binding.sha256
    fixed_module=importlib.import_module('bot_utils.funding_schedule')
    fixed_role=functions['tls_classcell_role'];fixed_binding=bindings['tls_classcell_role']
    if vars(fixed_module).get('_bitget_transport_role')is not fixed_role:
        raise ValueError('original native classcell role head alias differs')
    targets.append(fixed_role);profiles['native.classcell_role_head']=fixed_binding.sha256
    description,description_profile=fixed_role('ccxt.binanceusdm','binanceusdm.describe',compiled=compiled)
    if vars(klass).get('describe')is not description:raise ValueError('native UM class descriptor differs')
    targets.append(description);profiles['native.describe']=description_profile
    parent_module=sys.modules.get('ccxt.binance');parent_class=None if parent_module is None else vars(parent_module).get('binance')
    parent_description,parent_profile=fixed_role('ccxt.binance','binance.describe',compiled=compiled)
    if type(parent_class)is not type or vars(parent_class).get('describe')is not parent_description:
        raise ValueError('native UM parent class descriptor differs')
    targets.append(parent_description);profiles['native.describe.super.binance']=parent_profile
    base_module=sys.modules.get('ccxt.base.exchange');base_class=None if base_module is None else vars(base_module).get('Exchange')
    base_description,base_binding=_origin('ccxt.base.exchange','Exchange.describe',compiled=compiled)
    if type(base_class)is not type or vars(base_class).get('describe')is not base_description:
        raise ValueError('native UM base class descriptor differs')
    targets.append(base_description);profiles['native.describe.super.Exchange']=base_binding.sha256
    shared=('fetch2','fetch','throttle','parse_json','on_json_response','on_rest_response',
        'handle_option_and_params','handle_option','load_time_difference','handle_market_type_and_params','handle_sub_type_and_params')
    paths={name:('ccxt.base.exchange','Exchange.'+name)for name in shared}
    paths.update({name:('ccxt.binance','binance.'+name)for name in
        ('sign','handle_errors','fetch_time','request','calculate_rate_limiter_cost','is_linear','is_inverse')})
    selfheal=False
    for name,role in paths.items():
        function,frozen=_origin(*role,compiled=compiled)
        if name=='fetch2':
            actual,more,selfheal=functions['_native_fetch2'](receiver,function,compiled)
            profiles.update(more);targets.append(actual.__func__ if type(actual)is MethodType else actual)
        else:
            actual=getattr(receiver,name,None)
            if type(actual)is not MethodType or actual.__self__ is not receiver or actual.__func__ is not function:
                raise ValueError('actual native UM market transport target differs')
            targets.append(function)
        profiles['native.'+name]=frozen.sha256
    entry_profiles,entry_targets=functions['_futures_private_clock_entry'](receiver,compiled,selfheal)
    profiles.update(entry_profiles);targets.extend(entry_targets)
    if type(admitted_paths)is not frozenset:
        raise ValueError('exact closed public UM market routes required')
    routes={
        'fapiPublicGetExchangeInfo':('fapipublic_get_exchangeinfo','exchangeInfo',{'cost':1}),
        'fapiPublicGetTicker24hr':('fapipublic_get_ticker_24hr','ticker/24hr',{'cost':1,'noSymbol':40}),
        'fapiPublicGetKlines':('fapipublic_get_klines','klines',
            {'cost':1,'byLimit':[[99,1],[499,2],[1000,5],[10000,10]]}),
        'fapiPublicGetDepth':('fapipublic_get_depth','depth',
            {'cost':2,'byLimit':[[50,2],[100,5],[500,10],[1000,20]]}),
        'fapiPublicGetTime':('fapipublic_get_time','time',{'cost':1}),
        'fapiPublicGetTickerBookTicker':('fapipublic_get_ticker_bookticker','ticker/bookTicker',
            {'cost':1,'noSymbol':2})}
    if frozenset('/fapi/v1/'+path for _,path,_ in routes.values())!=admitted_paths:
        raise ValueError('actual public UM route set differs')
    ctor,ctor_binding=_origin('ccxt.base.types','Entry.__init__',compiled=compiled)
    getter,getter_binding=_origin('ccxt.base.types','Entry.__get__',compiled=compiled)
    setter,setter_binding=_origin('ccxt.base.types','Entry.__set_name__',compiled=compiled)
    abstract=importlib.import_module('ccxt.abstract.binance');owner=vars(abstract).get('ImplicitAPI')
    if (type(owner)is not type or owner.__bases__!=(object,)or Entry.__bases__!=(object,)
            or Entry.__new__ is not object.__new__ or Entry.__getattribute__ is not object.__getattribute__
            or vars(Entry).get('__init__')is not ctor or vars(Entry).get('__get__')is not getter
            or vars(Entry).get('__set_name__')is not setter):
        raise ValueError('actual original public UM Entry class differs')
    raw=Path(abstract.__file__).resolve(strict=True).read_bytes()
    if len(raw)>2*1024*1024 or sha256(raw).hexdigest()!=entry_profiles['abstract.binance.source']:
        raise ValueError('original public UM route source changed')
    route_parse=ast.parse
    tree=route_parse(raw);classes=[node for node in tree.body
        if type(node)is ast.ClassDef and node.name=='ImplicitAPI']
    if len(classes)!=1:raise ValueError('unique original UM implicit source class required')
    seen_defaults=[];encode=functions['_bytes'];route_hash=functions['_hash']
    original_any=_ORIGINAL_ANY;original_type=_ORIGINAL_TYPE;module_globals=globals()
    canonical_any=(original_type(original_any)is BuiltinFunctionType and original_any.__name__=='any'
        and original_any.__module__=='builtins')
    source_rows=None;freeze_rows=tuple;pins=_ROUTE_AST_PINS
    native_source=(canonical_any and any is original_any and builtins is _ORIGINAL_BUILTINS
        and _ORIGINAL_ANY is original_any and builtins.any is original_any
        and module_globals.get('any',original_any)is original_any
        and _ORIGINAL_TYPE is original_type and builtins.type is original_type
        and module_globals.get('type',original_type)is original_type
        and pins is _ROUTE_AST_PINS_ROOT and ast is pins[0]
        and pins[2]is not None and route_parse is pins[1] and ast.parse is route_parse
        and route_parse.__code__ is pins[2] and route_parse.__module__=='ast'
        and route_parse.__qualname__=='parse' and route_parse.__globals__ is ast.__dict__
        and pins[4]is not None and ast.literal_eval is pins[3] and ast.literal_eval.__code__ is pins[4]
        and ast.literal_eval.__module__=='ast' and ast.literal_eval.__qualname__=='literal_eval'
        and ast.literal_eval.__globals__ is ast.__dict__
        and ast.Module is pins[5] and ast.ClassDef is pins[6] and ast.Assign is pins[7]
        and ast.Name is pins[8] and ast.Call is pins[9] and freeze_rows is pins[10]
        and builtins.tuple is freeze_rows and module_globals.get('tuple',freeze_rows)is freeze_rows)
    if native_source:
        def source_route_rows(body):
            # One source-only pass. These AST references never reach live Entry checks.
            route_nodes={camel:[]for camel in routes}
            aliases={alias:camel for camel,(snake,_,_)in routes.items()for alias in(camel,snake)}
            for node in body:
                if type(node)is not ast.Assign:continue
                assignment_targets=node.targets
                native=(canonical_any and any is original_any and builtins is _ORIGINAL_BUILTINS
                    and _ORIGINAL_ANY is original_any and builtins.any is original_any
                    and module_globals.get('any',original_any)is original_any
                    and _ORIGINAL_TYPE is original_type and builtins.type is original_type
                    and module_globals.get('type',original_type)is original_type
                    and original_type(assignment_targets)is list)
                if not native:return None
                matched=[]
                for target in assignment_targets:
                    if type(target)is not ast.Name:continue
                    try:name=target.id
                    except AttributeError:return None
                    if original_type(name)is not str:return None
                    camel=aliases.get(name)
                    if camel is not None and camel not in matched:
                        matched.append(camel)
                for camel in matched:
                    route_nodes[camel].append(node)
                    if len(route_nodes[camel])>1:
                        raise ValueError('unique original UM public route aliases required')
            rows=[]
            for camel,(snake,path,config)in routes.items():
                assignments=route_nodes[camel]
                if (len(assignments)!=1 or len(assignments[0].targets)!=2
                        or {target.id for target in assignments[0].targets if type(target)is ast.Name}!={camel,snake}):
                    raise ValueError('unique original UM public route aliases required')
                call=assignments[0].value;metadata=[path,'fapiPublic','GET',config]
                if (type(call)is not ast.Call or type(call.func)is not ast.Name or call.func.id!='Entry'
                        or call.keywords or len(call.args)!=4
                        or encode([ast.literal_eval(arg)for arg in call.args])!=encode(metadata)):
                    raise ValueError('actual original UM route/weight source differs')
                # Only literal strings/integers and tuples are carried forward.
                # The byLimit list is rebuilt for each live comparison below.
                frozen_config=freeze_rows((key,freeze_rows(freeze_rows(pair)for pair in value)
                    if key=='byLimit'else value)for key,value in config.items())
                rows.append((camel,snake,path,frozen_config))
            if (any is not original_any or builtins is not _ORIGINAL_BUILTINS
                    or _ORIGINAL_ANY is not original_any or builtins.any is not original_any
                    or module_globals.get('any',original_any)is not original_any
                    or _ORIGINAL_TYPE is not original_type or builtins.type is not original_type
                    or module_globals.get('type',original_type)is not original_type
                    or ast is not pins[0] or ast.parse is not route_parse or route_parse.__code__ is not pins[2]
                    or ast.literal_eval is not pins[3] or ast.literal_eval.__code__ is not pins[4]
                    or ast.Module is not pins[5] or ast.ClassDef is not pins[6] or ast.Assign is not pins[7]
                    or ast.Name is not pins[8] or ast.Call is not pins[9]
                    or tuple is not freeze_rows or builtins.tuple is not freeze_rows
                    or module_globals.get('tuple',freeze_rows)is not freeze_rows):return None
            return freeze_rows(rows)
        source_rows=source_route_rows(classes[0].body)
        if source_rows is not None:
            del tree,classes
    route_position=0
    for camel,(snake,path,config)in routes.items():
        if source_rows is None:
            assignments=[]
            for node in classes[0].body:
                if type(node)is not ast.Assign:continue
                any_fn=any
                assignment_targets=node.targets
                native=(canonical_any and any_fn is original_any and builtins is _ORIGINAL_BUILTINS
                    and _ORIGINAL_ANY is original_any and builtins.any is original_any
                    and module_globals.get('any',original_any)is original_any
                    and _ORIGINAL_TYPE is original_type and builtins.type is original_type
                    and module_globals.get('type',original_type)is original_type
                    and original_type(assignment_targets)is list)
                if native:
                    for target in assignment_targets:
                        try:matched=type(target)is ast.Name and target.id in(camel,snake)
                        except StopIteration as error:raise RuntimeError('generator raised StopIteration')from error
                        if matched:
                            assignments.append(node);break
                elif any_fn(type(target)is ast.Name and target.id in(camel,snake)for target in assignment_targets):
                    assignments.append(node)
            if (len(assignments)!=1 or len(assignments[0].targets)!=2
                    or {target.id for target in assignments[0].targets if type(target)is ast.Name}!={camel,snake}):
                raise ValueError('unique original UM public route aliases required')
            call=assignments[0].value;metadata=[path,'fapiPublic','GET',config]
            if (type(call)is not ast.Call or type(call.func)is not ast.Name or call.func.id!='Entry'
                    or call.keywords or len(call.args)!=4
                    or encode([ast.literal_eval(arg)for arg in call.args])!=encode(metadata)):
                raise ValueError('actual original UM route/weight source differs')
        else:
            source_camel,source_snake,source_path,source_config=source_rows[route_position]
            if source_camel!=camel or source_snake!=snake or source_path!=path:
                raise ValueError('actual original UM route/weight source differs')
            metadata=[source_path,'fapiPublic','GET',{key:([[number for number in pair]for pair in value]
                if key=='byLimit'else value)for key,value in source_config}]
        route_position+=1
        entry=vars(owner).get(camel)
        function=None if type(entry)is not Entry else entry.unbound_method
        default=None if type(function)is not FunctionType else function.__defaults__
        if (type(entry)is not Entry or vars(owner).get(snake)is not entry
                or type(entry.path)is not str or type(entry.api)is not str or type(entry.method)is not str
                or type(entry.config)is not dict or any(type(key)is not str for key in entry.config)
                or type(entry.config.get('cost'))is not int
                or 'noSymbol'in config and type(entry.config.get('noSymbol'))is not int
                or encode([entry.path,entry.api,entry.method,entry.config])!=encode(metadata)
                or type(function)is not FunctionType or function.__globals__ is not ctor.__globals__
                or function.__qualname__!='Entry.__init__.<locals>.unbound_method'
                or not any(code is function.__code__ for code in ctor.__code__.co_consts)
                or function.__code__.co_freevars!=('self',)or function.__closure__ is None
                or len(function.__closure__)!=1 or function.__closure__[0].cell_contents is not entry
                or type(default)is not tuple or len(default)!=1 or type(default[0])is not dict
                or default[0] or function.__kwdefaults__ is not None or default[0]is entry.config
                or any(default[0]is prior for prior in seen_defaults)):
            raise ValueError('actual original UM route closure/default differs')
        if 'byLimit'in config and (type(entry.config.get('byLimit'))is not list
                or any(type(row)is not list or len(row)!=2 or any(type(value)is not int for value in row)
                    for row in entry.config['byLimit'])):
            raise ValueError('actual original UM differentiated route cost differs')
        seen_defaults.append(default[0])
        for alias in(camel,snake):
            actual=inspect.getattr_static(receiver,alias,None);bound=getattr(receiver,alias,None)
            if (actual is not entry and actual is not function
                    or type(bound)is not MethodType or bound.__self__ is not receiver or bound.__func__ is not function):
                raise ValueError('actual original UM public route alias shadowed')
        if camel=='fapiPublicGetTime'and not any(target is function for target in entry_targets):
            raise ValueError('original UM clock source target differs')
        profiles['public.route.'+camel]=route_hash(metadata);targets.append(function)
    # These exact unbound heads get a fresh _origin body/defaults/source proof;
    # compare the same function, manifest and live class alias after route binding.
    for name,old,binding in(('__init__',ctor,ctor_binding),('__get__',getter,getter_binding),
            ('__set_name__',setter,setter_binding)):
        current,current_binding=_origin('ccxt.base.types','Entry.'+name,compiled=compiled)
        if (vars(Entry).get(name)is not old or current is not old
                or current_binding.sha256!=binding.sha256):
            raise ValueError('original public UM Entry constructor/descriptor changed')
    session_profiles,session_targets=functions['_futures_private_session'](receiver,compiled)
    profiles.update(session_profiles);targets.extend(session_targets)
    for name in('trading.spot_cash_native_collect','config.exchange_config',
            'bot_utils.thread_exchange','config.native_tls_policy','requests.sessions'):
        loaded=sys.modules.get(name)
        if loaded is not None:
            raw=Path(loaded.__file__).resolve(strict=True).read_bytes()
            if len(raw)>2*1024*1024:raise ValueError('native UM wholefile source bound')
            profiles['whole_source.'+name]=sha256(raw).hexdigest()
    # The eight helper heads use the same fresh unbound _origin proof here.
    for key,(source,qualname)in specs.items():
        current,current_binding=_origin(source,qualname,compiled=compiled)
        if (current is not functions[key]or current_binding.sha256!=bindings[key].sha256
                or source=='trading.spot_cash_native_collect'and current.__globals__.get(qualname)is not current):
            raise ValueError('original native transport helper changed')
    if vars(fixed_module).get('_bitget_transport_role')is not fixed_role:
        raise ValueError('original native classcell role head changed')
    return dict(profiles=profiles,targets=tuple(targets))


def _source_current(state):
    functions,sha=state['functions']['_source_groups']()
    if sha!=state['helper_sha'] or any(functions[key] is not state['functions'][key] for key in functions):
        raise ValueError('native public own helper source changed')
    receiver,local,generation,function,manifest=functions['_source_receiver'](state['exchange'])
    if (receiver is not state['receiver'] or local is not state['local']
            or generation!=state['tls_generation'] or function is not state['receiver_function']
            or manifest!=state['receiver_manifest']):
        raise ValueError('native public existing TLS receiver changed')
    current=functions['_source_methods'](receiver)
    if current!=state['sdk']:raise ValueError('native public SDK source changed')
    functions['_source_transport'](receiver,state['transport'])
    if state['cache'] is not None:
        owner=state['cache']['owner_ref']()
        if (owner is None or owner.host is not state['capture'].host or owner._operation is None
                or owner._operation.feature_capture is not state['capture']
                or owner._operation.context is not state['capture'].context):
            raise ValueError('actual original FUTURES public source service owner changed')
    for name in ('_carry_original_futures_oi_point','_finish_original_futures_oi_history'):
        if state['helper'].__globals__.get(name) is not functions[name]:
            raise ValueError('original OI transition source alias differs')
    from trading.native_training_qualification import _origin
    compiled={}
    for key,(native,manifest,module,name) in state['helpers'].items():
        actual,binding=_origin(module,name,compiled=compiled)
        if actual is not native or binding.sha256!=manifest:
            raise ValueError('original public helper changed')
    for function,code,namespace in state['history_heads']:
        if function.__code__ is not code or function.__globals__ is not namespace:
            raise ValueError('original native history helper PRE body changed')
    call=state['history'].get('decoder_call')
    if call is not None:
        # Fresh code-only/default/scanner comparison outside the active callback.
        dispatch=functions['decoder._json_decoder_dispatch_sources']()
        if (dispatch['decode_code_sha256']!=call['decoder_heads']['dispatch']['decode_code_sha256']
                or any(dispatch['functions'][key][0] is not call['decoder_heads']['functions'][key][0]
                    for key in ('ctor','decode_value','raw_decode'))):
            raise ValueError('existing decoder source dispatch changed')
        if not functions['_history_decoder_current'](state):call['decoder_invalid']=True
    functions['_source_policy_current'](state['policy'])
    return True


def _source_below(state,frame,role):
    """Exact native fetch + safe wrapper + original get_funding_info frames."""
    sdk=state['sdk'][role][0];safe=state['helpers'][role][0]
    seen_sdk=False;seen_safe=False;seen_helper=False
    for _ in range(96):
        if frame is None:break
        if any(state['functions']['_same_frame'](frame,state['sdk'][loader][0]) for loader in ('load_markets','fetch_markets')):return False
        if state['functions']['_same_frame'](frame,sdk) and frame.f_locals.get('self') is state['receiver']:
            if frame.f_locals.get('symbol')!=state['symbol']:return False
            seen_sdk=True
        if state['functions']['_same_frame'](frame,safe):
            if frame.f_locals.get('ex') is not state['exchange'] or frame.f_locals.get('symbol')!=state['symbol']:
                return False
            seen_safe=True
        if state['functions']['_same_frame'](frame,state['helper']):
            seen_helper=(frame.f_locals.get('ex') is state['exchange']
                and frame.f_locals.get('symbol_full')==state['symbol'])
            break
        frame=frame.f_back
    return seen_sdk and seen_safe and seen_helper


def _source_members(state,row,role,path=(),depth=0):
    if depth>8 or len(state['raw_members'])>=512:
        state['losses'].add('native_public_raw_budget');return
    if type(row) in (dict,list):
        try:
            snapshot=state['functions']['_public_tree'](row,state['functions'])
            raw=canonical(snapshot)
            if len(raw)>65536 or state['native_data_bytes']+len(raw)>256*1024:
                raise ValueError('bounded original public snapshot required')
            state['native_data_bytes']+=len(raw)
            state['raw_members'].append((row,role,path,snapshot,state['fetch_return_ns']))
        except Exception:pass  # A parent container can exceed a selected row's bound.
        children=row.items() if type(row) is dict else enumerate(row)
        for count,(key,child) in enumerate(children):
            if count>=256 or len(state['raw_members'])>=512:break
            if type(child) in (dict,list):
                state['functions']['_source_members'](state,child,role,path+(key,),depth+1)


def _source_event(state,frame,event,arg):
    if not state.get('active') or state['thread']!=threading.get_ident():return
    functions=state['functions'];same=functions['_same_frame']
    functions['_source_policy_event'](state,frame,event,arg)
    for function,code,namespace in state['history_heads']:
        if function.__code__ is not code or function.__globals__ is not namespace:
            state['losses'].add('original_policy_call_target_changed');return
    functions['_history_source_event'](state,frame,event,arg)
    if event not in ('call','return'):return
    if same(frame,state['helper']):
        if event=='return' and frame.f_locals.get('ex') is state['exchange'] and frame.f_locals.get('symbol_full')==state['symbol']:
            state['helper_return']=(arg,{key:frame.f_locals.get(key) for key in
                ('funding','oi','closest','now','rate','parsed_rate','oi_usdt','oi_change','history','pruned',
                  'history_read','selection','current_millions')})
        return
    if (same(frame,state['helpers']['supports'][0]) and event=='return'
            and frame.f_locals.get('ex') is state['exchange'] and type(arg) is bool):
        parent=frame.f_back
        for role,flag in (('fetch_funding_rate','fetchFundingRate'),('fetch_open_interest','fetchOpenInterest')):
            if (frame.f_locals.get('capability')==flag and parent is not None
                    and same(parent,state['helpers'][role][0]) and parent.f_locals.get('ex') is state['exchange']
                    and parent.f_locals.get('symbol')==state['symbol']):state['capabilities'][role]=(arg,frame.f_locals.get('h',{}).get(flag) if type(frame.f_locals.get('h')) is dict else None)
        return
    if frame.f_locals.get('self') is not state['receiver']:
        for role in ('fetch_funding_rate','fetch_open_interest'):
            safe=state['helpers'][role][0]
            if same(frame,safe) and event=='return' and frame.f_locals.get('ex') is state['exchange'] and frame.f_locals.get('symbol')==state['symbol']:
                quote_reached=(role=='fetch_open_interest' and 'raw_value' in frame.f_locals)
                state['safe'][role]=(arg,frame.f_locals.get('funding_rate' if role=='fetch_funding_rate' else 'open_interest'),
                    dict(quote_reached=quote_reached,quote_value=None if not quote_reached else functions['_public_scalar'](frame.f_locals['raw_value'])))
        return
    if same(frame,state['sdk']['fetch'][0]) and event=='return' and type(arg) in (dict,list):
        roles=[role for role in ('fetch_funding_rate','fetch_open_interest') if functions['_source_below'](state,frame,role)]
        if len(roles)==1:
            if len(state['documents'])>=8:state['losses'].add('native_public_document_budget');return
            state['fetch_return_ns']=time.monotonic_ns()
            state['documents'].append((roles[0],state['fetch_return_ns']))
            functions['_source_members'](state,arg,roles[0])
        return
    for role,parser,param in (('fetch_funding_rate','parse_funding_rate','contract'),
            ('fetch_open_interest','parse_open_interest','interest')):
        if same(frame,state['sdk'][parser][0]) and event=='return' and type(arg) is dict and functions['_source_below'](state,frame,role):
            raw=frame.f_locals.get(param)
            members=[member for member in state['raw_members'] if member[0] is raw and member[1]==role]
            if len(members)==1:
                state['parsers'][role].append((raw,arg,members[0],time.monotonic_ns()))
        if same(frame,state['sdk'][role][0]) and event=='return' and functions['_source_below'](state,frame,role):
            market=frame.f_locals.get('market')
            fields=('id','symbol','type','swap','contract','linear','inverse','quote','settle')
            descriptor=None if type(market) is not dict else {key:functions['_public_scalar'](market.get(key)) for key in fields}
            state['native'][role]=(arg,time.monotonic_ns(),descriptor)


def _new_original_futures_source_cache(service):
    from trading.native_training_qualification import _origin
    function,binding=_origin('core.original_futures_capture_service','OriginalFuturesCaptureService._runtime_capture')
    same,same_binding=_origin(__name__,'_same_frame')
    frame=inspect.currentframe().f_back
    try:
        if (not same(frame,function) or frame.f_locals.get('self') is not service
                or service._operation is not frame.f_locals.get('operation') or not binding.matches(function)):
            raise ValueError('original FUTURES runtime source factory required')
    finally:del frame
    return dict(pid=os.getpid(),thread=threading.get_ident(),scope=canonical(service.scope),owner_ref=ref(service),points=[])


def _begin_original_futures_public_source(value,helper,symbol):
    """Prepare outside the original OI lock, then observe only this helper."""
    from trading.native_training_qualification import _origin
    native,binding=_origin('trading.original_futures_runtime_capture','invoke_original_futures_funding')
    same,same_binding=_origin(__name__,'_same_frame')
    group,group_binding=_origin(__name__,'_source_groups')
    frame=inspect.currentframe().f_back
    try:
        capture=value['capture']
        if (not same(frame,native) or frame.f_locals.get('value') is not value
                or frame.f_locals.get('function') is not helper or not capture._matches()
                or _FUNDING_SOURCE.get() is not None or not binding.matches(native)):
            raise ValueError('actual original FUTURES funding wrapper required')
    finally:del frame
    functions,sha=group()
    if not same_binding.matches(same) or not group_binding.matches(group):
        raise ValueError('original source bootstrap changed')
    receiver,local,generation,receiver_function,receiver_manifest=functions['_source_receiver'](capture.exchange)
    helpers={}
    for role,name in (('fetch_funding_rate','safe_fetch_funding_rate'),
            ('fetch_open_interest','safe_fetch_open_interest'),
            ('fetch_open_interest_history','safe_fetch_binance_oi_quote_history')):
        function,binding=_origin('config.exchange_config',name)
        helpers[role]=(function,binding.sha256,'config.exchange_config',name)
    function,binding=_origin('config.exchange_config','supports')
    helpers['supports']=(function,binding.sha256,'config.exchange_config','supports')
    for name in ('get_funding_info','_validated_oi_history','_maybe_sweep_oi_history'):
        function,binding=_origin('bot_utils.futures_funding',name)
        helpers[name]=(function,binding.sha256,'bot_utils.futures_funding',name)
    if helpers['get_funding_info'][0] is not helper:raise ValueError('native original funding helper differs')
    policy_functions,policy_profiles=functions['_source_policy_group']()
    policy=functions['_source_policy_sites'](policy_functions)
    for key,function in policy_functions.items():
        helpers['policy.'+key]=(function,policy_profiles[key],function.__module__,function.__qualname__)
    state=dict(active=True,pid=os.getpid(),thread=threading.get_ident(),capture=capture,
        exchange=capture.exchange,receiver=receiver,local=local,tls_generation=generation,
        receiver_function=receiver_function,receiver_manifest=receiver_manifest,
        sdk=functions['_source_methods'](receiver),helpers=helpers,helper=helper,native_data_bytes=0,fetch_return_ns=None,
        functions=functions,helper_sha=sha,symbol=symbol,documents=[],raw_members=[],
        parsers={'fetch_funding_rate':[],'fetch_open_interest':[]},safe={},native={},
        helper_return=None,losses=set(),local_losses=set(),point_rows=[],current_points=[],baseline=None,capabilities={},
        cache=capture.public_source_cache,previous=sys.getprofile(),policy=policy)
    state['history_heads']=tuple((function,function.__code__,function.__globals__)
        for key,function in functions.items()if key.startswith(('history.','persistence.','decoder.'))
        or key in('_history_row','_history_members','_history_wire_verified','_history_source_event','_history_source_project',
            '_history_decoder_sources','_history_decoder_current'))
    state['history_sdk_frames']={name:(row[0].__code__,row[0].__globals__)for name,row in state['sdk'].items()
        if name in('fetch','fetch_open_interest_history','parse_open_interest','parse_open_interests_history')}
    state['history']=dict(route=False,safe_calls=0,history_calls=0,fetch_calls=0,clock_calls=0,fetch_frames={},
        raw_object=None,raw_rows=[],raw_members={},parsers=[],clock_reads=[],reasons=set())
    state['history']['decoder_call']=functions['_history_decoder_sources'](state)
    state['transport']=functions['_source_transport'](receiver)
    state['cache_points']=[];state['point_index']={}
    if state['cache'] is not None:
        from trading.original_futures_runtime_capture import OriginalFuturesObservation,_OBSERVATIONS
        # Internal DATA only. Source authority remains the existing sealed
        # ledger, and the actually selected baseline gets a full fresh inspect
        # below. No per-point source recompilation or numeric-identity join.
        state['cache']['points']=state['cache']['points'][-1984:]
        for point,token in state['cache']['points']:
            try:
                if type(token) is not OriginalFuturesObservation:continue
                row=_OBSERVATIONS.get(token)
                if row is None or len(row)!=4 or row[:2]!=(state['pid'],state['thread']):continue
                origin=row[3]
                if (origin.get('kind')!='original_futures_public_point_origin_v1'
                        or origin.get('issuer') is not functions['runtime._record_original_futures_public_source']
                        or origin.get('issuer_manifest')!=sha['runtime._record_original_futures_public_source']
                        or origin.get('facts_sha256')!=sha256(row[2]).hexdigest()
                        or origin.get('scope')!=state['cache']['scope']
                        or origin.get('helper_sources')!=sha
                        or set(origin.get('functions',{}))!=set(functions)
                        or any(origin['functions'][key] is not functions[key] for key in functions)
                        or not any(point is actual for actual in origin['points'])):continue
                record=(point,token,origin)
                state['cache_points'].append(record);state['point_index'][id(point)]=record
            except Exception:pass
    functions['_source_current'](state)
    if state['previous'] is not None and not callable(state['previous']):
        raise ValueError('native C profiler remains owned by its original caller')
    previous=state['previous']
    def observe(frame,event,arg):
        if previous is not None:previous(frame,event,arg)
        if not state.get('active'):return
        try:functions['_source_event'](state,frame,event,arg)
        except Exception:state['losses'].add('native_public_observer_unavailable')
    state['observer']=observe
    state['token']=_FUNDING_SOURCE.set(state)
    try:sys.setprofile(observe)
    except BaseException as primary:
        state['active']=False
        try:
            if sys.getprofile() is observe:sys.setprofile(previous)
        except BaseException as cleanup:
            try:BaseException.add_note(primary,'FUTURES public setup cleanup: '+type(cleanup).__name__)
            except BaseException:pass
        try:_FUNDING_SOURCE.reset(state.pop('token'))
        except BaseException as cleanup:
            try:BaseException.add_note(primary,'FUTURES public source reset: '+type(cleanup).__name__)
            except BaseException:pass
        state.clear()
        raise
    return state


def _carry_original_futures_oi_point(old,new):
    """Pure actual tuple transition; no clocks, source I/O, SDK or SQL in lock."""
    state=_FUNDING_SOURCE.get()
    if state is None or not state.get('active'):return
    frame=inspect.currentframe().f_back
    try:
        functions=state['functions'];same=functions['_same_frame']
        valid=state['helpers']['_validated_oi_history'][0]
        helper=state['helper']
        if same(frame,valid):
            if frame.f_locals.get('row') is not old or frame.f_locals.get('point') is not new:return
            caller=frame.f_back;source=frame.f_locals.get('history')
            rows=helper.__globals__.get('_OI_HISTORY')
            if caller is None or type(rows) is not dict:return
            if same(caller,helper):
                if (caller.f_locals.get('ex') is not state['exchange']
                        or caller.f_locals.get('symbol_full')!=state['symbol']
                        or rows.get(state['symbol']) is not source):return
            elif same(caller,state['helpers']['_maybe_sweep_oi_history'][0]):
                original=caller.f_back
                if (caller.f_locals.get('hist') is not source or rows.get(caller.f_locals.get('sym')) is not source
                        or original is None or not same(original,helper)
                        or original.f_locals.get('ex') is not state['exchange']
                        or original.f_locals.get('symbol_full')!=state['symbol']):return
            else:return
        elif same(frame,helper):
            if frame.f_locals.get('ex') is not state['exchange'] or frame.f_locals.get('symbol_full')!=state['symbol']:return
            if old is None:
                if frame.f_locals.get('source_point') is not new:return
                state['current_points'].append(new);return
            if frame.f_locals.get('source_row') is not old or frame.f_locals.get('source_point') is not new:return
        else:return
        if len(state['point_rows'])>=8192:state['local_losses'].add('oi_source_point_budget');return
        source=state['point_index'].get(id(old))
        if source is not None and source[0] is old:
            origin=source[2]
            origin['points']=[new if point is old else point for point in origin['points']]
            record=(new,source[1],origin)
            state['cache_points'].append(record);state['point_index'][id(new)]=record
            state['point_rows'].append((new,source[1]))
        if any(point is old for point in state['current_points']):state['current_points'].append(new)
    except Exception:state['local_losses'].add('oi_source_transition_unavailable')
    finally:del frame


def _finish_original_futures_oi_history(history):
    """Keep only current tuple identities actually present after original sweep."""
    state=_FUNDING_SOURCE.get()
    if state is None or not state.get('active'):return
    frame=inspect.currentframe().f_back
    try:
        if (not state['functions']['_same_frame'](frame,state['helper'])
                or frame.f_locals.get('ex') is not state['exchange']
                or frame.f_locals.get('symbol_full')!=state['symbol']):return
        rows=frame.f_globals.get('_OI_HISTORY')
        if type(rows) is not dict or rows.get(state['symbol']) is not history:return
        if type(history) is not list:state['current_points']=[];return
        actual={id(point):point for point in history[-2048:]}
        state['current_points']=[point for point in state['current_points'] if actual.get(id(point)) is point]
    except Exception:state['local_losses'].add('oi_source_final_generation_unavailable')
    finally:del frame


def _source_project_legacy(state):
    functions=state['functions'];result={}
    returned=state['helper_return']
    if returned is None:raise ValueError('actual original funding helper return missing')
    local=returned[1]
    for role,operand in (('fetch_funding_rate','funding'),('fetch_open_interest','oi')):
        native=state['native'].get(role);safe=state['safe'].get(role)
        mapped=None
        for raw,parsed,member,stamp in state['parsers'][role]:
            if native is None or native[0] is not parsed or member[0] is not raw:continue
            mapped=dict(raw=member[3],path=list(member[2]),
                unified=functions['_public_row'](parsed,functions['_public_scalar']),
                parser_return_monotonic_ns=stamp,native_return_monotonic_ns=native[1],
                fetch_return_monotonic_ns=member[4],native_market= native[2],catalog_origin_verified=False)
            break
        consumed=(mapped is not None and safe is not None and safe[0] is native[0]
            and local.get(operand) is native[0])
        capability=state['capabilities'].get(role,(None,None));supported=capability[0]
        if consumed:status='native_consumed'
        elif mapped is not None and safe is not None and safe[0] is None:
            # A symbol/type/retry rejection before actual quote validation is
            # not evidence that the venue lacks a quote value.
            missing=(role=='fetch_open_interest' and safe[2]['quote_reached'] and safe[2]['quote_value'] is None)
            status='native_quote_value_missing' if missing else 'safe_wrapper_rejected'
        elif capability==(False,False) and safe is not None and safe[0] is None:status='native_unsupported'
        else:status='source_unavailable'
        scalar=local.get('rate' if role=='fetch_funding_rate' else 'oi_usdt')
        market=None if mapped is None else mapped['native_market']
        market_bound=(type(market) is dict and market['symbol']==state['symbol']
            and market['type']=='swap' and market['swap'] is True and market['contract'] is True
            and market['linear'] is True and market['inverse'] is False
            and market['quote']=='USDT' and market['settle']=='USDT' and type(market['id']) is str)
        accepted=False
        if consumed and market_bound and type(scalar) in (int,float) and math.isfinite(scalar):
            if role=='fetch_funding_rate':
                parsed=local.get('parsed_rate')
                accepted=(type(parsed) in (int,float) and math.isfinite(parsed)
                    and math.isfinite(parsed*100) and scalar==parsed*100)
            else:accepted=scalar>0 and bool(state['current_points'])
        result[role]=dict(status=status,capability=functions['_public_scalar'](supported),
            native_parser_mapping_observed=mapped is not None,actually_consumed=consumed,source=mapped,
            consumer_unit='percentage_points' if role=='fetch_funding_rate' else 'millions_USDT',
            actual_consumer_scalar=functions['_public_scalar'](scalar),market_numeric_accepted=bool(accepted))
    current=functions['_public_scalar'](local.get('oi_usdt'));closest=local.get('closest');cache=state['cache']
    baseline=None
    if type(closest) is tuple:
        record=state['point_index'].get(id(closest))
        if record is not None and record[0] is closest:baseline=record
    reasons=list(state['local_losses']);reference=None
    if result['fetch_open_interest']['status']=='native_unsupported':reasons.append('oi_native_unsupported')
    elif result['fetch_open_interest']['status']=='native_quote_value_missing':reasons.append('oi_explicit_quote_value_missing')
    elif not result['fetch_open_interest']['market_numeric_accepted']:reasons.append('oi_current_source_unavailable')
    if type(local.get('oi_usdt')) not in (int,float) or not math.isfinite(local['oi_usdt']) or local['oi_usdt']<=0:
        reasons.append('oi_original_positive_quote_policy_unready')
    if closest is None:reasons.append('oi_baseline_absent')
    elif baseline is None:reasons.append('oi_baseline_source_unknown')
    elif cache is None or cache['scope']!=canonical(dict(state['capture'].context.scope)):reasons.append('oi_baseline_scope_unknown')
    else:
        token=baseline[1]
        body=functions['runtime.inspect_original_futures_observation'](token).to_native()
        if (body['symbol']!=state['symbol'] or canonical(body['scope'])!=cache['scope']
                or body['kind']!='original_futures_public_source_observation_v1'):
            reasons.append('oi_baseline_scope_mismatch')
        else:reference=dict(observation_id=body['observation_id'],observation_sha256=digest(body),
            history_point=list(closest))
    now=local.get('now');age=None
    if type(closest) is tuple and type(now) in (int,float):
        age=now-closest[0]
        if not math.isfinite(age) or not 12*3600<=age<=26*3600:reasons.append('oi_baseline_outside_original_age_policy')
    if type(local.get('oi_change')) not in (int,float) or not math.isfinite(local['oi_change']):reasons.append('oi_change_not_numeric')
    return dict(kind='original_futures_public_funding_source_v1',schema_version=1,
        funding=result['fetch_funding_rate'],open_interest=result['fetch_open_interest'],
        oi_history=dict(current_millions_usdt=current,current_point=None if not state['current_points'] else list(state['current_points'][0]),policy_timestamp_monotonic=local.get('now'),
            selected_point=None if closest is None else list(closest),selected_age_seconds=age,
            baseline_reference=reference,change_pct=local.get('oi_change'),
            reasons=sorted(set(reasons)),ancestry_ready=not reasons),
        loaded=dict(helpers=state['helper_sha'],sdk={key:row[1] for key,row in state['sdk'].items()},
            safe_helpers={key:row[1] for key,row in state['helpers'].items()},receiver=state['receiver_manifest'],
            existing_native_route_closure_sha256=digest(state['transport']['profiles'])),
        losses=sorted(state['losses']),cost_policy='current_public_rate_not_paid_funding_v1')


def _close_original_futures_public_source(state,primary):
    """Always inert first; preserve primary and any foreign profiler owner."""
    if state is None:return None
    state['active']=False;interruption=None;result=None
    try:
        if sys.getprofile() is state['observer']:
            try:sys.setprofile(state['previous'])
            except BaseException as error:
                state['losses'].add('native_public_profiler_cleanup_unavailable')
                if primary is None and not isinstance(error,Exception):interruption=error
        else:state['losses'].add('native_public_profiler_owner_changed')
        try:state['functions']['_source_current'](state)
        except Exception:state['losses'].add('native_public_source_post_unavailable')
        except BaseException as error:
            state['losses'].add('native_public_source_post_unavailable')
            if primary is None and interruption is None:interruption=error
        try:result=state['functions']['_source_project'](state)
        except Exception:state['losses'].add('native_public_source_projection_unavailable')
        except BaseException as error:
            if primary is None and interruption is None:interruption=error
        if result is not None:result['losses']=sorted(state['losses'])
    except BaseException as error:
        state['losses'].add('native_public_cleanup_unavailable')
        if primary is None and interruption is None:interruption=error
    finally:
        try:_FUNDING_SOURCE.reset(state.pop('token'))
        except BaseException as error:
            if primary is None and interruption is None:interruption=error
        if state['losses']:
            state['capture'].counts['failures']+=1
            if state['cache'] is not None:
                owner=state['cache']['owner_ref']()
                if (owner is not None and owner.host is state['capture'].host and owner._operation is not None
                        and owner._operation.feature_capture is state['capture']
                        and owner._operation.context is state['capture'].context):owner._failures+=1
        # Source data needed by the existing same-thread emitter only. Observer
        # retains no SDK/host/helper/frame if restoration was denied.
        retained=dict(result=result,functions=state['functions'],current_points=state['current_points'],
            point_rows=state['point_rows'],cache=state['cache'])
        state.clear()
    if interruption is not None:raise interruption
    return retained


def _source_policy_group():
    """Closed original numeric/safe/admission transitive, never a callback grant."""
    from trading.native_training_qualification import _origin
    specs={
        'bot_utils.futures_funding':('get_funding_info','_finite_float_or_none','_validated_oi_history','_maybe_sweep_oi_history'),
        'config.exchange_config':('safe_fetch_funding_rate','safe_fetch_open_interest','safe_fetch_binance_oi_quote_history',
            'binance_um_oi_history_applicable','supports',
            '_finite_api_number','_valid_exchange_symbol','_safe_fetch_reservation',
            '_check_candidate_funding_deadline','_silent'),
        'bot_utils.order_utils':('explicit_trade_symbol_matches',),
        'trading.original_close_capture':('invoke_native_close_leaf','_active'),
        'bot_utils.api_budget':('try_consume_api_call','record_api_error','_validated_endpoint','_validated_ok',
            '_resolve_bot_name','_durable_endpoint_policy','_read_expected_bot_count','_db_available','_mark_db_failed',
            '_fallback_record','_fallback_burst_record','_try_fallback_admission',
            'ApiCallReservation.__post_init__','ApiCallReservation.__bool__'),
        'core.database':('check_and_consume_global_api','mark_global_api_call_error','_bounded_text_db','_required_text_db',
            '_tight_connection','_rollback_api_gate','_utcnow','_log_api_gate_error',
            '_close_failed_connection_init','_drain_retired_core_connection'),
        'sqlite_safety':('open_sqlite_rw','verify_sqlite_rw_policy','require_sqlite_rw_policy','harden_sqlite_connection',
            'apply_remaining_busy_timeout','remaining_sqlite_timeout','execute_sqlite_before_deadline',
            'commit_sqlite_before_deadline','rollback_sqlite_without_wait','_write_database_path',
            '_preflight_write_file','_close_write_failure'),
        'core.paths':('ensure_runtime_dirs',),
        'core.clock':('now_ms','now_utc','availability_time_interval_ms',
            '_availability_bound_at_locked','_clear_availability_bound_locked'),
        'bot_utils.funding_schedule':('_native_receiver',),
        'trading.oi_history_policy':('oi_history_policy_descriptor','_oi_history_number','_oi_history_utc',
            '_oi_history_interval','select_binance_oi_history','oi_history_selection_descriptor','validate_binance_oi_history_source'),
        'trading.original_persistence_receipts':('canonical','digest'),
    }
    compiled={};functions={};profiles={}
    for module,names in specs.items():
        for name in names:
            function,binding=_origin(module,name,compiled=compiled)
            key=module+'.'+name
            functions[key]=function;profiles[key]=binding.sha256
    return functions,profiles


def _source_policy_sites(functions):
    """Fixed original CALL sites with immutable PRE Code/Globals snapshots.

    The only generated-code exception is the exact existing three-field frozen
    ApiCallReservation initializer. No generated function is created or run.
    """
    import ast
    import dis
    from pathlib import Path
    from types import BuiltinFunctionType,CodeType,FunctionType
    module_indices={};sites={};aliases=[];natives={};factory_returns={};truth_sites={}
    by_definition={(fn.__module__,fn.__qualname__):('python',fn,fn.__code__,fn.__globals__)
        for fn in functions.values()}
    post=functions['bot_utils.api_budget.ApiCallReservation.__post_init__']
    truth=functions['bot_utils.api_budget.ApiCallReservation.__bool__']
    module=post.__globals__;reservation=module.get('ApiCallReservation')
    if (type(reservation) is not type or reservation.__module__!='bot_utils.api_budget'
            or reservation.__qualname__!='ApiCallReservation' or reservation.__bases__!=(object,)
            or vars(reservation).get('__post_init__') is not post
            or vars(reservation).get('__bool__') is not truth
            or inspect.getattr_static(reservation,'__new__') is not object.__new__
            or inspect.getattr_static(reservation,'__getattribute__') is not object.__getattribute__
            or 'allowed' in vars(reservation) or vars(reservation).get('row_id') is not None
            or vars(reservation).get('ledger_endpoint') is not None):
        raise ValueError('exact original reservation class required')
    initializer=vars(reservation).get('__init__')
    init_defaults=initializer.__defaults__ if type(initializer) is FunctionType else None
    if (type(initializer) is not FunctionType or initializer.__module__!='bot_utils.api_budget'
            or initializer.__qualname__!='ApiCallReservation.__init__'
            or initializer.__globals__ is not module or type(init_defaults) is not tuple
            or len(init_defaults)!=2 or init_defaults[0] is not None or init_defaults[1] is not None
            or initializer.__kwdefaults__ is not None):
        raise ValueError('original reservation initializer required')
    # This is CPython3.12 dataclasses._init_fn/_create_fn output for ONLY the
    # existing source-declared frozen three-field class. Compile is metadata;
    # no dataclass/function/factory is synthesized or invoked.
    template=("def __create_fn__(__dataclass_type_allowed__, __dataclass_type_row_id__, __dataclass_type_ledger_endpoint__, __dataclass_HAS_DEFAULT_FACTORY__, __dataclass_builtins_object__, __dataclass_dflt_row_id__, __dataclass_dflt_ledger_endpoint__, __dataclass_return_type__):\n"
        " def __init__(self,allowed:__dataclass_type_allowed__,row_id:__dataclass_type_row_id__=__dataclass_dflt_row_id__,ledger_endpoint:__dataclass_type_ledger_endpoint__=__dataclass_dflt_ledger_endpoint__)->__dataclass_return_type__:\n"
        "  __dataclass_builtins_object__.__setattr__(self,'allowed',allowed)\n"
        "  __dataclass_builtins_object__.__setattr__(self,'row_id',row_id)\n"
        "  __dataclass_builtins_object__.__setattr__(self,'ledger_endpoint',ledger_endpoint)\n"
        "  self.__post_init__()\n return __init__")
    generated=compile(template,'<string>','exec',dont_inherit=True,optimize=sys.flags.optimize)
    creator=next(code for code in generated.co_consts if type(code) is CodeType)
    expected=next(code for code in creator.co_consts if type(code) is CodeType)
    init_code=initializer.__code__
    attributes=('co_code','co_consts','co_names','co_varnames','co_freevars','co_cellvars',
        'co_argcount','co_posonlyargcount','co_kwonlyargcount','co_flags','co_exceptiontable','co_stacksize')
    if (sys.version_info[:3]!=(3,12,10) or init_code.co_filename!='<string>'
            or any(getattr(init_code,key)!=getattr(expected,key) for key in attributes)
            or init_code.co_freevars!=('__dataclass_builtins_object__',)
            or initializer.__closure__ is None or len(initializer.__closure__)!=1
            or initializer.__closure__[0].cell_contents is not object):
        raise ValueError('closed original reservation generated initializer differs')
    constructor=('reservation',reservation,initializer,init_code,module,
        post,post.__code__,post.__globals__)
    by_definition[('bot_utils.api_budget','ApiCallReservation')]=constructor
    aliases.append((post,'ApiCallReservation',reservation))
    for native_module,name in (('math','isfinite'),('time','time'),('time','monotonic'),('time','monotonic_ns')):
        loaded=__import__(native_module);actual=getattr(loaded,name)
        if type(actual) is not BuiltinFunctionType or actual.__module__!=native_module or actual.__name__!=name:
            raise ValueError('original native numeric/monotonic builtin required')
        natives[(native_module,name)]=(loaded,actual)
    for function in functions.values():
        module_name=function.__module__;path=Path(function.__code__.co_filename)
        if module_name not in module_indices:
            raw=path.read_bytes()
            if len(raw)>2*1024*1024:raise ValueError('bounded original policy source required')
            tree=ast.parse(raw);imports={};definitions={};call_nodes=[];module_truth_positions=set()
            for node in tree.body:
                if isinstance(node,ast.ImportFrom) and node.level==0 and node.module:
                    for item in node.names:imports[item.asname or item.name]=(node.module,item.name)
                elif isinstance(node,ast.Import):
                    for item in node.names:imports[item.asname or item.name]=(item.name,None)
                elif isinstance(node,(ast.FunctionDef,ast.ClassDef)):
                    definitions[node.name]=(module_name,node.name)
            # Source-only metadata, shared only within this fresh invocation.
            # Keep BFS CALL order and duplicates; resolve live aliases below.
            for node in ast.walk(tree):
                if isinstance(node,ast.ImportFrom) and node.level==0 and node.module:
                    for item in node.names:
                        target=(node.module,item.name)
                        if target in by_definition:imports.setdefault(item.asname or item.name,target)
                if isinstance(node,ast.Call):call_nodes.append(node)
                if (isinstance(node,ast.If) and isinstance(node.test,ast.UnaryOp)
                        and isinstance(node.test.op,ast.Not) and isinstance(node.test.operand,ast.Name)
                        and node.test.operand.id=='reservation'):
                    value=node.test.operand
                    module_truth_positions.add((value.lineno,value.end_lineno,value.col_offset,value.end_col_offset))
            # Invocation-local source DATA only: no loaded function, namespace,
            # binding, policy decision, or qualification result is retained.
            # Preserve ast.walk order and duplicate candidate positions.
            call_candidates=[]
            for node in call_nodes:
                if isinstance(node.func,ast.Name):
                    alias=node.func.id;target=definitions.get(alias,imports.get(alias))
                    if target in by_definition:
                        position=(node.lineno,node.end_lineno,node.col_offset,node.end_col_offset)
                        call_candidates.append(('name',alias,target,position))
                elif isinstance(node.func,ast.Attribute) and isinstance(node.func.value,ast.Name):
                    alias=node.func.value.id;target=imports.get(alias)
                    if target is not None and target[1] is None:
                        target=(target[0],node.func.attr)
                        if target in natives:
                            position=(node.lineno,node.end_lineno,node.col_offset,node.end_col_offset)
                            call_candidates.append(('attribute',alias,target,position))
            module_indices[module_name]=(tuple(call_candidates),module_truth_positions)
        call_candidates,module_truth_positions=module_indices[module_name]
        calls={};truth_positions=set()
        if function in (functions['config.exchange_config.safe_fetch_funding_rate'],
                functions['config.exchange_config.safe_fetch_open_interest']):
            truth_positions=module_truth_positions
        for kind,alias,target,position in call_candidates:
            call=None
            if kind=='name':
                call=by_definition.get(target)
                if call is not None and alias in function.__globals__:
                    aliases.append((function,alias,call[1]))
            else:
                native=natives.get(target)
                if native is not None:
                    call=('native',native[1]);aliases.append((function,alias,native[0]))
            if call is not None:
                if position in calls and calls[position]!=call:raise ValueError('ambiguous original policy CALL')
                calls[position]=call
        stack=[function.__code__]
        while stack:
            code=stack.pop();instructions=list(dis.get_instructions(code,show_caches=True))
            stack.extend(item for item in code.co_consts if type(item) is CodeType)
            for i,instruction in enumerate(instructions):
                p=instruction.positions;position=(p.lineno,p.end_lineno,p.col_offset,p.end_col_offset)
                if instruction.opname in ('POP_JUMP_IF_TRUE','POP_JUMP_IF_FALSE') and position in truth_positions:
                    truth_sites[(code,instruction.offset)]=(function.__globals__,
                        by_definition[('bot_utils.api_budget','ApiCallReservation.__bool__')])
                if instruction.opname!='CALL':continue
                call=calls.get(position)
                if call is None:continue
                if call is constructor:
                    if (function is not functions['bot_utils.api_budget.try_consume_api_call']
                            or code.co_qualname!='try_consume_api_call.<locals>._result'):
                        raise ValueError('closed original reservation factory caller required')
                    factory_returns[code]=(function.__globals__,constructor)
                end=i+1
                while end<len(instructions) and instructions[end].opname=='CACHE':end+=1
                limit=instructions[end].offset if end<len(instructions) else len(code.co_code)
                for offset in range(instruction.offset,limit,2):sites[(code,offset)]=(function.__globals__,call)
    if len(factory_returns)!=1 or len(truth_sites)!=2:
        raise ValueError('unique original reservation factory and two safe truth sites required')
    # The generated initializer calls the genuine source-defined post-init.
    # Every mapped CALL is consumed through PRE Code/Globals, never fn.__code__.
    instructions=list(dis.get_instructions(init_code,show_caches=True))
    post_call=by_definition[('bot_utils.api_budget','ApiCallReservation.__post_init__')]
    post_sites=0
    for i,instruction in enumerate(instructions):
        if instruction.opname!='CALL' or instruction.positions.lineno!=6:continue
        end=i+1
        while end<len(instructions) and instructions[end].opname=='CACHE':end+=1
        limit=instructions[end].offset if end<len(instructions) else len(init_code.co_code)
        for offset in range(instruction.offset,limit,2):sites[(init_code,offset)]=(module,post_call)
        post_sites+=1
    if post_sites!=1:raise ValueError('original generated post-init CALL required')
    for function,name,original in aliases:
        if function.__globals__.get(name) is not original:
            raise ValueError('original policy defining/imported alias differs')
    return dict(functions=functions,sites=sites,aliases=aliases,natives=natives,
        snapshots=tuple(row for row in by_definition.values() if row[0]=='python'),
        constructor=constructor,factory_returns=factory_returns,reservation_calls={},truth_sites=truth_sites)


def _source_policy_current(policy):
    for _,function,code,namespace in policy['snapshots']:
        if function.__code__ is not code or function.__globals__ is not namespace:
            raise ValueError('original policy PRE Code/Globals changed')
    for function,name,expected in policy['aliases']:
        if function.__globals__.get(name) is not expected:
            raise ValueError('original policy consumed alias changed')
    for (module,name),(loaded,expected) in policy['natives'].items():
        if sys.modules.get(module) is not loaded or getattr(loaded,name,None) is not expected:
            raise ValueError('original numeric/monotonic native changed')
    _,cls,initializer,code,namespace,post,post_code,post_globals=policy['constructor']
    truth=policy['functions']['bot_utils.api_budget.ApiCallReservation.__bool__']
    init_defaults=initializer.__defaults__
    if (type(cls) is not type or vars(cls).get('__init__') is not initializer
            or initializer.__code__ is not code or initializer.__globals__ is not namespace
            or type(init_defaults) is not tuple or len(init_defaults)!=2
            or init_defaults[0] is not None or init_defaults[1] is not None
            or initializer.__kwdefaults__ is not None
            or vars(cls).get('__post_init__') is not post or post.__code__ is not post_code
            or vars(cls).get('__bool__') is not truth
            or post.__globals__ is not post_globals or initializer.__closure__ is None
            or len(initializer.__closure__)!=1 or initializer.__closure__[0].cell_contents is not object):
        raise ValueError('original reservation class/constructor changed')


def _source_policy_event(state,frame,event,arg):
    policy=state['policy']
    if event=='call':
        caller=frame.f_back
        if caller is None:return
        item=policy['sites'].get((caller.f_code,caller.f_lasti))
        truth=policy['truth_sites'].get((caller.f_code,caller.f_lasti))
        if item is None and truth is not None:
            expected=truth[1];actual=frame.f_locals.get('self')
            if (caller.f_globals is not truth[0] or frame.f_code is not expected[2]
                    or frame.f_globals is not expected[3]
                    or type(actual) is not policy['constructor'][1]
                    or actual is not caller.f_locals.get('reservation')):
                state['losses'].add('original_policy_call_target_changed')
            return
        if item is None or caller.f_globals is not item[0]:return
        expected=item[1]
        if expected[0]=='python':
            valid=frame.f_code is expected[2] and frame.f_globals is expected[3]
        elif expected[0]=='reservation':
            actual=frame.f_locals.get('self')
            valid=(frame.f_code is expected[3] and frame.f_globals is expected[4]
                and type(actual) is expected[1])
            if valid:
                if len(policy['reservation_calls'])>=32:valid=False
                else:policy['reservation_calls'][id(caller)]=actual
        else:valid=False
        if not valid:state['losses'].add('original_policy_call_target_changed')
    elif event=='c_call':
        item=policy['sites'].get((frame.f_code,frame.f_lasti))
        if item is None or frame.f_globals is not item[0]:return
        expected=item[1]
        if expected[0]!='native' or arg is not expected[1]:
            state['losses'].add('original_policy_call_target_changed')
    elif event=='return':
        factory=policy['factory_returns'].get(frame.f_code)
        if factory is None or frame.f_globals is not factory[0]:return
        actual=policy['reservation_calls'].pop(id(frame),None)
        if frame.f_locals.get('return_reservation') is not True:return
        cls=factory[1][1]
        if (type(arg) is not cls or arg is not actual
                or type(frame.f_locals.get('allowed')) is not bool
                or vars(arg).get('allowed') is not frame.f_locals['allowed']
                or vars(arg).get('row_id')!=frame.f_locals.get('row_id')
                or vars(arg).get('ledger_endpoint')!=frame.f_locals.get('ledger_endpoint')):
            state['losses'].add('original_policy_call_target_changed')


def _history_decoder_sources(state):
    """Adapt the existing SPOT decoder heads before profile activation only."""
    if 'fetch_open_interest_history' not in state['sdk']:
        return None
    functions={};profiles={};bound=state['functions']
    for key,name in (('decoder','on_json_response'),('parser','parse_json'),('fetch','fetch')):
        function,manifest,module,qualname=state['sdk'][name]
        functions[key]=(function,function.__code__,function.__globals__)
        profiles[key]=dict(module=module,qualname=qualname,manifest_sha256=manifest)
    for key,name in (('loads','json.loads'),('snapshot','_json_decoder_snapshot'),
            ('event','_native_json_event'),('data','_data'),('policy','_native_json_policy'),
            ('integer','_native_json_integer'),('mode','_native_json_mode'),
            ('dispatch','_json_decoder_dispatch_sources'),('scanner','_native_json_scanner_current')):
        function=bound['decoder.'+name]
        functions[key]=(function,function.__code__,function.__globals__)
        profiles[key]=dict(module=function.__module__,qualname=function.__qualname__,
            manifest_sha256=state['helper_sha']['decoder.'+name])
    # This existing factory performs source I/O; it is never called by events.
    dispatch=functions['dispatch'][0]()
    functions.update(dispatch['functions']);profiles.update(dispatch['profiles'])
    profiles['decode_code']=dict(kind='original_json_decoder_decode_code_only_v1',
        code_sha256=dispatch['decode_code_sha256'],native_whitespace_default_pattern=r'[ \t\n\r]*',
        native_whitespace_default_flags=120,defaults_qualified_by_codehash=False)
    heads=dict(functions=functions,profiles=profiles,json_module=sys.modules['json'],dispatch=dispatch)
    tags={functions[key][1]:(tag,functions[key][2]) for key,tag in
        (('decoder','native_json_decode'),('loads','native_json_loads'),('ctor','native_json_ctor'),
         ('decode_value','native_json_decode_value'),('raw_decode','native_json_raw_decode'))}
    return dict(decoder_heads=heads,decoder_pre=functions['snapshot'][0](state['receiver'],heads),
        decoder_post=None,decoder_invalid=False,decoder_frames={},loads_frames={},dispatch_frames={},
        decoder_records=[],raw_frames={},raw_responses=[],receiver_id=id(state['receiver']),tags=tags)


def _history_decoder_current(state):
    """Only saved Code/Globals/alias pointers in callbacks, never source I/O."""
    call=state['history'].get('decoder_call')
    if call is None:
        return True
    heads=call['decoder_heads'];functions=heads['functions']
    for key,(function,code,namespace) in functions.items():
        if function.__code__ is not code or function.__globals__ is not namespace:
            return False
        if key in ('loads','snapshot','event','data','policy','integer','mode','dispatch','scanner'):
            if namespace.get(function.__name__) is not function:
                return False
    # The same actual V3 snapshot also closes decoder/scanner class attributes.
    snapshot=functions['snapshot'][0](state['receiver'],heads)
    return snapshot==call['decoder_pre'] and snapshot['valid'] is True


def _history_row(state,row):
    """Separate history projection: all known native/unified fields, no64-tree."""
    allowed={'symbol','fundingRate','lastFundingRate','fundingTime','nextFundingTime','nextUpdate',
        'fundingRateInterval','ratePeriod','collectCycle','nextSettleTime','fundingTimestamp',
        'nextFundingTimestamp','interval','timestamp','time','ts','openInterestValue','sumOpenInterestValue',
        'sumOpenInterestUsd','openInterestAmount','openInterest','sumOpenInterest','size','holdVol',
        'CMCCirculatingSupply','datetime','baseVolume','quoteVolume'}
    if type(row)is not dict or not set(row)<=allowed:
        raise ValueError('closed history native/unified public row required')
    result={key:state['functions']['_public_scalar'](value)for key,value in row.items()}
    if any(type(value)is dict for value in result.values()):
        raise ValueError('exact primitive history values required')
    return result


def _history_members(state,raw):
    h=state['history']
    if h['raw_object']is not None or type(raw)is not list or not 1<=len(raw)<=313:
        h['reasons'].add('history_request_budget');return
    projected=[state['functions']['_history_row'](state,row)for row in raw]
    if len(state['functions']['persistence.canonical'](projected))>262144:
        h['reasons'].add('history_request_budget');return
    h['raw_object']=raw;h['raw_rows']=projected
    h['raw_members']={id(row):(row,i,projected[i])for i,row in enumerate(raw)}
    if len(h['raw_members'])!=len(raw):h['reasons'].add('history_mapping_unavailable')


def _history_wire_verified(state):
    h=state['history'];wire=h.get('wire');request=h.get('request');native=h.get('native')
    if wire is None or request is None or native is None:return False
    url,method,body=wire;market=native[2]
    if type(url)is not str or len(url)>4096 or method!='GET'or body is not None or type(market)is not dict:return False
    head,separator,query=url.partition('?')
    if not separator or '://'not in head:return False
    path='/'+head.split('://',1)[1].partition('/')[2]
    if path!='/futures/data/openInterestHist':return False
    actual={}
    for item in query.split('&'):
        key,sep,value=item.partition('=')
        if not sep or key in actual:return False
        actual[key]=value
    expected={'symbol':market['id'],'period':'5m','limit':'313',
        'startTime':str(request['since']),'endTime':str(request['endTime'])}
    return actual==expected


def _history_source_event(state,frame,event,arg):
    """Same existing profiler, own helper/receiver/frames, no source I/O/RPC."""
    if 'fetch_open_interest_history'not in state['sdk']:return
    f=state['functions'];same=f['_same_frame'];h=state['history']
    measured_ns=state['policy']['natives'][('time','monotonic_ns')][1]
    def native_frame(role):
        code,namespace=state['history_sdk_frames'][role]
        return frame.f_code is code and frame.f_globals is namespace
    call=h.get('decoder_call')
    if call is not None and event in ('call','return'):
        role=call['tags'].get(frame.f_code)
        if (role is not None and frame.f_globals is role[1]
                and f['_source_below'](state,frame,'fetch_open_interest_history')):
            if not f['_history_decoder_current'](state):call['decoder_invalid']=True
            call['decoder_heads']['functions']['event'][0](
                call,frame,role[0],'start' if event=='call' else 'return',arg)
            return
    safe=state['helpers']['fetch_open_interest_history'][0]
    if same(frame,safe)and frame.f_locals.get('ex')is state['exchange']and frame.f_locals.get('symbol')==state['symbol']:
        parent=frame.f_back
        if parent is None or not same(parent,state['helper']):return
        if event=='call':h['route']=True;h['safe_calls']+=1
        elif event=='return':
            h['safe']=(arg,{key:frame.f_locals.get(key)for key in
                ('rows','selection','before','after','started','read_started','finished','reservation','retry_reservation')},measured_ns())
        return
    clock=state['policy']['functions']['core.clock.availability_time_interval_ms']
    if event=='return'and same(frame,clock)and frame.f_back is not None and same(frame.f_back,safe):
        if len(h['clock_reads'])>=2:h['reasons'].add('history_mapping_unavailable')
        else:h['clock_reads'].append(arg)
    if frame.f_locals.get('self')is not state['receiver']:return
    if native_frame('fetch_open_interest_history'):
        if event=='call':
            if call is not None:
                call['decoder_pre']=call['decoder_heads']['functions']['snapshot'][0](state['receiver'],call['decoder_heads'])
            params=frame.f_locals.get('params');h['history_calls']+=1
            if type(params)is dict and set(params)=={'endTime','paginate','maxRetriesOnFailure'}:
                h['request']=dict(symbol=frame.f_locals.get('symbol'),timeframe=frame.f_locals.get('timeframe'),
                    since=frame.f_locals.get('since'),limit=frame.f_locals.get('limit'),**params)
        elif event=='return':
            market=frame.f_locals.get('market');keys=('id','symbol','type','swap','contract','linear','inverse','quote','settle')
            descriptor=None if type(market)is not dict else {key:f['_public_scalar'](market.get(key))for key in keys}
            h['native']=(arg,measured_ns(),descriptor)
            if call is not None:
                call['decoder_post']=call['decoder_heads']['functions']['snapshot'][0](state['receiver'],call['decoder_heads'])
        return
    if not f['_source_below'](state,frame,'fetch_open_interest_history'):return
    if native_frame('fetch'):
        if event=='call':
            url=frame.f_locals.get('url');route='other'
            if type(url)is str and len(url)<=4096 and '://'in url:
                path='/'+url.split('://',1)[1].partition('/')[2].partition('?')[0]
                if path=='/futures/data/openInterestHist':route='history'
                elif path=='/fapi/v1/time':route='clock'
            if route=='history':h['fetch_calls']+=1
            elif route=='clock':h['clock_calls']+=1
            else:h['reasons'].add('history_request_budget')
            if len(h['fetch_frames'])>=4:h['reasons'].add('history_request_budget');return
            h['fetch_frames'][id(frame)]=(route,measured_ns(),
                (url,frame.f_locals.get('method'),frame.f_locals.get('body')))
            if call is not None and route=='history':call['raw_frames'][id(frame)]=h['fetch_frames'][id(frame)]
            if h['fetch_calls']>2 or h['clock_calls']>2:h['reasons'].add('history_request_budget')
        elif event=='return':
            observed=h['fetch_frames'].pop(id(frame),None)
            if observed is None:h['reasons'].add('history_mapping_unavailable');return
            if call is not None and observed[0]=='history':call['raw_frames'].pop(id(frame),None)
            if observed[0]=='history'and type(arg)is list:
                if call is not None:
                    if len(call['raw_responses'])>=2:call['decoder_invalid']=True
                    else:call['raw_responses'].append(dict(fetch_id=id(frame),value=arg))
                h['fetch_call_ns']=observed[1];h['fetch_return_ns']=measured_ns();h['wire']=observed[2]
                try:f['_history_members'](state,arg)
                except Exception:h['reasons'].add('history_mapping_unavailable')
        return
    if event!='return':return
    if native_frame('parse_open_interest')and type(arg)is dict:
        raw=frame.f_locals.get('interest');member=h['raw_members'].get(id(raw))
        try:
            if(member is not None and member[0]is raw and arg.get('info')is raw
                    and f['_history_row'](state,raw)==member[2]and len(h['parsers'])<313):
                unified=f['_history_row'](state,{key:value for key,value in arg.items()if key!='info'})
                h['parsers'].append((arg,member[1],measured_ns(),unified))
            else:h['reasons'].add('history_mapping_unavailable')
        except Exception:h['reasons'].add('history_mapping_unavailable')
    elif native_frame('parse_open_interests_history'):
        h['history_parser']=(arg,measured_ns())


def _history_source_project(state):
    f=state['functions'];h=state['history'];result=f['_source_project_legacy'](state)
    policy=f['history.oi_history_policy_descriptor']();native=h.get('native');safe=h.get('safe')
    call=h['decoder_call'];decoder=call['decoder_heads']['functions']['policy'][0](call)
    body=dict(kind='original_binance_um_oi_quote_history_source_v1',schema_version=1,
        policy=policy,policy_sha256=f['persistence.digest'](policy),native_json_decoding=decoder,
        status='source_unavailable',request=h.get('request'),
        raw_rows=h['raw_rows'],mapped_rows=[],native_market=None if native is None else native[2],
        fetch_call_monotonic_ns=h.get('fetch_call_ns'),fetch_return_monotonic_ns=h.get('fetch_return_ns'),
        history_parser_return_monotonic_ns=None if h.get('history_parser')is None else h['history_parser'][1],
        native_return_monotonic_ns=None if native is None else native[1],safe_return_monotonic_ns=None if safe is None else safe[2],
        history_SDK_invocations=h['history_calls'],history_fetch_attempts=h['fetch_calls'],
        clock_fetch_attempts=h['clock_calls'],physical_http_hops_verified=False,
        pre_request_UTC_interval_ms=None,post_return_UTC_interval_ms=None,budget_started_monotonic=None,
        read_started_monotonic=None,read_finished_monotonic=None,wire_request_verified=f['_history_wire_verified'](state),
        source_mapping_observed=False,actually_consumed=False,selection=None,
        reason_codes=['history_source_unavailable'],native_qualified=False,cash_label_qualified=False,model_qualified=False,training_qualified=False)
    rows=None if native is None else native[0];mapped=[]
    if type(rows)is list and len(rows)<=313:
        for row in rows:
            matches=[item for item in h['parsers']if item[0]is row]
            if len(matches)!=1:break
            item=matches[0]
            try:unified=f['_history_row'](state,{key:value for key,value in row.items()if key!='info'})
            except Exception:break
            if unified!=item[3]or row.get('info')is not h['raw_object'][item[1]]:break
            mapped.append(dict(raw_index=item[1],unified=unified,parser_return_monotonic_ns=item[2]))
        body['mapped_rows']=mapped
    try:
        raw_current=(type(h['raw_object'])is list and len(h['raw_object'])==len(h['raw_rows'])
            and all(h['raw_members'].get(id(raw),(None,))[0]is raw
                and f['_history_row'](state,raw)==h['raw_rows'][i]for i,raw in enumerate(h['raw_object'])))
    except Exception:raw_current=False;h['reasons'].add('history_mapping_unavailable')
    complete=(raw_current and h['safe_calls']==h['history_calls']==1 and 1<=h['fetch_calls']<=2
        and 0<=h['clock_calls']<=2 and not h['fetch_frames']and not h['reasons']
        and type(rows)is list and 0<len(rows)==len(mapped)<=313 and h.get('history_parser')is not None
        and h['history_parser'][0]is rows and body['wire_request_verified']and safe is not None)
    body['source_mapping_observed']=bool(complete)
    consumed=False;selection=None
    if safe is not None and type(safe[0])is dict:
        value,local,_=safe;selection=value.get('selection')
        helper=state['helper_return'][1]
        consumed=(complete and value.get('rows')is rows and local['rows']is rows
            and type(selection)is dict and selection is local['selection']
            and helper.get('history_read')is value and helper.get('selection')is selection
            and len(h['clock_reads'])==2 and local['before']is h['clock_reads'][0]and local['after']is h['clock_reads'][1]
            and value.get('history_SDK_invocations')==1 and value.get('history_admission_slots')==2
            and value.get('physical_http_hops_verified')is False)
        body.update(pre_request_UTC_interval_ms=local['before'],post_return_UTC_interval_ms=local['after'],
            budget_started_monotonic=local['started'],read_started_monotonic=local['read_started'],read_finished_monotonic=local['finished'])
        if consumed:
            body['selection']=f['history.oi_history_selection_descriptor'](selection,rows)
            body['actually_consumed']=True;body['status']='native_consumed'
            body['reason_codes']=sorted(set(selection['reason_codes']))
    if not consumed and h['reasons']:body['reason_codes']=sorted(h['reasons'])
    # Leave bounded room for the unchanged source/header/manifests envelope.
    # Oversized representation stays unready; funding data remains preserved.
    if len(f['persistence.canonical'](body))+len(f['persistence.canonical'](result))>250000:
        body.update(raw_rows=[],mapped_rows=[],source_mapping_observed=False,actually_consumed=False,
            status='source_unavailable',selection=None,reason_codes=['history_request_budget'])
        consumed=False;complete=False;mapped=[]
    mode=call['decoder_heads']['functions']['mode'][0](decoder)
    integer=call['decoder_heads']['functions']['integer'][0]
    typed=(mode!='unknown' and all(type(item['unified'].get('timestamp')) is int
        and integer(body['raw_rows'][item['raw_index']].get('timestamp'),mode)==item['unified']['timestamp']
        and item['unified']['timestamp']>0 for item in body['mapped_rows']))
    if mode=='unknown' or (body['selection'] is not None
            and body['selection']['current_quote'] is not None and not typed):
        body['reason_codes']=sorted(set(body['reason_codes'])|{'history_decoder_policy_unknown'})
    f['history.validate_binance_oi_history_source'](body,symbol=state['symbol'])
    current=body['selection'];market=body['native_market']
    market_bound=(type(market)is dict and market['symbol']==state['symbol']and market['type']=='swap'
        and market['swap']is True and market['contract']is True and market['linear']is True
        and market['inverse']is False and market['quote']=='USDT'and market['settle']=='USDT')
    current_accepted=bool(consumed and market_bound and current is not None and current['current_millions']is not None)
    selected_current=None if current is None else current['current_row_index'];source=None
    if selected_current is not None and complete:
        item=mapped[selected_current];raw_index=item['raw_index']
        source=dict(raw={key:value for key,value in h['raw_rows'][raw_index].items()if key in _PUBLIC_FIELDS},path=[raw_index],
            unified={key:value for key,value in item['unified'].items()if key in _PUBLIC_FIELDS},
            parser_return_monotonic_ns=item['parser_return_monotonic_ns'],native_return_monotonic_ns=native[1],
            fetch_return_monotonic_ns=h['fetch_return_ns'],native_market=market,catalog_origin_verified=False)
    result['open_interest']=dict(status='native_consumed'if consumed and source is not None else'source_unavailable',
        capability=None,native_parser_mapping_observed=source is not None,actually_consumed=bool(consumed and source is not None),
        source=source,consumer_unit='millions_USDT',actual_consumer_scalar=state['helper_return'][0][1],
        market_numeric_accepted=current_accepted)
    change=None if current is None else current['change_pct']
    result['oi_history']=dict(current_millions_usdt=None if current is None else current['current_millions'],
        current_point=None,policy_timestamp_monotonic=None,selected_point=None,selected_age_seconds=None,
        baseline_reference=None,change_pct=change,reasons=['oi_native_UTC_history_cohort'],ancestry_ready=False)
    result['oi_quote_history']=body
    return result


def _source_project(state):
    if state['history']['route']:return state['functions']['_history_source_project'](state)
    return state['functions']['_source_project_legacy'](state)
