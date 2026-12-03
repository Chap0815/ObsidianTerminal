"""Bounded MEXC Entry descriptor DATA; no capture or financial authority."""
import ast
import inspect
import sys
from hashlib import sha256
from pathlib import Path
from types import FunctionType, MethodType, ModuleType

_READ_TYPE, _READ_STR = type, str
_READ_FUNCTION, _READ_MODULE = FunctionType, ModuleType
_READ_ERROR = ValueError
_READ_BUILTINS, _READ_NAMESPACE = sys.modules['builtins'], globals()
_READ_SCALARS = tuple((name, vars(_READ_BUILTINS)[name]) for name in (
    'type', 'str', 'dict', 'list', 'tuple', 'int', 'object', 'len', 'any', 'all', 'vars', 'getattr', 'ValueError'))


def inspect_mexc_admin_descriptor(receiver, native, role):
    """Validate one actual 4.5.64 descriptor and native method; no request is issued."""
    from trading.native_training_qualification import _origin
    from importlib import import_module
    mexc_module=import_module('ccxt.mexc')
    from trading.original_persistence_receipts import canonical
    external_read = (_READ_TYPE(role) is _READ_STR
                     and role == 'exchange.contractPrivateGetOrderExternalSymbolExternalOid')
    if external_read:
        for name, original in _READ_SCALARS:
            if (_READ_NAMESPACE.get(name, original) is not original
                    or _READ_BUILTINS.__dict__.get(name) is not original):
                raise _READ_ERROR('original MEXC read scalar dispatch changed')
    def read_origin(module_name, path):
        # _origin compares metadata before its codec runs. Fence the actual raw
        # head first, then bind that same alias/code across qualification.
        module = sys.modules.get(module_name)
        if (_READ_TYPE(module) is not _READ_MODULE
                or _READ_TYPE(module.__dict__.get('__name__')) is not _READ_STR
                or _READ_TYPE(module.__dict__.get('__file__')) is not _READ_STR
                or module.__dict__['__name__'] != module_name):
            raise _READ_ERROR('native MEXC read source module required')
        namespace = module.__dict__
        parts = path.split('.')
        owner = namespace if len(parts) == 1 else namespace.get(parts[0])
        if len(parts) == 2:
            if (_READ_TYPE(owner) is not _READ_TYPE
                    or _READ_TYPE(owner.__dict__.get('__module__')) is not _READ_STR
                    or _READ_TYPE(owner.__name__) is not _READ_STR
                    or _READ_TYPE(owner.__qualname__) is not _READ_STR
                    or owner.__dict__['__module__'] != module_name
                    or owner.__name__ != parts[0] or owner.__qualname__ != parts[0]):
                raise _READ_ERROR('native MEXC read source class required')
            slot = owner.__dict__
        elif len(parts) == 1:
            slot = namespace
        else:
            raise _READ_ERROR('unsupported MEXC read source path')
        function = slot.get(parts[-1])
        if (_READ_TYPE(function) is not _READ_FUNCTION
                or _READ_TYPE(function.__module__) is not _READ_STR
                or _READ_TYPE(function.__qualname__) is not _READ_STR
                or _READ_TYPE(function.__name__) is not _READ_STR
                or _READ_TYPE(function.__code__.co_filename) is not _READ_STR
                or function.__module__ != module_name or function.__qualname__ != path
                or function.__name__ != parts[-1] or function.__globals__ is not namespace
                or (function.__defaults__ is not None and type(function.__defaults__) is not tuple)
                or (function.__kwdefaults__ is not None and (type(function.__kwdefaults__) is not dict
                    or any(type(key) is not str for key in function.__kwdefaults__)))):
            raise _READ_ERROR('native MEXC read source function metadata required')
        code, defaults, keywords, cells = (function.__code__, function.__defaults__,
                                         function.__kwdefaults__, function.__closure__)
        original, binding = _origin(module_name, path)
        if (original is not function or sys.modules.get(module_name) is not module
                or module.__dict__ is not namespace or slot.get(parts[-1]) is not function
                or (len(parts) == 2 and namespace.get(parts[0]) is not owner)
                or function.__code__ is not code or function.__globals__ is not namespace
                or function.__defaults__ is not defaults or function.__kwdefaults__ is not keywords
                or function.__closure__ is not cells):
            raise _READ_ERROR('MEXC read source head changed during qualification')
        return original, binding
    def read_route(values):
        # Closed native values, independent of the public canonical helper.
        return (type(values) is list and len(values) == 4
            and type(values[0]) is str and type(values[1]) is list and len(values[1]) == 2
            and all(type(item) is str for item in values[1]) and type(values[2]) is str
            and type(values[3]) is dict and len(values[3]) == 1
            and all(type(key) is str for key in values[3]) and type(values[3].get('cost')) is int
            and values[0] == 'order/external/{symbol}/{external_oid}'
            and values[1] == ['contract', 'private'] and values[2] == 'GET'
            and values[3]['cost'] == 2)
    if type(receiver) is not mexc_module.mexc or type(native) is not MethodType:
        raise ValueError('actual MEXC receiver and bound setter required')
    if role not in ('exchange.set_leverage','exchange.contractPrivatePostPositionChangeLeverage',
                    'exchange.contractPrivateGetOrderExternalSymbolExternalOid'):
        raise ValueError('unsupported MEXC admin role')
    if native.__self__ is not receiver:
        raise ValueError('actual MEXC receiver differs')
    matcher,mb=(read_origin if external_read else _origin)('trading.loaded_code_identity','FrozenFunction.matches')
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
    ctor,cb=(read_origin if external_read else _origin)('ccxt.base.types','Entry.__init__')
    getter,gb=(read_origin if external_read else _origin)('ccxt.base.types','Entry.__get__')
    entry_class=ctor.__globals__.get('Entry')
    if (type(entry_class) is not type or vars(entry_class).get('__init__') is not ctor
            or vars(entry_class).get('__get__') is not getter):raise ValueError('original Entry class required')
    if external_read and (len(entry_class.__bases__) != 1 or entry_class.__bases__[0] is not object
            or any(name in entry_class.__dict__ for name in ('path', 'api', 'method', 'config', 'unbound_method',
                                                            '__new__', '__getattribute__', '__setattr__'))
            or entry_class.__new__ is not object.__new__
            or entry_class.__getattribute__ is not object.__getattribute__
            or entry_class.__setattr__ is not object.__setattr__):
        raise ValueError('original MEXC read Entry object dispatch required')
    name='contractPrivatePostPositionChangeLeverage'
    snake='contract_private_post_position_change_leverage'
    if external_read:
        name='contractPrivateGetOrderExternalSymbolExternalOid'
        snake='contract_private_get_order_external_symbol_external_oid'
    module=sys.modules.get('ccxt.abstract.mexc')
    if type(module) is not ModuleType:raise ValueError('original MEXC Entry module required')
    owner=vars(module).get('ImplicitAPI')
    if external_read and (type(owner) is not type or type(vars(owner).get('__module__')) is not str
            or type(owner.__name__) is not str or type(module.__dict__.get('__name__')) is not str
            or type(module.__dict__.get('__file__')) is not str):
        raise ValueError('native MEXC read owner metadata required')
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
    metadata=['position/change_leverage',['contract','private'],'POST',{'cost':2}]
    if external_read:
        metadata=['order/external/{symbol}/{external_oid}',['contract','private'],'GET',{'cost':2}]
    if (len(calls)!=1 or type(calls[0]) is not ast.Call or type(calls[0].func) is not ast.Name
            or calls[0].func.id!='Entry' or calls[0].keywords or len(calls[0].args)!=4):
        raise ValueError('MEXC route source differs')
    source_values=[ast.literal_eval(x) for x in calls[0].args]
    if (not read_route(source_values) if external_read else canonical(source_values)!=canonical(metadata)):
        raise ValueError('MEXC route source differs')
    function=descriptor.unbound_method
    if external_read and (type(descriptor.path) is not str or type(descriptor.api) is not list
            or len(descriptor.api) != 2 or any(type(item) is not str for item in descriptor.api)
            or type(descriptor.method) is not str or type(descriptor.config) is not dict
            or len(descriptor.config) != 1 or any(type(key) is not str for key in descriptor.config)
            or type(descriptor.config.get('cost')) is not int
            or type(function) is not FunctionType or type(function.__qualname__) is not str
            or type(function.__module__) is not str or function.__module__ != 'ccxt.base.types'):
        raise ValueError('native MEXC read Entry metadata required')
    live_route=[descriptor.path,descriptor.api,descriptor.method,descriptor.config]
    if ((not read_route(live_route) if external_read else canonical(live_route)!=canonical(metadata))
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
    if role=='exchange.set_leverage':
        method,binding=_origin('ccxt.mexc','mexc.set_leverage')
        if (native.__func__ is not method or inspect.getattr_static(receiver,'set_leverage') is not method
                or not checked(binding,method)):raise ValueError('MEXC leverage source differs')
        method_sha=binding.sha256
    else:
        if native.__func__ is not function:raise ValueError('MEXC native setter differs')
        method_sha=None
    with path.open('rb') as f:post=f.read(2*1024*1024+1)
    if post!=raw or sys.modules.get('ccxt.abstract.mexc') is not module or Path(module.__file__).resolve(strict=True)!=path:
        raise ValueError('MEXC Entry source changed')
    if (vars(owner).get(snake) is not descriptor or vars(owner).get(name) is not descriptor
            or vars(type(receiver)).get(name) is not function or inspect.getattr_static(receiver,name,None) is not function or not checked(cb,ctor) or not checked(gb,getter)
            or (not read_route([descriptor.path,descriptor.api,descriptor.method,descriptor.config]) if external_read
                else canonical([descriptor.path,descriptor.api,descriptor.method,descriptor.config])!=canonical(metadata))):
        raise ValueError('MEXC Entry binding changed')
    result = dict(kind=('futrend_mexc_external_order_descriptor_data_v1' if external_read
                     else 'futrend_mexc_admin_descriptor_data_v1'),source_sha256=sha256(raw).hexdigest(),
        route_sha256=sha256(b'["order/external/{symbol}/{external_oid}",["contract","private"],"GET",{"cost":2}]'
                            if external_read else canonical(metadata)).hexdigest(),entry_init_sha256=cb.sha256,
        entry_get_sha256=gb.sha256,leverage_sha256=method_sha,source_authority_verified=False)
    # The extra identity is private PRE/POST state, never a wire manifest.
    return (result, descriptor) if external_read else result
