"""DEV opt-in FUTREND original claim owner recorder; no account grant."""
from contextlib import ExitStack
from pathlib import Path
import math
import os
import threading
import time
from uuid import uuid4

from trading.original_persistence_receipts import OperationContext, ReceiptQueue, digest


_ROLE_SPECS = {
    '_session_origin': (__name__,'_session_origin'),
    '_collect_roles': (__name__,'_collect_roles'),
    '_bridge_call': (__name__,'_bridge_call'),
    'entry': ('trading.futrend_entry_policy','_run_futrend_open_position'),
    'claim': ('core.database','claim_symbol_for_entry'),
    'claim_core': ('core.database','_try_claim'),
    'connection': ('core.database','get_connection'),
    'runtime': ('trading.original_runtime_capture','invoke_original'),
    'claim_port': ('trading.original_service_port_capture','invoke_original_port'),
    'enable': ('core.original_capture_service','OriginalCaptureService.enable_entry_owner_capture'),
    'service_shutdown': ('core.original_capture_service','OriginalCaptureService.shutdown_resources'),
    'owner_prepare': ('trading.native_owner_write_capture','prepare_native_owner_capture'),
    'owner_commit': ('trading.native_owner_write_capture','begin_native_owner_capture_commit'),
    'owner_ack': ('trading.native_owner_write_capture','acknowledge_native_owner_capture'),
    'finance_journal': ('trading.native_finance_journal','inspect_native_finance_journal'),
    'owner_journal': ('trading.native_owner_write_journal','inspect_native_owner_write_journal'),
    'context_validate': ('trading.original_persistence_receipts','OperationContext.__post_init__'),
    'queue_init': ('trading.original_persistence_receipts','ReceiptQueue.__init__'),
    'invocation_current': ('trading.original_runtime_capture','_Invocation.current'),
    'constructor': (__name__,'FutrendOwnerRecorder.__init__'),
    'begin': (__name__,'FutrendOwnerRecorder.begin'),
    'observe_claim_return': (__name__,'FutrendOwnerRecorder.observe_claim_return'),
    'finish': (__name__,'FutrendOwnerRecorder.finish'),
    'shutdown': (__name__,'FutrendOwnerRecorder.shutdown'),
    '_recover_partial': (__name__,'FutrendOwnerRecorder._recover_partial'),
    '_retry_tickets': (__name__,'FutrendOwnerRecorder._retry_tickets'),
    '_retry_resources': (__name__,'FutrendOwnerRecorder._retry_resources'),
    '_guard': (__name__,'FutrendOwnerRecorder._guard'),
    'contextmanager_factory': ('contextlib','contextmanager'),
    # _origin loads and qualifies each session module before _session_origin
    # validates its genuine contextmanager wrapper and generator.
    'finance_state': ('trading.native_finance_capture','_state'),
    'owner_state': ('trading.native_owner_write_capture','_state'),
    'finance_session': ('trading.native_finance_capture','native_finance_capture_session'),
    'owner_session': ('trading.native_owner_write_capture','native_owner_write_session'),
    'finance_release': ('trading.native_finance_capture','release_native_finance_capture'),
    'owner_release': ('trading.native_owner_write_capture','release_native_owner_capture'),
    'owner_observations': ('trading.native_owner_write_capture','native_owner_write_observations'),
    'owner_binding': ('trading.native_owner_write_capture','native_owner_write_receipt_binding'),
    'backend_init': ('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.__init__'),
    'backend_abandon': ('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.abandon_unstarted'),
    'binding': ('trading.native_finance_receipt_producer','_binding'),
    'abandon_binding': ('trading.native_finance_receipt_producer','abandon_unbound_native_finance_receipts'),
    'writer_clock': ('trading.original_persistence_receipts','runtime_clock_sample'),
    'writer_init': ('core.original_receipt_store','ReceiptWriter.__init__'),
    'writer_start': ('core.original_receipt_store','ReceiptWriter.start'),
    'writer_shutdown': ('core.original_receipt_store','ReceiptWriter.shutdown_resources'),
}


def _session_origin(module_name, name, checker, checker_binding, freeze, freeze_binding, factory, factory_binding, checked):
    """Source-check a closed session generator and its actual stdlib wrapper."""
    import contextlib,sys
    from pathlib import Path
    from types import CodeType,FunctionType,ModuleType
    module=sys.modules.get(module_name)
    if type(module) is not ModuleType:raise ValueError('original session module unavailable')
    wrapper=vars(module).get(name)
    if type(wrapper) is not FunctionType:raise ValueError('original session wrapper unavailable')
    function=getattr(wrapper,'__wrapped__',None)
    if contextlib.contextmanager is not factory or not checked(factory_binding,factory):
        raise ValueError('original contextmanager factory changed')
    helpers=[value for value in factory.__code__.co_consts
        if type(value) is CodeType and value.co_name=='helper']
    if (len(helpers)!=1 or type(function) is not FunctionType or function.__module__!=module_name
            or function.__qualname__!=name or function.__globals__ is not vars(module)
            or wrapper.__code__ is not helpers[0] or wrapper.__globals__ is not vars(contextlib)
            or wrapper.__defaults__ is not None or wrapper.__kwdefaults__ is not None
            or wrapper.__closure__ is None or len(wrapper.__closure__)!=1
            or wrapper.__closure__[0].cell_contents is not function):
        raise ValueError('original session generator/wrapper changed')
    source_path=Path(module.__file__).resolve(strict=True)
    if Path(function.__code__.co_filename).resolve(strict=True)!=source_path:
        raise ValueError('original session source path differs')
    with source_path.open('rb') as stream:raw=stream.read(2*1024*1024+1)
    if len(raw)>2*1024*1024:raise ValueError('original session source exceeds budget')
    if not checked(checker_binding,checker) or not checked(freeze_binding,freeze):
        raise ValueError('original session source checker changed')
    actual,binding=checker(module_name,name,module,function,source_path,raw,{},freeze)
    if (actual is not function or contextlib.contextmanager is not factory or not checked(factory_binding,factory)
            or not checked(checker_binding,checker) or not checked(freeze_binding,freeze)
            or sys.modules.get(module_name) is not module or vars(module).get(name) is not wrapper
            or wrapper.__wrapped__ is not function or wrapper.__code__ is not helpers[0]
            or wrapper.__closure__ is None or len(wrapper.__closure__)!=1
            or wrapper.__closure__[0].cell_contents is not function
            or Path(module.__file__).resolve(strict=True)!=source_path):
        raise ValueError('original session source/wrapper changed')
    with source_path.open('rb') as stream:post=stream.read(2*1024*1024+1)
    if post!=raw:raise ValueError('original session source changed at POST')
    return actual,binding


def _collect_roles():
    import sys
    from types import FunctionType, ModuleType
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    module=sys.modules.get('trading.loaded_code_identity')
    if type(module) is not ModuleType or type(matcher) is not FunctionType:raise ValueError('original matcher unavailable')
    namespace=vars(module);klass=namespace.get('FrozenFunction');code=matcher.__code__;glob=matcher.__globals__
    if (glob is not namespace or type(klass) is not type or vars(klass).get('matches') is not matcher
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('original matcher metadata differs')
    writer_state=[]
    def writer_proxy(target,clock):
        store=sys.modules.get('core.original_receipt_store')
        if type(store) is not ModuleType:raise ValueError('original writer store unavailable')
        ns=vars(store);cls=ns.get('ReceiptWriter');kw=target.__kwdefaults__
        if (type(cls) is not type or vars(cls).get('__init__') is not target
                or type(target) is not FunctionType or target.__module__!='core.original_receipt_store'
                or target.__qualname__!='ReceiptWriter.__init__' or target.__globals__ is not ns
                or target.__closure__ is not None or type(target.__defaults__) is not tuple
                or len(target.__defaults__)!=1 or target.__defaults__[0] is not None or type(kw) is not dict
                or set(kw)!={'backend','clock','autostart'} or kw['backend'] is not None
                or kw['clock'] is not clock or ns.get('runtime_clock_sample') is not clock
                or kw['autostart'] is not True):
            raise ValueError('original writer callable defaults changed')
        proxy=FunctionType(target.__code__,ns,target.__name__,target.__defaults__)
        proxy.__kwdefaults__={'backend':None,'clock':None,'autostart':True}
        return store,proxy
    writer_proxy_code=writer_proxy.__code__;writer_proxy_globals=writer_proxy.__globals__
    writer_proxy_defaults=writer_proxy.__defaults__;writer_proxy_kwdefaults=writer_proxy.__kwdefaults__
    writer_proxy_closure=writer_proxy.__closure__
    def checked(binding,target):
        if (sys.modules.get('trading.loaded_code_identity') is not module or vars(module) is not glob
                or glob.get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
                or matcher.__code__ is not code or matcher.__globals__ is not glob
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None):
            raise ValueError('held original matcher changed')
        if writer_state and binding is writer_state[0]:
            frozen,original,original_code,original_globals,clock,proxy=writer_state[0]
            if (target is not original or target.__code__ is not original_code
                    or target.__globals__ is not original_globals):return False
            if (type(writer_proxy) is not FunctionType or writer_proxy.__code__ is not writer_proxy_code
                    or writer_proxy.__globals__ is not writer_proxy_globals
                    or writer_proxy.__defaults__ is not writer_proxy_defaults
                    or writer_proxy.__kwdefaults__ is not writer_proxy_kwdefaults
                    or writer_proxy.__closure__ is not writer_proxy_closure):
                raise ValueError('held original writer checker changed')
            writer_proxy(target,clock)  # recheck the actual constructor and its live defaults
            return matcher(frozen,proxy)
        if type(binding) is not klass:raise ValueError('held original matcher changed')
        return matcher(binding,target)
    checker,checker_binding=_origin('trading.native_training_qualification','_origin_source_check')
    freeze,freeze_binding=_origin('trading.loaded_code_identity','freeze_function')
    functions={};bindings={};profiles={};compiled={}
    for key,spec in _ROLE_SPECS.items():
        if key in ('finance_session','owner_session'):
            session_origin=functions['_session_origin']
            if not checked(bindings['_session_origin'],session_origin):
                raise ValueError('held original session source checker changed')
            function,binding=session_origin(*spec,checker,checker_binding,freeze,freeze_binding,
                functions['contextmanager_factory'],bindings['contextmanager_factory'],checked)
        elif key=='writer_init':
            store=sys.modules.get('core.original_receipt_store')
            if type(store) is not ModuleType:raise ValueError('original writer store unavailable')
            cls=vars(store).get('ReceiptWriter')
            if type(cls) is not type:raise ValueError('original writer class unavailable')
            function=vars(cls).get('__init__');clock=functions['writer_clock']
            if type(function) is not FunctionType or not checked(bindings['writer_clock'],clock):
                raise ValueError('original writer clock changed')
            store,proxy=writer_proxy(function,clock)
            source_path=Path(store.__file__).resolve(strict=True)
            if Path(function.__code__.co_filename).resolve(strict=True)!=source_path:
                raise ValueError('original writer source path differs')
            with source_path.open('rb') as stream:raw=stream.read(2*1024*1024+1)
            if len(raw)>2*1024*1024:raise ValueError('original writer source exceeds budget')
            if not checked(checker_binding,checker) or not checked(freeze_binding,freeze):
                raise ValueError('original writer source checker changed')
            actual,frozen=checker(*spec,store,proxy,source_path,raw,compiled,freeze)
            if actual is not proxy:raise ValueError('original writer source result differs')
            binding=(frozen,function,function.__code__,function.__globals__,clock,proxy)
            writer_state.append(binding)
            if (not checked(binding,function) or not checked(bindings['writer_clock'],clock)
                    or not checked(checker_binding,checker) or not checked(freeze_binding,freeze)
                    or sys.modules.get('core.original_receipt_store') is not store
                    or Path(store.__file__).resolve(strict=True)!=source_path):
                raise ValueError('original writer source changed')
            with source_path.open('rb') as stream:post=stream.read(2*1024*1024+1)
            if post!=raw:raise ValueError('original writer source changed at POST')
        else:
            function,binding=_origin(*spec,compiled=compiled)
        if not checked(binding,function):raise ValueError('original owner role differs')
        functions[key]=function;bindings[key]=binding
        profiles[key]=(binding[0].sha256 if key=='writer_init' else binding.sha256)
    return functions,bindings,profiles,checked


def _bridge_call(recorder, name, *args):
    if type(recorder) is not FutrendOwnerRecorder or name not in ('begin','observe_claim_return','finish','shutdown'):
        raise ValueError('exact original owner recorder dispatch required')
    function,code,namespace,defaults,kwdefaults,closure=recorder._bridge[name]
    if (vars(FutrendOwnerRecorder).get(name) is not function or function.__code__ is not code
            or function.__globals__ is not namespace or namespace is not globals()
            or function.__defaults__ is not defaults or function.__kwdefaults__ is not kwdefaults
            or function.__closure__ is not closure):
        raise ValueError('original owner recorder dispatch changed')
    return function(recorder,*args)


class FutrendOwnerRecorder:
    def __init__(self, service, *, connection, journal_capability, owner_journal_capability,
                 fixture_root, receipt_connection_factory, deadline):
        if service.scope['bot'] != 'FUTREND' or service.scope['mode'] != 'LIVE':
            raise ValueError('one actual live FUTREND owner required')
        if (type(deadline) not in (int, float) or not math.isfinite(deadline)
                or deadline <= time.monotonic() or not callable(receipt_connection_factory)
                or connection.in_transaction):
            raise ValueError('idle owner connection and finite deadline required')
        self.service=service; self.connection=connection; self.journal_capability=journal_capability
        self.owner_journal_capability=owner_journal_capability; self.fixture_root=Path(fixture_root)
        self.receipt_connection_factory=receipt_connection_factory; self.deadline=deadline
        self.pid=os.getpid(); self.thread=threading.get_ident(); self.active=None; self.retained=[]
        self.completed=[]; self.failures=0
        # Qualify the bootstrap before its first call; a replaced collector or
        # matcher must never be executed to discover that it was replaced.
        import sys
        from trading.native_training_qualification import _origin
        collector,collector_binding=_origin(__name__,'_collect_roles')
        matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
        codec=sys.modules.get('trading.loaded_code_identity')
        namespace=None if codec is None else vars(codec)
        matcher_class=None if namespace is None else namespace.get('FrozenFunction')
        matcher_code=matcher.__code__;matcher_globals=matcher.__globals__
        if (collector is not globals().get('_collect_roles') or codec is None or matcher_globals is not namespace
                or type(matcher_class) is not type or vars(matcher_class).get('matches') is not matcher
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None or not matcher(collector_binding,collector)):
            raise ValueError('original owner bootstrap source required')
        self._functions,self._bindings,self._profiles,self._match=collector()
        if (globals().get('_collect_roles') is not collector or sys.modules.get('trading.loaded_code_identity') is not codec
                or vars(codec) is not matcher_globals or vars(matcher_class).get('matches') is not matcher
                or matcher.__code__ is not matcher_code or matcher.__globals__ is not matcher_globals
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None or not matcher(collector_binding,collector)):
            raise ValueError('original owner bootstrap source changed')
        self._bridge={name:(self._functions[name],self._functions[name].__code__,self._functions[name].__globals__,
            self._functions[name].__defaults__,self._functions[name].__kwdefaults__,self._functions[name].__closure__)
            for name in ('begin','observe_claim_return','finish','shutdown')}
        bridge=self._functions['_bridge_call']
        self._entry_owner_bridge=(bridge,bridge.__code__,bridge.__globals__)
        guard=self._functions['_guard']
        self._guard_pin=(guard,guard.__code__,guard.__globals__)
        self._match_pin=(self._match,self._match.__code__,self._match.__globals__,
            tuple(cell.cell_contents for cell in self._match.__closure__))
        import contextlib,sys
        from types import CodeType,FunctionType
        factory=self._functions['contextmanager_factory']
        if contextlib.contextmanager is not factory or not self._match(self._bindings['contextmanager_factory'],factory):
            raise ValueError('original contextmanager factory changed')
        helpers=[c for c in factory.__code__.co_consts if type(c) is CodeType and c.co_name=='helper']
        if len(helpers)!=1:raise ValueError('original contextmanager wrapper code unavailable')
        self._ctx_wrappers={}
        self._active_contexts={name:(sys.modules[name],vars(sys.modules[name]).get('_ACTIVE'))
            for name in ('trading.native_finance_capture','trading.native_owner_write_capture')}
        from contextvars import ContextVar
        if any(type(pair[1]) is not ContextVar for pair in self._active_contexts.values()):
            raise ValueError('original owner ContextVars required')
        persistence=sys.modules['trading.original_persistence_receipts']
        runtime=sys.modules['trading.original_runtime_capture']
        port=sys.modules['trading.original_service_port_capture']
        self._runtime_context=vars(persistence).get('_RUNTIME')
        if (type(self._runtime_context) is not ContextVar or vars(runtime).get('_RUNTIME') is not self._runtime_context
                or vars(port).get('_RUNTIME') is not self._runtime_context):
            raise ValueError('original runtime invocation ContextVar required')
        for key,module_name,name in (('finance_session','trading.native_finance_capture','native_finance_capture_session'),
                ('owner_session','trading.native_owner_write_capture','native_owner_write_session')):
            module=sys.modules[module_name]; wrapper=vars(module).get(name); target=self._functions[key]
            if (type(wrapper) is not FunctionType or wrapper.__code__ is not helpers[0]
                    or wrapper.__globals__ is not vars(contextlib) or wrapper.__defaults__ is not None
                    or wrapper.__kwdefaults__ is not None or wrapper.__wrapped__ is not target
                    or wrapper.__closure__ is None or len(wrapper.__closure__)!=1
                    or wrapper.__closure__[0].cell_contents is not target):
                raise ValueError('original native session wrapper differs')
            self._ctx_wrappers[key]=(module,name,wrapper,helpers[0],target)

    def _guard(self, *, cleanup=False):
        if type(cleanup) is not bool:
            raise ValueError('explicit owner cleanup mode required')
        import contextlib,sys
        if not cleanup and 'scope_version' in self.service.scope:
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
            require_credential_capture_binding = _credential_functions['require_credential_capture_binding']
            require_credential_capture_binding(self.service.owner, self.service.scope, self.service._credential_exchange)
        factory=self._functions['contextmanager_factory']
        if contextlib.contextmanager is not factory or not self._match(self._bindings['contextmanager_factory'],factory):
            raise ValueError('held contextmanager factory changed')
        for name,(module,active) in self._active_contexts.items():
            if sys.modules.get(name) is not module or vars(module).get('_ACTIVE') is not active:
                raise ValueError('native owner ContextVar changed')
        for name in ('trading.original_persistence_receipts','trading.original_runtime_capture','trading.original_service_port_capture'):
            module=sys.modules.get(name)
            if module is None or vars(module).get('_RUNTIME') is not self._runtime_context:
                raise ValueError('original runtime ContextVar changed')
        for module,name,wrapper,code,target in self._ctx_wrappers.values():
            if (sys.modules.get(module.__name__) is not module or vars(module).get(name) is not wrapper
                    or wrapper.__code__ is not code or wrapper.__globals__ is not vars(contextlib)
                    or wrapper.__defaults__ is not None or wrapper.__kwdefaults__ is not None
                    or wrapper.__wrapped__ is not target or wrapper.__closure__ is None
                    or len(wrapper.__closure__)!=1 or wrapper.__closure__[0].cell_contents is not target):
                raise ValueError('held native session wrapper changed')
        functions,bindings=self._functions,self._bindings
        for key,function in functions.items():
            if not self._match(bindings[key],function):raise ValueError('held original owner role changed')
        current,_,profiles,_=functions['_collect_roles']()
        if profiles!=self._profiles or any(current[key] is not function for key,function in functions.items()):
            raise ValueError('current original owner role source changed')

    def begin(self, invocation, host, function, args, kwargs, caller):
        guard,code,namespace=self._guard_pin
        matcher,mcode,mglobals,mcells=self._match_pin
        if (self._match is not matcher or matcher.__code__ is not mcode or matcher.__globals__ is not mglobals
                or len(matcher.__closure__)!=len(mcells) or any(cell.cell_contents is not expected for cell,expected in zip(matcher.__closure__,mcells))
                or vars(FutrendOwnerRecorder).get('_guard') is not guard or guard.__code__ is not code
                or guard.__globals__ is not namespace or guard.__defaults__ is not None
                or type(guard.__kwdefaults__) is not dict or set(guard.__kwdefaults__) != {'cleanup'}
                or guard.__kwdefaults__['cleanup'] is not False or guard.__closure__ is not None):
            raise ValueError('held owner source checker changed')
        guard(self)
        from trading.original_runtime_capture import _Invocation
        from core import database
        if ((self.pid,self.thread)!=(os.getpid(),threading.get_ident()) or self.active is not None
                or type(invocation) is not _Invocation or not self._functions['invocation_current'](invocation)
                or invocation.recorder is not self.service.capture or host is not self.service.owner
                or self.service._stop_requested or self.connection.in_transaction
                or vars(database._conn_local).get('conn') is not self.connection
                or len(self.retained)>=16 or len(self.completed)>=64):
            raise ValueError('current original owner and idle thread connection required')
        entry,entry_binding=self._functions['entry'],self._bindings['entry']
        claim,claim_binding=self._functions['claim'],self._bindings['claim']
        if (caller.f_code is not entry.__code__ or caller.f_globals is not entry.__globals__
                or caller.f_locals.get('host') is not host or caller.f_locals.get('claim_symbol_for_entry') is not claim
                or function is not claim or not self._match(entry_binding,entry) or not self._match(claim_binding,claim)
                or type(args) is not tuple or len(args)!=3 or type(kwargs) is not dict
                or args!=(host.BOT_NAME,caller.f_locals.get('full'),'LONG')
                or kwargs.get('intent_id')!=caller.f_locals.get('entry_id')
                or kwargs.get('mode')!='LIVE' or type(caller.f_locals.get('_cid')) is not str
                or type(kwargs.get('intent_id')) is not str or not kwargs['intent_id']):
            raise ValueError('actual original claim call and generation required')
        entry_id=kwargs['intent_id']; symbol=args[1]
        if type(symbol) is not str or not symbol or type(args[0]) is not str:
            raise ValueError('actual owner scope operands required')
        native_finance_capture_session=self._ctx_wrappers['finance_session'][2]
        native_owner_write_session=self._ctx_wrappers['owner_session'][2]
        native_owner_write_receipt_binding=self._functions['owner_binding']
        NativeFinanceReceiptBackend=self._functions['backend_init'].__globals__['NativeFinanceReceiptBackend']
        ReceiptWriter=self._functions['writer_init'].__globals__['ReceiptWriter']
        if (type(NativeFinanceReceiptBackend) is not type or vars(NativeFinanceReceiptBackend).get('__init__') is not self._functions['backend_init']
                or type(ReceiptWriter) is not type or vars(ReceiptWriter).get('__init__') is not self._functions['writer_init']):
            raise ValueError('original native backend or writer class differs')
        queue=ReceiptQueue(max_items=128)
        context=OperationContext(operation_id='futrend-owner-'+uuid4().hex,
            invocation_id=invocation.identity,request_sha256=digest(dict(entry_id=entry_id,symbol=symbol,
                direction='LONG',client_id=caller.f_locals['_cid'])),source_policy_sha256=entry_binding.sha256,
            scope=dict(self.service.scope),generation=entry_id,sink=queue)
        lease=dict(invocation=invocation,context=context,stack=ExitStack(),session=None,binding=None,
                   backend=None,writer=None,writer_initialized=False,writer_start_attempted=False,
                   finance_enter_attempted=False,owner_enter_attempted=False,observation=None,entry_id=entry_id,symbol=symbol)
        if any(active.get() is not None for _,active in self._active_contexts.values()):
            raise ValueError('idle native owner contexts required')
        self.active=lease
        try:
            lease['finance_cm']=native_finance_capture_session(host,connection=self.connection,
                journal_capability=self.journal_capability,expected_scope=dict(self.service.scope),deadline=self.deadline)
            lease['finance_enter_attempted']=True
            lease['finance']=lease['stack'].enter_context(lease['finance_cm'])
            lease['owner_cm']=native_owner_write_session(host,connection=self.connection,
                journal_capability=self.journal_capability,owner_journal_capability=self.owner_journal_capability,
                expected_scope=dict(self.service.scope),entry_id=entry_id,symbol=symbol,direction='LONG',
                deadline=self.deadline,receipt_context=context)
            lease['owner_enter_attempted']=True
            lease['session']=lease['stack'].enter_context(lease['owner_cm'])
            lease['binding']=native_owner_write_receipt_binding(lease['session'])
            lease['backend']=object.__new__(NativeFinanceReceiptBackend)
            self._functions['backend_init'](lease['backend'], self.receipt_connection_factory,
                binding=lease['binding'],fixture_root=self.fixture_root,workspace=Path(__file__).resolve().parents[1])
            lease['writer']=object.__new__(ReceiptWriter)
            self._functions['writer_init'](lease['writer'], queue,backend=lease['backend'],autostart=False)
            lease['writer_initialized']=True
            lease['writer_start_attempted']=True
            if self._functions['writer_start'](lease['writer']) is not True:raise ValueError('native owner writer unavailable')
            return True
        except BaseException as primary:
            try:
                matcher,mcode,mglobals,mcells=self._match_pin
                if (matcher is not self._match or matcher.__code__ is not mcode or matcher.__globals__ is not mglobals
                        or len(matcher.__closure__)!=len(mcells)
                        or any(cell.cell_contents is not expected for cell,expected in zip(matcher.__closure__,mcells))
                        or not matcher(self._bindings['_bridge_call'],self._functions['_bridge_call'])):
                    raise ValueError('held owner setup cleanup dispatch changed')
                self._functions['_bridge_call'](self,'finish',invocation)
            except BaseException as cleanup:
                try: BaseException.add_note(primary, 'FUTREND owner setup cleanup: '+type(cleanup).__name__)
                except BaseException: pass
            raise

    def observe_claim_return(self, invocation, result):
        guard,code,namespace=self._guard_pin
        matcher,mcode,mglobals,mcells=self._match_pin
        if (self._match is not matcher or matcher.__code__ is not mcode or matcher.__globals__ is not mglobals
                or len(matcher.__closure__)!=len(mcells) or any(cell.cell_contents is not expected for cell,expected in zip(matcher.__closure__,mcells))
                or vars(FutrendOwnerRecorder).get('_guard') is not guard or guard.__code__ is not code
                or guard.__globals__ is not namespace or guard.__defaults__ is not None
                or type(guard.__kwdefaults__) is not dict or set(guard.__kwdefaults__) != {'cleanup'}
                or guard.__kwdefaults__['cleanup'] is not False or guard.__closure__ is not None):
            raise ValueError('held owner source checker changed')
        guard(self)
        if self.active is None or self.active['invocation'] is not invocation:return
        observations=self._functions['owner_observations'](self.active['session'])
        if result is True and len(observations)==1:self.active['observation']=observations[0]
        elif observations:self.failures+=1

    def _recover_partial(self, lease):
        # Contextmanager setup may have created an owned session before yield.
        # Adopt only the exact current session for this host/connection/scope.
        for name,module_name,state_key,attempted in (
                ('finance','trading.native_finance_capture','finance_state','finance_enter_attempted'),
                ('session','trading.native_owner_write_capture','owner_state','owner_enter_attempted')):
            if lease.get(name) is not None or not lease.get(attempted):continue
            active=self._active_contexts[module_name][1].get()
            if active is None:continue
            state=self._functions[state_key](active, cleanup=True) if name=='finance' else self._functions[state_key](active)
            if (state['host'] is not self.service.owner or state['connection'] is not self.connection
                    or state['scope'] != self.service.scope):
                raise ValueError('foreign native session cannot be adopted')
            if name=='finance' and state['capability'] is not self.journal_capability:
                raise ValueError('foreign native finance session cannot be adopted')
            if name=='session':
                owner_binding=state['receipt_binding']
                if (state['capability'] is not self.owner_journal_capability
                        or state['native_scope'].get('entry_id')!=lease['entry_id']
                        or state['native_scope'].get('symbol')!=lease['symbol']
                        or owner_binding is None
                        or self._functions['binding'](owner_binding)['context'] is not lease['context']):
                    raise ValueError('foreign native owner session cannot be adopted')
            lease[name]=active
            if name=='session' and lease['binding'] is None:lease['binding']=state['receipt_binding']
        # bind_native_finance_receipts is registered before owner yield. If a
        # control exception lands between those steps, find ONLY our exact
        # OperationContext identity; never adopt an unrelated producer.
        if lease['binding'] is None and lease.get('owner_enter_attempted'):
            namespace=self._functions['binding'].__globals__
            with namespace['_LOCK']:
                candidates=[binding for binding,state in tuple(namespace['_BINDINGS'].items())
                    if state.get('context') is lease['context'] and state.get('connection') is self.connection
                    and state.get('capability') is self.journal_capability
                    and state.get('pid')==self.pid and state.get('thread')==self.thread
                    and state.get('queue') is lease['context'].sink]
            if len(candidates)>1:raise ValueError('ambiguous owner binding cleanup')
            if candidates:lease['binding']=candidates[0]

    def _retry_tickets(self, lease):
        from trading import native_owner_write_capture as owner
        from trading import native_finance_capture as finance
        for name, module, state_key, release_key in (('session', owner, 'owner_state', 'owner_release'),
                                      ('finance', finance, 'finance_state', 'finance_release')):
            session=lease.get(name)
            if session is None:continue
            state=self._functions[state_key](session, cleanup=True) if name=='finance' else self._functions[state_key](session)
            if state['closed'] is not True or module._ACTIVE.get() is session:return False
            for ticket in tuple(state['tickets']):self._functions[release_key](ticket)
            if state['tickets']:return False
        return True

    def _retry_resources(self, lease, timeout):
        from trading import native_finance_receipt_producer as receipt
        self._functions['_recover_partial'](self,lease)
        if not self._functions['_retry_tickets'](self,lease):return False
        writer=lease['writer'];backend=lease['backend'];binding=lease['binding']
        if lease['writer_start_attempted']:
            if not lease['writer_initialized'] or writer is None:return False
            return self._functions['writer_shutdown'](writer,timeout=timeout)
        # Native writer's source-checked constructor uses autostart=False; no
        # partial writer method is safe or necessary before the start call.
        if binding is None:return True
        state=self._functions['binding'](binding)
        backend_ref=state['backend_ref']
        if backend_ref is None:
            self._functions['abandon_binding'](binding)
            return True
        if backend is None or backend_ref() is not backend:return False
        # register_binding is the final original backend constructor step, so
        # its retained backend has all fields needed by abandon_unstarted.
        return self._functions['backend_abandon'](backend) is True

    def finish(self, invocation):
        guard,code,namespace=self._guard_pin
        matcher,mcode,mglobals,mcells=self._match_pin
        if (self._match is not matcher or matcher.__code__ is not mcode or matcher.__globals__ is not mglobals
                or len(matcher.__closure__)!=len(mcells) or any(cell.cell_contents is not expected for cell,expected in zip(matcher.__closure__,mcells))
                or vars(FutrendOwnerRecorder).get('_guard') is not guard or guard.__code__ is not code
                or guard.__globals__ is not namespace or guard.__defaults__ is not None
                or type(guard.__kwdefaults__) is not dict or set(guard.__kwdefaults__) != {'cleanup'}
                or guard.__kwdefaults__['cleanup'] is not False or guard.__closure__ is not None):
            raise ValueError('held owner source checker changed')
        guard(self, cleanup=True)
        if (self.pid,self.thread)!=(os.getpid(),threading.get_ident()):
            raise ValueError('same owner cleanup actor required')
        lease=self.active
        if lease is None or lease['invocation'] is not invocation:return
        self.active=None
        self.retained.append(lease)
        primary=None
        try:
            lease['stack'].close()
        except BaseException as error:
            primary=error
        # ExitStack consumed its callbacks. Retry actual retained tickets and
        # real resource stages; do not infer cleanup from stack.close alone.
        try:
            if self._functions['_retry_resources'](self,lease,0.):
                self.retained.remove(lease);self.completed.append(lease)
        except BaseException as cleanup:
            if primary is None:primary=cleanup
            else:
                try:BaseException.add_note(primary, 'FUTREND owner resource cleanup: '+type(cleanup).__name__)
                except BaseException:pass
        if primary is not None:raise primary

    def shutdown(self, timeout=0.):
        guard,code,namespace=self._guard_pin
        matcher,mcode,mglobals,mcells=self._match_pin
        if (self._match is not matcher or matcher.__code__ is not mcode or matcher.__globals__ is not mglobals
                or len(matcher.__closure__)!=len(mcells) or any(cell.cell_contents is not expected for cell,expected in zip(matcher.__closure__,mcells))
                or vars(FutrendOwnerRecorder).get('_guard') is not guard or guard.__code__ is not code
                or guard.__globals__ is not namespace or guard.__defaults__ is not None
                or type(guard.__kwdefaults__) is not dict or set(guard.__kwdefaults__) != {'cleanup'}
                or guard.__kwdefaults__['cleanup'] is not False or guard.__closure__ is not None):
            raise ValueError('held owner source checker changed')
        guard(self, cleanup=True)
        if (type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0 <= timeout <= 60):
            raise ValueError('bounded owner shutdown timeout required')
        if (self.pid,self.thread)!=(os.getpid(),threading.get_ident()):
            raise ValueError('same owner cleanup actor required')
        if self.active is not None:
            invocation=self.active['invocation']
            if self._runtime_context.get() is invocation:return False
            self._functions['_bridge_call'](self,'finish',invocation)
        deadline=time.monotonic()+timeout
        for lease in tuple(self.retained):
            if not self._functions['_retry_resources'](self,lease,max(0.,deadline-time.monotonic())):return False
            self.retained.remove(lease);self.completed.append(lease)
        return True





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
