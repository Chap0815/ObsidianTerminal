"""Original in-process model head read witness; not restart or serving authority."""
import inspect
import os
import threading
from types import FunctionType, ModuleType, BuiltinFunctionType
from contextvars import ContextVar
import sys
from weakref import WeakKeyDictionary
from trading.original_persistence_receipts import canonical, digest
from trading import entry_model_pin as _entry_module
from trading import expectancy_contract_codec as _contract_module
from trading import expectancy_artifact_store as _store_module
from pathlib import Path as _SOURCE_PATH

_SEAL=object(); _LOCK=threading.RLock(); _READS=WeakKeyDictionary(); _MAX_READS=128
_PIN_OBJECT=object;_PIN_BUILTINS=sys.modules['builtins'];_PIN_READS=_READS;_PIN_LOCK=_LOCK
_PIN_CONTEXT=vars(_entry_module)['_CURRENT'];_PIN_CONTEXT_FN=vars(_entry_module)['current_entry_model_context']
_PIN_DOCUMENT=vars(_contract_module)['ParsedContractDocument']
_PIN_ENTRY_CONTEXT=vars(_entry_module)['EntryModelContext'];_PIN_SESSION=vars(_entry_module)['DevEntryModelSession']
_PIN_CONTEXT_SLOTS={name:vars(_PIN_ENTRY_CONTEXT)[name] for name in ('_seal','session','entry_id')}
_PIN_SESSION_SLOTS={name:vars(_PIN_SESSION)[name] for name in ('model_connection','model_authority','scope_bytes')}
_PIN_SCOPE_PROPERTY=vars(_PIN_SESSION)['scope_sha256'];_PIN_SCOPE_GETTER=_PIN_SCOPE_PROPERTY.fget
_PIN_SCOPE_GETTER_CODE=_PIN_SCOPE_GETTER.__code__
_PIN_AUTHORITY=vars(_store_module)['DevArtifactAuthority']
_PIN_HASHLIB=vars(_entry_module)['hashlib'];_PIN_SHA256=vars(_PIN_HASHLIB)['sha256']
_PIN_PATH_MODULE=sys.modules['pathlib'];_PIN_SOURCE_PATH=_SOURCE_PATH

_PIN_OS=os;_PIN_THREADING=threading;_PIN_GETPID=os.getpid;_PIN_GETIDENT=threading.get_ident
_PIN_SYS=sys;_PIN_GETFRAME=sys._getframe
class OriginalModelReadWitness:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if cls is not OriginalModelReadWitness or seal is not _SEAL:raise TypeError('original model read witness required')
        return object.__new__(cls)
    def __copy__(self):raise TypeError('native witness cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native witness cannot be copied')
    def __reduce__(self):raise TypeError('native witness cannot be serialized')


_PIN_WITNESS=OriginalModelReadWitness
_PIN_WITNESS_NEW=OriginalModelReadWitness.__new__
_PIN_WITNESS_NEW_CODE=_PIN_WITNESS_NEW.__code__

def _witness_slots():
    if (sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
            or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT or _READS is not _PIN_READS or _LOCK is not _PIN_LOCK
            or type(_MAX_READS) is not int or _MAX_READS!=128 or OriginalModelReadWitness is not _PIN_WITNESS
            or type(_PIN_WITNESS) is not type or _PIN_WITNESS.__bases__!=(_PIN_OBJECT,)
            or _PIN_WITNESS.__new__ is not _PIN_WITNESS_NEW or _PIN_WITNESS_NEW.__code__ is not _PIN_WITNESS_NEW_CODE
            or _PIN_WITNESS_NEW.__globals__ is not globals() or _PIN_WITNESS.__init__ is not _PIN_OBJECT.__init__
            or _PIN_WITNESS.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_WITNESS.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_WITNESS.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or _PIN_WITNESS.__setattr__ is not _PIN_OBJECT.__setattr__):
        raise ValueError('original model read witness slots required')


def _heads():
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    codec=sys.modules.get('trading.loaded_code_identity')
    if type(codec) is not ModuleType:raise ValueError('original matcher module required')
    ns=vars(codec);cls=ns.get('FrozenFunction');code=matcher.__code__
    if (type(cls) is not type or vars(cls).get('matches') is not matcher or matcher.__globals__ is not ns
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('original matcher required')
    def checked(binding,target):
        if (sys.modules.get('trading.loaded_code_identity') is not codec or vars(codec).get('FrozenFunction') is not cls
                or vars(cls).get('matches') is not matcher or matcher.__code__ is not code or matcher.__globals__ is not ns
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
                or type(binding) is not cls):raise ValueError('held original matcher changed')
        return matcher(binding,target)
    result={}
    for key,module,name in (('selection','trading.entry_model_pin','_active_selection'),
        ('current','trading.entry_model_pin','current_entry_model_context'),
        ('store_read','trading.expectancy_artifact_store','read_active_model_snapshot'),
        ('store_run','trading.expectancy_artifact_store','_run'),
        ('store_authorize','trading.expectancy_artifact_store','_authorize'),
        ('store_head','trading.expectancy_artifact_store','_head'),
        ('store_artifact','trading.expectancy_artifact_store','_artifact'),
        ('store_event','trading.expectancy_artifact_store','_event'),
        ('store_sample','trading.expectancy_artifact_store','_sample'),
        ('store_observation','trading.expectancy_artifact_store','_observation'),
        ('store_convert','trading.expectancy_artifact_store','ArtifactStoreResult.to_native')):
        fn,binding=_origin(module,name)
        if not checked(binding,fn):raise ValueError('original read source unavailable')
        result[key]=(fn,binding,binding.sha256)
    store=sys.modules.get('trading.expectancy_artifact_store')
    if type(store) is not ModuleType:raise ValueError('original model store module required')
    for key,name in (('store_run','_run'),('store_authorize','_authorize'),('store_head','_head'),
            ('store_artifact','_artifact'),('store_event','_event'),('store_sample','_sample'),('store_observation','_observation')):
        if vars(store).get(name) is not result[key][0]:raise ValueError('original model store dispatch changed')
    return result,checked


def _selection_frame(frame,context,heads,checked):
    from trading import entry_model_pin as pin
    expected=heads['selection']
    current,current_binding,_=heads['current']
    if (pin is not _entry_module or vars(pin).get('_CURRENT') is not _PIN_CONTEXT
            or type(_PIN_CONTEXT) is not ContextVar or vars(pin).get('current_entry_model_context') is not _PIN_CONTEXT_FN
            or current is not _PIN_CONTEXT_FN or current.__globals__.get('_CURRENT') is not _PIN_CONTEXT
            or not checked(current_binding,current)):
        raise ValueError('original entry ContextVar dispatch required')
    if (frame is None or frame.f_code is not expected[0].__code__ or frame.f_globals is not expected[0].__globals__
            or not checked(expected[1],expected[0]) or vars(pin).get('_active_selection') is not expected[0]
            or frame.f_locals.get('context') is not context or type(context) is not pin.EntryModelContext
            or context._seal is not pin._SEAL or current() is not context):
        raise ValueError('original active entry selection required')
    session=context.session
    if type(session) is not _PIN_SESSION:raise ValueError('original entry model session required')
    return session


def read_original_model_snapshot(context, native_read, connection, *, scope_sha256, dev_authority, deadline):
    """One original read. This witness cannot be reconstructed after restart."""
    if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
            or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
        raise ValueError('original model read source guard changed')
    profiles=_guard()
    from trading import expectancy_artifact_store as store
    frame=_PIN_GETFRAME(1)
    try:
        if (_heads is not _PIN_HEADS or _heads.__code__ is not _PIN_HEADS_CODE
                or _heads.__globals__ is not globals() or _heads.__defaults__ is not None
                or _heads.__kwdefaults__ is not None or _heads.__closure__ is not None):
            raise ValueError('original model read helper dispatch changed')
        heads,checked=_heads();session=_selection_frame(frame,context,heads,checked)
        fn,binding,_=heads['store_read'];convert,convert_binding,_=heads['store_convert']
        if (native_read is not fn or vars(store).get('read_active_model_snapshot') is not fn
                or vars(store.ArtifactStoreResult).get('to_native') is not convert
                or not checked(binding,fn) or not checked(convert_binding,convert)
                or connection is not session.model_connection or dev_authority is not session.model_authority
                or scope_sha256 != session.scope_sha256):raise ValueError('actual original model read operands required')
        snapshot=native_read(connection,scope_sha256=scope_sha256,dev_authority=dev_authority,deadline=deadline)
        if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
                or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
                or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
            raise ValueError('original model read source guard changed')
        if _guard()!=profiles:raise ValueError('original model read helper sources changed during read')
        if (_heads is not _PIN_HEADS or _heads.__code__ is not _PIN_HEADS_CODE
                or _heads.__globals__ is not globals() or _heads.__defaults__ is not None
                or _heads.__kwdefaults__ is not None or _heads.__closure__ is not None):
            raise ValueError('original model read helper dispatch changed')
        post_heads,post_checked=_heads()
        if ({key:value[2] for key,value in post_heads.items()}!={key:value[2] for key,value in heads.items()}
                or any(post_heads[key][0] is not heads[key][0] for key in heads)):
            raise ValueError('original model store sources changed during read')
        if (type(snapshot) is not store.ArtifactStoreResult or not post_checked(binding,fn) or not post_checked(convert_binding,convert)
                or vars(store).get('read_active_model_snapshot') is not fn or frame.f_locals.get('context') is not context):
            raise ValueError('actual original model read source changed')
        facts=convert(snapshot)
        if (type(facts) is not dict or facts.get('state')!='snapshot' or snapshot.state!='snapshot'
                or type(facts.get('data')) is not dict or facts['data'].get('scope_sha256')!=scope_sha256):
            return snapshot,None
        _witness_slots()
        with _LOCK:
            _witness_slots()
            if len(_READS)>=_MAX_READS:raise ValueError('bounded model read witnesses required')
            proof=OriginalModelReadWitness(_SEAL)
            _READS[proof]=dict(actor=_actor(),context=context,frame_id=id(frame),
                snapshot=snapshot,snapshot_sha256=digest(facts),scope=scope_sha256,namespace=_authority_identity(dev_authority),
                connection=connection,authority=dev_authority,profiles={key:value[2] for key,value in heads.items()},
                guard_profiles=profiles,document=None)
        return snapshot,proof
    finally:del frame


def _state(proof,frame,guard_profiles):
    _witness_slots()
    if type(proof) is not _PIN_WITNESS:raise ValueError('genuine original model read witness required')
    with _LOCK:
        _witness_slots();state=_READS.get(proof)
    if state is None or state['actor']!=_actor() or id(frame)!=state['frame_id']:
        raise ValueError('same original model read actor and caller required')
    if (_heads is not _PIN_HEADS or _heads.__code__ is not _PIN_HEADS_CODE
            or _heads.__globals__ is not globals() or _heads.__defaults__ is not None
            or _heads.__kwdefaults__ is not None or _heads.__closure__ is not None):
        raise ValueError('original model read helper dispatch changed')
    heads,checked=_heads();session=_selection_frame(frame,state['context'],heads,checked)
    if (guard_profiles!=state['guard_profiles'] or {key:value[2] for key,value in heads.items()}!=state['profiles']
            or frame.f_locals.get('snapshot') is not state['snapshot']
            or session.model_connection is not state['connection'] or session.model_authority is not state['authority']
            or session.scope_sha256!=state['scope'] or _authority_identity(session.model_authority)!=state['namespace']):
        raise ValueError('original model read source, scope or namespace changed')
    convert,binding,_=heads['store_convert']
    if not checked(binding,convert):raise ValueError('original result converter changed')
    actual=convert(state['snapshot'])
    if digest(actual)!=state['snapshot_sha256'] or canonical(frame.f_locals.get('native_result'))!=canonical(actual):
        raise ValueError('actual original model snapshot changed')
    return state,actual


def bind_original_model_read_document(proof, document, *, native_result, artifact, observed_interval, namespace_identity):
    if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
            or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
        raise ValueError('original model read source guard changed')
    profiles=_guard()
    # frame is the genuine build_model_read_observation caller's selection.
    frame=_PIN_GETFRAME(2)
    try:
        if (_state is not _PIN_STATE or _state.__code__ is not _PIN_STATE_CODE
                or _state.__globals__ is not globals() or _state.__defaults__ is not None
                or _state.__kwdefaults__ is not None or _state.__closure__ is not None):
            raise ValueError('original model read helper dispatch changed')
        state,actual=_state(proof,frame,profiles)
        if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
                or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
                or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
            raise ValueError('original model read source guard changed')
        if _guard()!=profiles:raise ValueError('original model read helper sources changed')
        if (native_result is not frame.f_locals.get('native_result') or canonical(native_result)!=canonical(actual)
                or artifact is not actual['data']['artifact'] and canonical(artifact)!=canonical(actual['data']['artifact'])
                or canonical(observed_interval)!=canonical(frame.f_locals['payload']['actual_model_read_interval'])
                or tuple(namespace_identity)!=state['namespace'] or state['document'] is not None):
            raise ValueError('actual original model read operands differ')
        document_sha256=digest(_document_native(document))
        if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
                or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
                or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
            raise ValueError('original model read source guard changed')
        if _guard()!=profiles:raise ValueError('original model read document sources changed')
        state['document']=document;state['document_sha256']=document_sha256
    finally:del frame


def inspect_original_model_read_document(proof, document, *, entry_id):
    if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
            or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
            or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
        raise ValueError('original model read source guard changed')
    profiles=_guard()
    frame=_PIN_GETFRAME(2)
    try:
        if (_state is not _PIN_STATE or _state.__code__ is not _PIN_STATE_CODE
                or _state.__globals__ is not globals() or _state.__defaults__ is not None
                or _state.__kwdefaults__ is not None or _state.__closure__ is not None):
            raise ValueError('original model read helper dispatch changed')
        state,actual=_state(proof,frame,profiles)
        if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
                or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
                or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
            raise ValueError('original model read source guard changed')
        if _guard()!=profiles:raise ValueError('original model read helper sources changed')
        if (state['context'].entry_id!=entry_id or state['document'] is not document
                or digest(_document_native(document))!=state.get('document_sha256')):
            raise ValueError('original model read document identity differs')
        if (_guard is not _PIN_GUARD or _guard.__code__ is not _PIN_GUARD_CODE
                or _guard.__globals__ is not globals() or _guard.__defaults__ is not None
                or _guard.__kwdefaults__ is not None or _guard.__closure__ is not None):
            raise ValueError('original model read source guard changed')
        if _guard()!=profiles:raise ValueError('original model read document sources changed')
        return dict(kind='original_model_read_witness_v1',scope_sha256=state['scope'],
            generation=actual['data']['generation'],artifact_sha256=actual['data']['active_artifact_sha256'],
            source_authority_verified=False,serving_authorized=False,restart_continuity_verified=False)
    finally:del frame


def _actor():
    if (globals().get('os') is not _PIN_OS or globals().get('threading') is not _PIN_THREADING
            or type(_PIN_OS) is not ModuleType or type(_PIN_THREADING) is not ModuleType
            or sys.modules.get('os') is not _PIN_OS or sys.modules.get('threading') is not _PIN_THREADING
            or vars(_PIN_OS).get('getpid') is not _PIN_GETPID or vars(_PIN_THREADING).get('get_ident') is not _PIN_GETIDENT
            or type(_PIN_GETPID) is not BuiltinFunctionType or type(_PIN_GETIDENT) is not BuiltinFunctionType):
        raise ValueError('original model read actor dispatch required')
    return _PIN_GETPID(),_PIN_GETIDENT()


def _source_match(binding,target):
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    module=sys.modules.get('trading.loaded_code_identity')
    if type(module) is not ModuleType:raise ValueError('original model read matcher module required')
    namespace=vars(module);klass=namespace.get('FrozenFunction')
    if (type(klass) is not type or vars(klass).get('matches') is not matcher or matcher.__globals__ is not namespace
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or type(binding) is not klass):raise ValueError('original model read matcher required')
    code=matcher.__code__
    if (sys.modules.get('trading.loaded_code_identity') is not module or vars(module).get('FrozenFunction') is not klass
            or vars(klass).get('matches') is not matcher or matcher.__code__ is not code):
        raise ValueError('original model read matcher changed')
    return matcher(binding,target)


def _document_native(document):
    from trading.native_training_qualification import _origin
    converter,binding=_origin('trading.expectancy_contract_codec','ParsedContractDocument.to_native')
    if (sys.modules.get('trading.expectancy_contract_codec') is not _contract_module
            or vars(_contract_module).get('ParsedContractDocument') is not _PIN_DOCUMENT
            or type(document) is not _PIN_DOCUMENT or vars(_PIN_DOCUMENT).get('to_native') is not converter
            or not _source_match(binding,converter)):
        raise ValueError('original model read document converter required')
    return converter(document)


def _authority_identity(authority):
    if (sys.modules.get('trading.expectancy_artifact_store') is not _store_module
            or vars(_store_module).get('DevArtifactAuthority') is not _PIN_AUTHORITY
            or type(_PIN_AUTHORITY) is not type or type(authority) is not _PIN_AUTHORITY
            or _PIN_AUTHORITY.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or 'database_identity' in vars(_PIN_AUTHORITY)):
        raise ValueError('original model authority field dispatch required')
    data=vars(authority)
    if type(data) is not dict or type(data.get('database_identity')) is not tuple:
        raise ValueError('original model authority identity required')
    return data['database_identity']


def _scope_source_check():
    from trading import native_training_qualification as qualification
    from trading import loaded_code_identity as identity
    origin=qualification._origin
    checker,checker_binding=origin('trading.native_training_qualification','_origin_source_check')
    freezer,freezer_binding=origin('trading.loaded_code_identity','freeze_function')
    if (sys.modules.get('trading.native_training_qualification') is not qualification
            or vars(qualification).get('_origin_source_check') is not checker
            or sys.modules.get('trading.loaded_code_identity') is not identity
            or vars(identity).get('freeze_function') is not freezer
            or not _source_match(checker_binding,checker) or not _source_match(freezer_binding,freezer)):
        raise ValueError('original scope source checker required')
    if (globals().get('_SOURCE_PATH') is not _PIN_SOURCE_PATH
            or sys.modules.get('pathlib') is not _PIN_PATH_MODULE
            or vars(_PIN_PATH_MODULE).get('Path') is not _PIN_SOURCE_PATH):
        raise ValueError('original source path dispatch required')
    path=_SOURCE_PATH(_entry_module.__file__).resolve(strict=True)
    if _SOURCE_PATH(_PIN_SCOPE_GETTER.__code__.co_filename).resolve(strict=True)!=path:
        raise ValueError('original scope getter source path required')
    with path.open('rb') as source:
        raw=source.read(2*1024*1024+1)
    if len(raw)>2*1024*1024:raise ValueError('original scope getter source exceeds budget')
    if (vars(qualification).get('_origin_source_check') is not checker
            or vars(identity).get('freeze_function') is not freezer
            or not _source_match(checker_binding,checker) or not _source_match(freezer_binding,freezer)):
        raise ValueError('original scope source checker changed')
    actual,binding=checker('trading.entry_model_pin','DevEntryModelSession.scope_sha256',
        _entry_module,_PIN_SCOPE_GETTER,path,raw,{},freezer)
    if actual is not _PIN_SCOPE_GETTER or not _source_match(binding,actual):
        raise ValueError('original scope getter source required')
    return binding.sha256


def _guard():
    from trading.native_training_qualification import _origin
    if (_source_match is not _PIN_MATCH or _source_match.__code__ is not _PIN_MATCH_CODE
            or _source_match.__globals__ is not globals() or _source_match.__defaults__ is not None
            or _source_match.__kwdefaults__ is not None or _source_match.__closure__ is not None):
        raise ValueError('original model read matcher helper changed')
    if (globals().get('sys') is not _PIN_SYS
            or _PIN_SYS.modules.get('trading.entry_model_pin') is not _entry_module
            or vars(_entry_module).get('_CURRENT') is not _PIN_CONTEXT or type(_PIN_CONTEXT) is not ContextVar
            or vars(_entry_module).get('current_entry_model_context') is not _PIN_CONTEXT_FN
            or _PIN_CONTEXT_FN.__globals__.get('_CURRENT') is not _PIN_CONTEXT
            or globals().get('sys') is not _PIN_SYS or vars(_PIN_SYS).get('_getframe') is not _PIN_GETFRAME
            or type(_PIN_GETFRAME) is not BuiltinFunctionType):
        raise ValueError('original model read context and frame dispatch required')
    if (vars(_entry_module).get('EntryModelContext') is not _PIN_ENTRY_CONTEXT
            or vars(_entry_module).get('DevEntryModelSession') is not _PIN_SESSION
            or type(_PIN_ENTRY_CONTEXT) is not type or type(_PIN_SESSION) is not type
            or _PIN_ENTRY_CONTEXT.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or _PIN_SESSION.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or any(vars(_PIN_ENTRY_CONTEXT).get(name) is not descriptor for name,descriptor in _PIN_CONTEXT_SLOTS.items())
            or any(vars(_PIN_SESSION).get(name) is not descriptor for name,descriptor in _PIN_SESSION_SLOTS.items())
            or vars(_PIN_SESSION).get('scope_sha256') is not _PIN_SCOPE_PROPERTY
            or type(_PIN_SCOPE_PROPERTY) is not property or _PIN_SCOPE_PROPERTY.fget is not _PIN_SCOPE_GETTER
            or _PIN_SCOPE_GETTER.__code__ is not _PIN_SCOPE_GETTER_CODE
            or _PIN_SCOPE_GETTER.__globals__ is not vars(_entry_module)
            or sys.modules.get('hashlib') is not _PIN_HASHLIB or vars(_entry_module).get('hashlib') is not _PIN_HASHLIB
            or vars(_PIN_HASHLIB).get('sha256') is not _PIN_SHA256
            or _PIN_SCOPE_GETTER.__defaults__ is not None or _PIN_SCOPE_GETTER.__kwdefaults__ is not None
            or _PIN_SCOPE_GETTER.__closure__ is not None):
        raise ValueError('original entry context and session accessors required')
    roles={
        'witness_new':(__name__,'OriginalModelReadWitness.__new__',_PIN_WITNESS_NEW),
        'witness_slots':(__name__,'_witness_slots',_witness_slots),
        'heads':(__name__,'_heads',_heads),
        'selection_frame':(__name__,'_selection_frame',_selection_frame),
        'state':(__name__,'_state',_state),
        'actor':(__name__,'_actor',_actor),
        'authority_identity':(__name__,'_authority_identity',_authority_identity),
        'scope_source_check':(__name__,'_scope_source_check',_scope_source_check),
        'source_match':(__name__,'_source_match',_source_match),
        'document_native':(__name__,'_document_native',_document_native),
        'guard':(__name__,'_guard',_guard),
        'read':(__name__,'read_original_model_snapshot',read_original_model_snapshot),
        'bind':(__name__,'bind_original_model_read_document',bind_original_model_read_document),
        'inspect':(__name__,'inspect_original_model_read_document',inspect_original_model_read_document),
        'canonical':('trading.original_persistence_receipts','canonical',canonical),
        'digest':('trading.original_persistence_receipts','digest',digest),
        'context_current':('trading.entry_model_pin','current_entry_model_context',_PIN_CONTEXT_FN),
        'document_converter':('trading.expectancy_contract_codec','ParsedContractDocument.to_native',vars(_PIN_DOCUMENT)['to_native']),
    }
    profiles={}
    for key,(module,path,target) in roles.items():
        fn,binding=_origin(module,path)
        if (_source_match is not _PIN_MATCH or _source_match.__code__ is not _PIN_MATCH_CODE
                or _source_match.__globals__ is not globals() or fn is not target or not _source_match(binding,fn)):
            raise ValueError('original model read source helper changed')
        profiles[key]=binding.sha256
    _actor()
    profiles['scope_getter']=_scope_source_check()
    return profiles

_PIN_MATCH=_source_match;_PIN_MATCH_CODE=_source_match.__code__
_PIN_GUARD=_guard;_PIN_GUARD_CODE=_guard.__code__

_PIN_HEADS=_heads;_PIN_HEADS_CODE=_heads.__code__
_PIN_STATE=_state;_PIN_STATE_CODE=_state.__code__
