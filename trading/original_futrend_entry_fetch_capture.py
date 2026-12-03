"""Opt-in original FUTREND entry fetch caller tickets; no receipt or grant."""
import inspect
import json
import math
import os
import sys
import threading
from types import ModuleType, BuiltinFunctionType
from weakref import WeakKeyDictionary
from trading.original_persistence_receipts import _RUNTIME, canonical, digest

_SEAL=object()
_LOCK=threading.RLock()
_TICKETS=WeakKeyDictionary()
_OBSERVATIONS=WeakKeyDictionary()
_MAX_TICKETS=64
_MAX_RESULT_BYTES=65536
class _Ticket:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('original fetch ticket required')
        return object.__new__(cls)
    def __copy__(self):raise TypeError('ticket cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('ticket cannot be copied')
    def __reduce__(self):raise TypeError('ticket cannot be serialized')

class OriginalFutrendEntryFetchObservation(_Ticket):
    """Opaque retained caller observation, never a fill or account grant."""
    pass

class _Facts:
    __slots__=('raw',)
    def __init__(self,raw):
        if type(raw) is not bytes:raise TypeError('original fetch facts bytes required')
        object.__setattr__(self,'raw',raw)
    def __setattr__(self,name,value):raise TypeError('original fetch facts immutable')
    def to_native(self):return json.loads(self.raw)

_PIN_OBSERVATION=OriginalFutrendEntryFetchObservation
_PIN_FACTS=_Facts
_PIN_FACTS_RAW=vars(_Facts)['raw']
_PIN_FACTS_INIT=_Facts.__init__
_PIN_FACTS_SETATTR=_Facts.__setattr__
_PIN_FACTS_NATIVE=_Facts.to_native
_PIN_TICKET=_Ticket
_PIN_OBJECT=object
_PIN_BUILTINS=sys.modules['builtins']
_PIN_SYS=sys
_PIN_MATH=math
_PIN_GETSIZEOF=sys.getsizeof
_PIN_ISFINITE=math.isfinite
_PIN_TICKET_NEW=_Ticket.__new__
_PIN_TICKET_NEW_CODE=_Ticket.__new__.__code__

def _ticket_slots():
    if (type(_MAX_TICKETS) is not int or _MAX_TICKETS!=64
            or type(_MAX_RESULT_BYTES) is not int or _MAX_RESULT_BYTES!=65536
            or sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
            or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT
            or _Ticket is not _PIN_TICKET or type(_PIN_TICKET) is not type
            or _PIN_TICKET.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_TICKET.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_TICKET.__bases__!=(_PIN_OBJECT,) or _PIN_TICKET.__new__ is not _PIN_TICKET_NEW
            or _PIN_TICKET.__init__ is not _PIN_OBJECT.__init__ or _PIN_OBSERVATION.__init__ is not _PIN_OBJECT.__init__
            or _PIN_TICKET_NEW.__code__ is not _PIN_TICKET_NEW_CODE or _PIN_TICKET_NEW.__globals__ is not globals()
            or _PIN_TICKET.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or _PIN_TICKET.__setattr__ is not _PIN_OBJECT.__setattr__
            or OriginalFutrendEntryFetchObservation is not _PIN_OBSERVATION or type(_PIN_OBSERVATION) is not type
            or _PIN_OBSERVATION.__bases__!=(_PIN_TICKET,) or _PIN_OBSERVATION.__new__ is not _PIN_TICKET_NEW
            or _PIN_OBSERVATION.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_OBSERVATION.__eq__ is not _PIN_OBJECT.__eq__
            or _Facts is not _PIN_FACTS or type(_PIN_FACTS) is not type or _PIN_FACTS.__bases__!=(_PIN_OBJECT,)
            or _PIN_FACTS.__new__ is not _PIN_OBJECT.__new__
            or _PIN_FACTS.__getattribute__ is not _PIN_OBJECT.__getattribute__
            or vars(_PIN_FACTS).get('raw') is not _PIN_FACTS_RAW
            or vars(_PIN_FACTS).get('__init__') is not _PIN_FACTS_INIT
            or vars(_PIN_FACTS).get('__setattr__') is not _PIN_FACTS_SETATTR
            or vars(_PIN_FACTS).get('to_native') is not _PIN_FACTS_NATIVE):
        raise ValueError('original fetch ticket slots required')

def _charge_fence(charge):
    # The existing checker executes these exact globals directly. Test them
    # before any dereference of a possibly foreign replacement.
    namespace=charge.__globals__
    if type(_PIN_SYS) is not ModuleType or type(_PIN_MATH) is not ModuleType:
        raise ValueError('original fetch graph dispatch and budgets required')
    cross=_PIN_SYS.modules.get('trading.original_cross_runtime_capture')
    if (globals().get('sys') is not _PIN_SYS or globals().get('math') is not _PIN_MATH
            or _PIN_SYS.modules.get('sys') is not _PIN_SYS or _PIN_SYS.modules.get('math') is not _PIN_MATH
            or type(cross) is not ModuleType or vars(cross) is not namespace
            or namespace.get('_private_graph_charge') is not charge
            or namespace.get('sys') is not _PIN_SYS or namespace.get('math') is not _PIN_MATH
            or vars(_PIN_SYS).get('getsizeof') is not _PIN_GETSIZEOF
            or vars(_PIN_MATH).get('isfinite') is not _PIN_ISFINITE
            or type(_PIN_GETSIZEOF) is not BuiltinFunctionType or type(_PIN_ISFINITE) is not BuiltinFunctionType
            or type(namespace.get('_PRIVATE_RETURN_BYTES')) is not int or namespace['_PRIVATE_RETURN_BYTES']!=65536
            or type(_MAX_RESULT_BYTES) is not int or _MAX_RESULT_BYTES!=65536
            or type(_MAX_TICKETS) is not int or _MAX_TICKETS!=64):
        raise ValueError('original fetch graph dispatch and budgets required')

def _graph_digest(value):
    # Charge the exact built-in graph before canonicalization; no raw order is
    # included in observations, and unsupported SDK graphs stay unobserved.
    from trading.native_training_qualification import _origin
    charge,binding=_origin('trading.original_cross_runtime_capture','_private_graph_charge')
    if not _source_match(binding,charge):raise ValueError('original bounded graph checker changed')
    if (_charge_fence is not _PIN_CHARGE_FENCE or _charge_fence.__code__ is not _PIN_CHARGE_FENCE_CODE
            or _charge_fence.__globals__ is not globals() or _charge_fence.__defaults__ is not None
            or _charge_fence.__kwdefaults__ is not None or _charge_fence.__closure__ is not None):
        raise ValueError('original fetch graph fence changed')
    _charge_fence(charge)
    charged=charge(value) if type(value) is dict else None
    if (_charge_fence is not _PIN_CHARGE_FENCE or _charge_fence.__code__ is not _PIN_CHARGE_FENCE_CODE
            or _charge_fence.__globals__ is not globals() or _charge_fence.__defaults__ is not None
            or _charge_fence.__kwdefaults__ is not None or _charge_fence.__closure__ is not None):
        raise ValueError('original fetch graph fence changed')
    _charge_fence(charge)
    if charged is None:raise ValueError('bounded original order graph required')
    raw=canonical(value)
    if len(raw)>_MAX_RESULT_BYTES:raise ValueError('bounded original result bytes required')
    return digest(value)

def _original_context(host, helper):
    from trading.native_training_qualification import _origin
    from trading import original_futrend_admin_capture as admin
    invocation=_RUNTIME.get()
    if invocation is None:return None
    recorder=getattr(invocation,'recorder',None)
    if recorder is None or getattr(recorder,'owner',None) is not host:return None
    owner=vars(recorder).get('_entry_owner_recorder')
    if owner is None:return None
    group,group_binding=_origin('trading.original_futrend_admin_capture','_group')
    if vars(admin).get('_group') is not group or not _source_match(group_binding,group):raise ValueError('original owner group required')
    functions,bindings,profiles,checked=group()
    verify,verify_binding=_origin('trading.futrend_entry_policy','verify_futrend_entry_fill')
    bridge,bridge_binding=_origin('core.trend_futures_bot','TrendFuturesBot._verify_entry_fill')
    if (not checked(verify_binding,verify) or not checked(bridge_binding,bridge)
            or helper.f_code is not verify.__code__ or helper.f_globals is not verify.__globals__):
        raise ValueError('actual original entry verify frame required')
    parent=helper.f_back
    if parent is None or parent.f_code is not bridge.__code__ or parent.f_globals is not bridge.__globals__:
        raise ValueError('actual original verify bridge required')
    entry=parent.f_back
    if entry is None or entry.f_code is not functions['entry'].__code__ or entry.f_globals is not functions['entry'].__globals__:
        raise ValueError('actual original FUTREND entry frame required')
    wrapper=entry.f_back;invoke=None if wrapper is None else wrapper.f_back
    if (wrapper is None or invoke is None or wrapper.f_code is not functions['wrapper'].__code__
            or wrapper.f_globals is not functions['wrapper'].__globals__ or invoke.f_code is not functions['invoke'].__code__
            or invoke.f_globals is not functions['invoke'].__globals__ or invoke.f_locals.get('invocation') is not invocation
            or invoke.f_locals.get('function') is not functions['wrapper'] or invoke.f_locals.get('kind')!='private_entry'
            or entry.f_locals.get('host') is not host
            or entry.f_locals.get('entry_mode')!='LIVE'):
        raise ValueError('actual original entry invocation required')
    if not checked(bindings['_owner'],functions['_owner']):raise ValueError('original owner checker changed')
    authority=functions['_owner'](invocation,entry,functions,bindings,checked)
    return invocation,entry,authority,functions,bindings,checked,verify_binding.sha256,bridge_binding.sha256

def begin_original_futrend_entry_fetch(host, order_id, symbol, native):
    if (_source_guard is not _PIN_SOURCE_GUARD or _source_guard.__code__ is not _PIN_SOURCE_GUARD_CODE
            or _source_guard.__globals__ is not globals() or _source_guard.__defaults__ is not None
            or _source_guard.__kwdefaults__ is not None or _source_guard.__closure__ is not None):
        raise ValueError('original fetch source guard changed')
    _source_profiles=_source_guard()
    helper=inspect.currentframe().f_back
    try:
        context=_original_context(host,helper)
        if context is None:return None
        invocation,entry,authority,functions,bindings,checked,verify_sha,bridge_sha=context
        loc=helper.f_locals; e=entry.f_locals
        if (loc.get('host') is not host or loc.get('oid')!=order_id or loc.get('full')!=symbol
                or type(order_id) is not str or not 0<len(order_id)<=128 or type(symbol) is not str
                or symbol!=e.get('full') or loc.get('expected_client_id')!=e.get('_cid')
                or type(loc.get('attempt')) is not int or loc['attempt'] not in (0,1)
                or not loc.get('reservation')):
            raise ValueError('actual reserved FUTREND fetch operands required')
        from trading.native_training_qualification import _origin
        descriptor,descriptor_binding=_origin('trading.original_futrend_mexc_fetch_descriptor','inspect_mexc_entry_fetch_descriptor')
        if not checked(descriptor_binding,descriptor):raise ValueError('original fetch descriptor required')
        if loc.get('_fetch_native') is not native:raise ValueError('actual original fetch target required')
        pre=descriptor(host.ex,native,symbol)
        if 'scope_version' in invocation.recorder.scope:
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
            require_credential_capture_binding(host, invocation.recorder.scope,
                invocation.recorder._credential_exchange, receiver=native.__self__)
        started=__import__('time').monotonic_ns()
        if type(authority['ack_ns']) is not int or authority['ack_ns']>started:raise ValueError('owner ACK must precede fetch')
        # Keep frame identities, not frame objects: the live caller owns the
        # ticket, so retaining a frame here would create a weak-key cycle.
        row=dict(host=host,helper_id=id(helper),entry_id=id(entry),invocation=invocation,owner=authority['owner'],
            lease=authority['lease'],owner_observation=authority['owner_observation'],registration=canonical(authority['registration']),
            subject=(e.get('entry_id'),symbol,e.get('_cid'),order_id,loc['attempt']),pid=os.getpid(),thread=threading.get_ident(),
            native=native,descriptor=descriptor,descriptor_binding=descriptor_binding,pre=pre,started=started,
            verify_sha=verify_sha,bridge_sha=bridge_sha,source_profiles=_source_profiles)
        _ticket_slots();ticket=_Ticket(_SEAL)
        with _LOCK:
            if len(_TICKETS)>=_MAX_TICKETS:raise ValueError('bounded original fetch tickets required')
            _ticket_slots();_TICKETS[ticket]=row
        return ticket
    finally:del helper

def finish_original_futrend_entry_fetch(ticket, result):
    if (_source_guard is not _PIN_SOURCE_GUARD or _source_guard.__code__ is not _PIN_SOURCE_GUARD_CODE
            or _source_guard.__globals__ is not globals() or _source_guard.__defaults__ is not None
            or _source_guard.__kwdefaults__ is not None or _source_guard.__closure__ is not None):
        raise ValueError('original fetch source guard changed')
    _source_profiles=_source_guard()
    _ticket_slots()
    if type(ticket) is not _PIN_TICKET:raise ValueError('original fetch ticket required')
    with _LOCK:
        _ticket_slots();row=_TICKETS.pop(ticket,None)
    if row is None:raise ValueError('fresh original fetch ticket required')
    helper=inspect.currentframe().f_back
    try:
        if (id(helper)!=row['helper_id'] or helper.f_locals.get('refreshed') is not result
                or (os.getpid(),threading.get_ident())!=(row['pid'],row['thread'])):
            raise ValueError('same original caller and returned result required')
        context=_original_context(row['host'],helper)
        if context is None:raise ValueError('original fetch owner unavailable')
        invocation,entry,authority,functions,bindings,checked,verify_sha,bridge_sha=context
        if 'scope_version' in invocation.recorder.scope:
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
            require_credential_capture_binding(row['host'], invocation.recorder.scope,
                invocation.recorder._credential_exchange, receiver=row['native'].__self__)
        e=entry.f_locals;loc=helper.f_locals
        if (invocation is not row['invocation'] or id(entry)!=row['entry_id']
                or authority['owner'] is not row['owner'] or authority['lease'] is not row['lease']
                or authority['owner_observation'] is not row['owner_observation']
                or canonical(authority['registration'])!=row['registration']
                or loc.get('_fetch_native') is not row['native']
                or (e.get('entry_id'),e.get('full'),e.get('_cid'),loc.get('oid'),loc.get('attempt'))!=row['subject']):
            raise ValueError('original owner and generation changed')
        if not checked(row['descriptor_binding'],row['descriptor']):raise ValueError('original fetch descriptor changed')
        row['descriptor'](row['host'].ex,row['native'],row['subject'][1],previous=row['pre'])
        fingerprint=_graph_digest(result)
        if (_source_profiles!=row['source_profiles'] or verify_sha!=row['verify_sha'] or bridge_sha!=row['bridge_sha']):
            raise ValueError('original caller sources changed')
        from trading.original_futrend_entry_fetch_receipt_contract import validate_original_futrend_entry_fetch_observation
        from uuid import uuid4
        pre=row['pre'];context=authority['lease']['context'];subject=row['subject']
        profiles={'caller.verify':verify_sha,'caller.bridge':bridge_sha,
                  'descriptor.fetch':pre['fetch_sha256'],'descriptor.entry':pre['entry_source_sha256']}
        profiles.update({'parser.'+k:v for k,v in pre['parser_profiles'].items()})
        profiles.update({'precise.'+k:v for k,v in pre['precise_profiles'].items()})
        request=dict(symbol=subject[1],native_symbol=pre['native_id'],order_id_sha256=digest(subject[3]),attempt=subject[4])
        credential = 'scope_version' in context.scope
        facts=dict(schema_version=2 if credential else 1,
            kind='original_futrend_entry_fetch_observation_v2' if credential else 'original_futrend_entry_fetch_observation_v1',observation_id=uuid4().hex,
            scope=dict(context.scope),entry_id=subject[0],symbol=subject[1],direction='LONG',invocation_id=invocation.identity,
            client_id_sha256=digest(subject[2]),order_id_sha256=request['order_id_sha256'],role='exchange.fetch_order',
            request=request,request_sha256=digest(request),outcome='returned',error_kind=None,
            monotonic_start_ns=row['started'],monotonic_end_ns=__import__('time').monotonic_ns(),
            owner_observation_sha256=authority['owner_sha256'],source_profiles=profiles,
            result_sha256=fingerprint,caller_observed=True,
            verification_flags=dict(source_authority_verified=False,account_truth_verified=False,
                serving_authorized=False,fill_verified=False,cash_verified=False,finance_verified=False))
        from trading.native_training_qualification import _origin as _validate_origin
        _validate_fn,_validate_binding=_validate_origin('trading.original_futrend_entry_fetch_receipt_contract','validate_original_futrend_entry_fetch_observation')
        if _validate_fn is not validate_original_futrend_entry_fetch_observation or not _source_match(_validate_binding,_validate_fn):
            raise ValueError('original fetch validator changed')
        _validate_fn(facts)
        records=row['lease'].setdefault('entry_fetch_observations',[])
        if type(records) is not list or len(records)>=64:raise ValueError('bounded original caller observations required')
        _ticket_slots();observation=OriginalFutrendEntryFetchObservation(_SEAL)
        origin=dict(result=result,result_sha256=fingerprint,owner_observation=authority['owner_observation'],
            owner_sha256=authority['owner_sha256'],registration=canonical(authority['registration']),
            descriptor=row['descriptor'],descriptor_binding=row['descriptor_binding'],pre=pre,host=row['host'],
            native=row['native'],symbol=subject[1],caller_profiles=(verify_sha,bridge_sha),
            source_profiles=_source_profiles,facts_sha256=digest(facts))
        with _LOCK:
            if len(_OBSERVATIONS)>=64:raise ValueError('bounded original fetch observations required')
            _ticket_slots();_OBSERVATIONS[observation]=(canonical(facts),origin)
        records.append(observation)
        from trading.native_training_qualification import _origin as _enqueue_origin
        enqueue,enqueue_binding=_enqueue_origin('trading.native_finance_receipt_producer','enqueue_original_futrend_entry_fetch_observation')
        converter,converter_binding=_enqueue_origin('trading.native_finance_receipt_producer','NativeFinanceReceiptFacts.to_native')
        producer=sys.modules.get('trading.native_finance_receipt_producer')
        facts_type=None if type(producer) is not ModuleType else vars(producer).get('NativeFinanceReceiptFacts')
        if (type(producer) is not ModuleType or vars(producer).get('enqueue_original_futrend_entry_fetch_observation') is not enqueue
                or type(facts_type) is not type or vars(facts_type).get('to_native') is not converter
                or not _source_match(enqueue_binding,enqueue) or not _source_match(converter_binding,converter)):
            raise ValueError('original fetch receipt admission source required')
        admission_facts=enqueue(authority['lease']['binding'],observation)
        if (type(admission_facts) is not facts_type or vars(producer).get('NativeFinanceReceiptFacts') is not facts_type
                or vars(facts_type).get('to_native') is not converter or not _source_match(converter_binding,converter)):
            raise ValueError('original fetch receipt admission converter changed')
        admission=converter(admission_facts)
        emissions=authority['lease'].setdefault('entry_fetch_emissions',[])
        if type(emissions) is not list or len(emissions)>=64:raise ValueError('bounded original fetch emissions required')
        emissions.append(admission)
        return observation
    finally:
        row.clear();del helper


def inspect_original_futrend_entry_fetch_observation(observation):
    if (_source_guard is not _PIN_SOURCE_GUARD or _source_guard.__code__ is not _PIN_SOURCE_GUARD_CODE
            or _source_guard.__globals__ is not globals() or _source_guard.__defaults__ is not None
            or _source_guard.__kwdefaults__ is not None or _source_guard.__closure__ is not None):
        raise ValueError('original fetch source guard changed')
    _source_profiles=_source_guard()
    _ticket_slots()
    with _LOCK:
        _ticket_slots()
        if type(observation) is not _PIN_OBSERVATION or observation not in _OBSERVATIONS:
            raise ValueError('genuine original FUTREND fetch observation required')
        raw,origin=_OBSERVATIONS[observation]
    from trading.native_training_qualification import _origin
    from trading import original_futrend_admin_capture as admin
    group,group_binding=_origin('trading.original_futrend_admin_capture','_group')
    if vars(admin).get('_group') is not group or not _source_match(group_binding,group):raise ValueError('original owner group changed')
    functions,bindings,_,checked=group()
    verify,vb=_origin('trading.futrend_entry_policy','verify_futrend_entry_fill')
    bridge,bb=_origin('core.trend_futures_bot','TrendFuturesBot._verify_entry_fill')
    if (_source_profiles!=origin['source_profiles'] or (vb.sha256,bb.sha256)!=origin['caller_profiles'] or not checked(vb,verify) or not checked(bb,bridge)):
        raise ValueError('original fetch caller sources changed')
    if not checked(origin['descriptor_binding'],origin['descriptor']):raise ValueError('original fetch descriptor changed')
    origin['descriptor'](origin['host'].ex,origin['native'],origin['symbol'],previous=origin['pre'])
    if _graph_digest(origin['result'])!=origin['result_sha256']:
        raise ValueError('actual original fetch result changed')
    if not checked(bindings['owner_inspect'],functions['owner_inspect']):raise ValueError('original owner inspector changed')
    owner=functions['owner_inspect'](origin['owner_observation']).to_native()
    facts=json.loads(raw)
    scope=dict(facts['scope'],entry_id=facts['entry_id'],symbol=facts['symbol'],direction=facts['direction'])
    keys=('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity')
    if (digest(owner)!=origin['owner_sha256'] or digest(facts)!=origin['facts_sha256']
            or canonical(owner['native_scope'])!=canonical(scope)
            or canonical({key:owner['generation_registration'][key] for key in keys})!=origin['registration']
            or owner['commit_ack_observation']['first_ack_verified'] is not True
            or owner['commit_ack_observation']['monotonic_after_ns']>facts['monotonic_start_ns']):
        raise ValueError('original owner first ACK or generation changed')
    from trading.original_futrend_entry_fetch_receipt_contract import validate_original_futrend_entry_fetch_observation
    validate_fn,validate_binding=_origin('trading.original_futrend_entry_fetch_receipt_contract','validate_original_futrend_entry_fetch_observation')
    if validate_fn is not validate_original_futrend_entry_fetch_observation or not _source_match(validate_binding,validate_fn):
        raise ValueError('original fetch validator changed')
    validate_fn(facts)
    return _Facts(raw)


def inspect_original_futrend_entry_fetch_facts(value):
    if (_source_guard is not _PIN_SOURCE_GUARD or _source_guard.__code__ is not _PIN_SOURCE_GUARD_CODE
            or _source_guard.__globals__ is not globals() or _source_guard.__defaults__ is not None
            or _source_guard.__kwdefaults__ is not None or _source_guard.__closure__ is not None):
        raise ValueError('original fetch source guard changed')
    _source_profiles=_source_guard()
    _ticket_slots()
    if type(value) is not _PIN_FACTS:raise ValueError('genuine fetch facts required')
    return _PIN_FACTS_NATIVE(value)


def _source_match(binding, target):
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    module=sys.modules.get('trading.loaded_code_identity')
    if type(module) is not ModuleType:raise ValueError('original fetch matcher module required')
    namespace=vars(module);klass=namespace.get('FrozenFunction')
    if (type(klass) is not type or vars(klass).get('matches') is not matcher
            or matcher.__globals__ is not namespace or matcher.__defaults__ is not None
            or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None
            or type(binding) is not klass):raise ValueError('original fetch matcher required')
    code=matcher.__code__
    if (sys.modules.get('trading.loaded_code_identity') is not module
            or vars(module).get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
            or matcher.__code__ is not code or matcher.__globals__ is not namespace
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('held fetch matcher changed')
    return matcher(binding,target)


def _source_guard():
    from trading.native_training_qualification import _origin
    if (_source_match is not _PIN_SOURCE_MATCH or _source_match.__code__ is not _PIN_SOURCE_MATCH_CODE
            or _source_match.__globals__ is not globals() or _source_match.__defaults__ is not None
            or _source_match.__kwdefaults__ is not None or _source_match.__closure__ is not None):
        raise ValueError('original fetch source matcher changed')
    roles={
        'ticket_new':(__name__,'_Ticket.__new__',_PIN_TICKET_NEW),
        'facts_init':(__name__,'_Facts.__init__',_PIN_FACTS_INIT),
        'facts_setattr':(__name__,'_Facts.__setattr__',_PIN_FACTS_SETATTR),
        'facts_native':(__name__,'_Facts.to_native',_PIN_FACTS_NATIVE),
        'ticket_slots':(__name__,'_ticket_slots',_ticket_slots),
        'graph_digest':(__name__,'_graph_digest',_graph_digest),
        'charge_fence':(__name__,'_charge_fence',_charge_fence),
        'context':(__name__,'_original_context',_original_context),
        'source_match':(__name__,'_source_match',_source_match),
        'source_guard':(__name__,'_source_guard',_source_guard),
        'begin':(__name__,'begin_original_futrend_entry_fetch',begin_original_futrend_entry_fetch),
        'finish':(__name__,'finish_original_futrend_entry_fetch',finish_original_futrend_entry_fetch),
        'inspect':(__name__,'inspect_original_futrend_entry_fetch_observation',inspect_original_futrend_entry_fetch_observation),
        'facts':(__name__,'inspect_original_futrend_entry_fetch_facts',inspect_original_futrend_entry_fetch_facts),
        'canonical':('trading.original_persistence_receipts','canonical',canonical),
        'digest':('trading.original_persistence_receipts','digest',digest),
    }
    profiles={}
    for key,(module,path,target) in roles.items():
        fn,binding=_origin(module,path)
        if (_source_match is not _PIN_SOURCE_MATCH or _source_match.__code__ is not _PIN_SOURCE_MATCH_CODE
                or _source_match.__globals__ is not globals() or _source_match.__defaults__ is not None
                or _source_match.__kwdefaults__ is not None or _source_match.__closure__ is not None):
            raise ValueError('original fetch source matcher changed')
        if fn is not target or not _source_match(binding,fn):raise ValueError('original fetch source helper changed')
        profiles[key]=binding.sha256
    for key,module,path in (
        ('graph_checker','trading.original_cross_runtime_capture','_private_graph_charge'),
        ('descriptor','trading.original_futrend_mexc_fetch_descriptor','inspect_mexc_entry_fetch_descriptor'),
        ('validator','trading.original_futrend_entry_fetch_receipt_contract','validate_original_futrend_entry_fetch_observation'),
        ('enqueue','trading.native_finance_receipt_producer','enqueue_original_futrend_entry_fetch_observation'),
        ('admission_converter','trading.native_finance_receipt_producer','NativeFinanceReceiptFacts.to_native')):
        fn,binding=_origin(module,path)
        loaded=sys.modules.get(module)
        if type(loaded) is not ModuleType:raise ValueError('original fetch external source module required')
        current=(vars(vars(loaded).get('NativeFinanceReceiptFacts')).get('to_native')
            if key=='admission_converter' and type(vars(loaded).get('NativeFinanceReceiptFacts')) is type
            else vars(loaded).get(path))
        if (_source_match is not _PIN_SOURCE_MATCH or _source_match.__code__ is not _PIN_SOURCE_MATCH_CODE
                or _source_match.__globals__ is not globals() or current is not fn or not _source_match(binding,fn)):
            raise ValueError('original fetch external source changed')
        profiles[key]=binding.sha256
    return profiles

_PIN_CHARGE_FENCE=_charge_fence
_PIN_CHARGE_FENCE_CODE=_charge_fence.__code__
_PIN_SOURCE_MATCH=_source_match
_PIN_SOURCE_MATCH_CODE=_source_match.__code__
_PIN_SOURCE_GUARD=_source_guard
_PIN_SOURCE_GUARD_CODE=_source_guard.__code__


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
