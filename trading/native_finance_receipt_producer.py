"""Native finance observation -> bounded queue -> separate DEV receipt store.

Only issued native observations can populate the source ledger. Queue admission,
finance COMMIT, receipt fact COMMIT and first witness are separate observations.
The worker never queries or changes the financial connection. These cooperating
in-process capabilities are not a sandbox against hostile Python code.
"""
from dataclasses import dataclass
import hashlib
import json
import os
import sys
from pathlib import Path
import sqlite3
import threading
import time
from uuid import uuid4
from weakref import WeakKeyDictionary, ref

from sqlite_safety import apply_remaining_busy_timeout, retry_sqlite_busy_before_deadline
from trading.original_persistence_receipts import (
    OperationContext, ReceiptQueue, canonical, digest, MAX_FACT_BYTES, receipt_admission_lock,
)
from trading import expectancy_artifact_store as owners

_SEAL=object()
_LOCK=threading.RLock()
_BINDINGS=WeakKeyDictionary()
_DELIVERIES=WeakKeyDictionary()
_MAX_RECORDS=1024
_MAX_BYTES=32*1024*1024
_MAX_BACKEND_RECORDS=4096
_MAX_BACKEND_BYTES=64*1024*1024
_FLAGS=dict(source_authority_verified=False,account_truth_verified=False,serving_authorized=False)


class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('native receipt identities cannot be reconstructed')
        return super().__new__(cls)
    def __copy__(self):raise TypeError('native receipt identities cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native receipt identities cannot be copied')
    def __reduce__(self):raise TypeError('native receipt identities cannot be serialized')


class NativeFinanceReceiptBinding(_Token):pass
class NativeFinanceReceiptDelivery(_Token):pass


@dataclass(frozen=True,slots=True)
class NativeFinanceReceiptFacts:
    canonical_bytes:bytes
    def to_native(self):return json.loads(self.canonical_bytes)


def _facts(value):return NativeFinanceReceiptFacts(canonical(value))


def _native_sample():
    from trading.native_training_qualification import _origin as original
    sample,_=original('trading.original_feature_observation','_sample')
    import core.clock
    return sample()[0]


def _completed_span(kind,start,before,returned,caller_sha):
    after=_native_sample()
    sampled=time.monotonic_ns()
    if not start<=returned<=sampled:raise ValueError('native persistence monotonic span reversed')
    return dict(kind=kind,monotonic_before_ns=start,monotonic_after_ns=returned,
        monotonic_sampled_ns=sampled,capture_before=before,capture_after=after,
        caller_loaded_manifest_sha256=caller_sha)


def _origin(name):
    from trading.native_training_qualification import _origin as original
    return original('trading.native_finance_journal',name)[0]


def _owner_origin(name):
    from trading.native_training_qualification import _origin as original
    return original('trading.native_owner_write_journal',name)[0]


def _registration(value):
    return {key:value[key] for key in ('generation_id','registration_ref','registry_namespace_sha256',
        'database_identity','registry_identity')}


def _context(context):
    if type(context) is not OperationContext or type(context.sink) is not ReceiptQueue:
        raise ValueError('exact immutable operation context and native receipt queue required')
    return canonical(dict(operation_id=context.operation_id,invocation_id=context.invocation_id,
        request_sha256=context.request_sha256,source_policy_sha256=context.source_policy_sha256,
        scope=dict(context.scope),generation=context.generation,producer_id=context.producer_id))


def _binding(binding,*,actor=True,deadline_monotonic=None,for_seal=False):
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise TimeoutError('original receipt binding deadline expired')
    if type(binding) is not NativeFinanceReceiptBinding or binding not in _BINDINGS:
        raise ValueError('registered native finance receipt binding required')
    state=_BINDINGS[binding]
    if state['pid']!=os.getpid() or (actor and state['thread']!=threading.get_ident()):
        raise ValueError('native finance producer belongs to another process or thread')
    if actor and (not state['active'] or (state['admission_closed'] and not for_seal)):
        raise ValueError('native receipt binding is sealed')
    if _context(state['context'])!=state['context_bytes'] or state['context'].sink is not state['queue']:
        raise ValueError('native operation context changed')
    if actor:
        options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
        facts=_origin('inspect_native_finance_journal')(
            state['capability'],connection=state['connection'],**options).to_native()
        if canonical(_registration(facts))!=state['registration_bytes']:
            raise ValueError('native finance generation registration changed')
    return state


def bind_native_finance_receipts(context,*,journal_capability,finance_connection,deadline_monotonic=None):
    context_bytes=_context(context)
    if finance_connection.in_transaction:
        raise ValueError('receipt binding must precede the original financial transaction')
    options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
    facts = _origin('inspect_native_finance_journal')(
        journal_capability, connection=finance_connection, **options).to_native()
    registration_bytes = canonical(_registration(facts))
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise TimeoutError('original finance receipt binding deadline expired')
    if len(_BINDINGS)>=128:raise ValueError('native finance receipt binding registry bounded')
    binding=NativeFinanceReceiptBinding(_SEAL)
    _BINDINGS[binding]=dict(pid=os.getpid(),thread=threading.get_ident(),context=context,
        context_bytes=context_bytes,queue=context.sink,connection=finance_connection,capability=journal_capability,
        registration_bytes=registration_bytes,active=True,admission_closed=False,backend_ref=None,
        prepared={},prepared_bytes=0,emitted={},emitted_bytes=0,accepted={},accepted_bytes=0)
    return binding


def abandon_unbound_native_finance_receipts(binding):
    """Release failed setup only; never discard an admitted source record."""
    state=_binding(binding)
    with _LOCK:
        if (state['backend_ref'] is not None or state['prepared'] or state['accepted']
                or state['emitted'] or state['connection'].in_transaction):
            raise ValueError('only an unused idle unbound receipt producer can be abandoned')
        state['active']=False
        _BINDINGS.pop(binding,None)
    return True


def prepare_native_finance_receipt(binding,transaction_guard,actual_params):
    state=_binding(binding)
    guard=_origin('inspect_native_finance_preinsert_request_frame')(transaction_guard,
        connection=state['connection'],journal_capability=state['capability']).to_native()
    if type(actual_params) is not tuple or len(actual_params)!=37:
        raise ValueError('exact original 37 SQL operands required')
    if (guard['generation_id']!=json.loads(state['registration_bytes'])['generation_id']
            or guard['actual_params_sha256']!=digest(actual_params)):
        raise ValueError('original guard and actual financial operands differ')
    context=json.loads(state['context_bytes'])
    if context['generation'] is not None and context['generation']!=actual_params[35]:
        raise ValueError('declared context entry generation differs from original SQL')
    frame_id=guard['request_frame_id']
    frozen=canonical(dict(request_binding=guard,actual_params=list(actual_params),context=context,
        record_kind='native_finance_commit_receipt_v1'))
    return _keep_prepared(state,frame_id,frozen)


def inspect_prepared_native_finance_request_envelope(binding, transaction_guard, actual_params, *,
        finance_connection, journal_capability):
    """Project ONE genuine pre-INSERT prepared context; no caller-supplied JSON."""
    state = _binding(binding)
    if state['connection'] is not finance_connection or state['capability'] is not journal_capability:
        raise ValueError('prepared highlevel binding belongs to another journal')
    guard = _origin('inspect_native_finance_preinsert_request_frame')(transaction_guard,
        connection=finance_connection, journal_capability=journal_capability).to_native()
    if type(actual_params) is not tuple or len(actual_params) != 37:
        raise ValueError('exact original SQL tuple required')
    frame_id = guard['request_frame_id']
    with _LOCK:
        raw = state['prepared'].get(frame_id)
    if raw is None:
        raise ValueError('original highlevel request was not prepared')
    prepared = json.loads(raw)
    if (set(prepared) != {'request_binding', 'actual_params', 'context', 'record_kind'}
            or prepared['record_kind'] != 'native_finance_commit_receipt_v1'
            or canonical(prepared['request_binding']) != canonical(guard)
            or canonical(prepared['actual_params']) != canonical(actual_params)
            or canonical(prepared['context']) != state['context_bytes']
            or guard['actual_params_sha256'] != digest(actual_params)):
        raise ValueError('frozen original highlevel request changed')
    registration = json.loads(state['registration_bytes'])
    if any(guard[key] != registration[key] for key in
            ('generation_id', 'registration_ref', 'registry_namespace_sha256')):
        raise ValueError('prepared request generation changed')
    from trading.native_finance_journal import _validate_highlevel_envelope
    envelope = dict(kind='native_finance_highlevel_request_envelope_v1', schema_version=1,
        **{key:guard[key] for key in ('generation_id', 'registration_ref', 'registry_namespace_sha256')},
        sql_request_sha256=digest(dict(generation_id=guard['generation_id'], actual_params=actual_params)),
        actual_params_sha256=guard['actual_params_sha256'], request_frame_id=frame_id,
        frame_loaded_manifest_sha256=guard['frame_loaded_manifest_sha256'],
        origin_process_id=guard['process_id'], origin_thread_id=guard['thread_id'],
        context=prepared['context'], continuation_sha256=None, continuation_verified=False)
    encoded = canonical(envelope)
    _validate_highlevel_envelope(encoded)
    return _facts(envelope)


def _keep_prepared(state,frame_id,frozen):
    with _LOCK:
        if not state['active']:raise ValueError('native receipt binding is sealed')
        if frame_id in state['prepared']:
            if state['prepared'][frame_id]!=frozen:raise ValueError('native request frame conflict')
        else:
            if (len(state['prepared'])>=_MAX_RECORDS or state['prepared_bytes']+len(frozen)>_MAX_BYTES):
                raise ValueError('native finance prepared frame registry bounded')
            _charge_binding(state,1,len(frozen))
            state['prepared'][frame_id]=frozen
            state['prepared_bytes']+=len(frozen)
    # Only immutable inspected facts are retained: no guard, frame or cursor.
    return _facts(dict(state='prepared',request_frame_id=frame_id))


def prepare_native_owner_write_receipt(binding,owner_guard,actual_claim9,*,owner_journal_capability):
    state=_binding(binding)
    guard=_owner_origin('inspect_native_owner_preinsert_claim_frame')(owner_guard,
        connection=state['connection'],owner_journal_capability=owner_journal_capability).to_native()
    if type(actual_claim9) is not tuple or len(actual_claim9)!=9:
        raise ValueError('exact original nine claim SQL operands required')
    if (guard['generation_id']!=json.loads(state['registration_bytes'])['generation_id']
            or canonical(guard['actual_claim_params'])!=canonical(actual_claim9)
            or guard['actual_claim_params_sha256']!=digest(actual_claim9)):
        raise ValueError('original owner guard and actual claim SQL differ')
    from trading.native_owner_write_receipt_contract import _claim_params
    entry_id=_claim_params(list(actual_claim9))
    context=json.loads(state['context_bytes'])
    if context['generation'] is not None and context['generation']!=entry_id:
        raise ValueError('declared entry generation differs from actual native claim')
    frozen=canonical(dict(request_binding=guard,actual_params=list(actual_claim9),context=context,
        record_kind='native_owner_write_receipt_v1'))
    return _keep_prepared(state,guard['request_frame_id'],frozen)


def enqueue_native_finance_observation(binding,opaque_observation):
    state=_binding(binding)
    observed=_origin('inspect_native_finance_commit_observation')(opaque_observation).to_native()
    return _enqueue_observation(state,observed,'native_finance_commit_receipt_v1')


def enqueue_native_owner_write_observation(binding,opaque_observation):
    state=_binding(binding)
    observed=_owner_origin('inspect_native_owner_write_observation')(opaque_observation).to_native()
    return _enqueue_observation(state,observed,'native_owner_write_receipt_v1')


def _enqueue_observation(state,observed,record_kind):
    frame_id=observed['request_frame_id']
    with _LOCK:
        if not state['active']:raise ValueError('native receipt binding is sealed')
        prepared_bytes=state['prepared'].get(frame_id)
        if prepared_bytes is None:raise ValueError('native finance observation has no genuine prepared frame')
        prepared=json.loads(prepared_bytes)
        owner=record_kind=='native_owner_write_receipt_v1'
        params_key='actual_claim_params' if owner else 'actual_params'
        manifest_key='frame_manifest_sha256' if owner else 'frame_loaded_manifest_sha256'
        if (prepared['record_kind']!=record_kind
                or canonical(observed[params_key])!=canonical(prepared['actual_params'])
                or canonical(_registration(observed['generation_registration']))!=state['registration_bytes']
                or observed['frame_manifest_sha256']!=prepared['request_binding'][manifest_key]
                or (owner and observed['caller_manifest_sha256']!=prepared['request_binding']['caller_manifest_sha256'])):
            raise ValueError('native observation differs from original prepared request')
        if frame_id in state['emitted']:return _facts(state['emitted'][frame_id])
        credential = 'scope_version' in prepared['context']['scope']
        persisted_kind = record_kind.removesuffix('_v1') + '_v2' if credential else record_kind
        record=dict(schema_version=4 if credential else 3,kind=persisted_kind,record_id=uuid4().hex,
            **prepared['context'],request_binding=prepared['request_binding'],observation=observed,
            observation_sha256=digest(observed),verification_flags=dict(_FLAGS))
        if owner:
            from trading.native_owner_write_receipt_contract import validate_native_owner_write_receipt_record
            validate_native_owner_write_receipt_record(record)
        else:
            from trading.native_finance_receipt_contract import validate_native_finance_receipt_record
            validate_native_finance_receipt_record(record)
        return _admit_record(state,record,frame_id)


def enqueue_original_spot_observation(binding,opaque_observation):
    """Persist only issued original SPOT/TREND caller observations."""
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_spot_runtime_capture','inspect_original_spot_observation')


def enqueue_original_spot_state_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_spot_state_capture','inspect_original_spot_state_observation')


def enqueue_original_spot_entry_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_spot_entry_capture','inspect_original_spot_entry_observation')


def enqueue_original_spot_recovery_read_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_spot_recovery_read_capture','inspect_original_spot_recovery_read_observation')


def enqueue_original_futrend_admin_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_futrend_admin_capture','inspect_original_futrend_admin_observation',
        contract='trading.original_futrend_admin_receipt_contract',domain='futrend_admin')


def enqueue_original_futrend_entry_fetch_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_futrend_entry_fetch_capture','inspect_original_futrend_entry_fetch_observation',
        contract='trading.original_futrend_entry_fetch_receipt_contract',domain='futrend_entry_fetch')


def enqueue_original_futures_observation(binding,opaque_observation,*,deadline_monotonic=None):
    from trading.native_training_qualification import (
        _ORIGINAL_QUOTE_SOURCE_DEADLINE, original_quote_source_deadline,
    )
    with original_quote_source_deadline(deadline_monotonic):
        return _enqueue_spot_observation(binding,opaque_observation,
            'trading.original_futures_runtime_capture','inspect_original_futures_observation',
            contract='trading.original_futures_receipt_contract',domain='futures',
            deadline_monotonic=_ORIGINAL_QUOTE_SOURCE_DEADLINE.get())


def enqueue_original_futures_state_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_futures_state_capture','inspect_original_futures_state_observation',
        contract='trading.original_futures_receipt_contract',domain='futures')


def enqueue_original_cross_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_cross_runtime_capture','inspect_original_cross_observation',
        contract='trading.original_cross_receipt_contract',domain='cross')


def enqueue_original_cross_state_observation(binding,opaque_observation):
    return _enqueue_spot_observation(binding,opaque_observation,
        'trading.original_cross_state_capture','inspect_original_cross_state_observation',
        contract='trading.original_cross_receipt_contract',domain='cross')


def enqueue_original_cross_slot_commit(binding, opaque_observation, basket_observation):
    return _enqueue_original_cross_basket_cas(binding, opaque_observation, basket_observation, phase='finish')


def enqueue_original_cross_recovery_claim(binding, opaque_observation, basket_observation):
    return _enqueue_original_cross_basket_cas(binding, opaque_observation, basket_observation, phase='claim')


def _enqueue_original_cross_basket_cas(binding, opaque_observation, basket_observation, *, phase):
    from trading.native_training_qualification import _origin
    inspect, _ = _origin('trading.original_cross_runtime_capture', 'inspect_original_cross_observation')
    basket = inspect(basket_observation).to_native()
    return _enqueue_spot_observation(binding, opaque_observation,
        'trading.native_cross_risk_param_capture', 'inspect_native_cross_risk_param_observation',
        contract='trading.original_cross_receipt_contract', domain='cross', slot_basket=basket, cas_phase=phase)


def _enqueue_spot_observation(binding,opaque_observation,module,inspector,*,
        contract='trading.original_spot_receipt_contract',domain='spot',slot_basket=None,cas_phase=None,
        deadline_monotonic=None):
    if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
        raise TimeoutError('original receipt admission deadline expired')
    options = {} if deadline_monotonic is None else {'deadline_monotonic': deadline_monotonic}
    state=_binding(binding,**options)
    from trading.native_training_qualification import _origin as original
    inspect,inspect_binding=original(module,inspector)
    if domain in ('futrend_admin','futrend_entry_fetch'):
        converter_name=('inspect_original_futrend_admin_facts' if domain=='futrend_admin'
            else 'inspect_original_futrend_entry_fetch_facts')
        # FUTREND facts are opaque issued objects; bind the actual converter
        # before consuming it. Other domains retain their original route.
        import sys
        from types import ModuleType
        matcher,_=original('trading.loaded_code_identity','FrozenFunction.matches')
        codec=sys.modules.get('trading.loaded_code_identity')
        if type(codec) is not ModuleType:raise ValueError('original FUTREND matcher module required')
        ns=vars(codec);klass=ns.get('FrozenFunction');code=matcher.__code__;glob=matcher.__globals__
        if (type(klass) is not type or vars(klass).get('matches') is not matcher or glob is not ns
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
            raise ValueError('original FUTREND matcher required')
        def checked(binding,target):
            if (sys.modules.get('trading.loaded_code_identity') is not codec or vars(codec) is not ns
                    or ns.get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
                    or matcher.__code__ is not code or matcher.__globals__ is not glob
                    or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                    or matcher.__closure__ is not None or type(binding) is not klass):
                raise ValueError('held FUTREND matcher changed')
            return matcher(binding,target)
        checked_code=checked.__code__;checked_globals=checked.__globals__
        checked_cells=tuple(c.cell_contents for c in checked.__closure__)
        source=sys.modules.get(module)
        convert,convert_binding=original(module,converter_name)
        if (checked.__code__ is not checked_code or checked.__globals__ is not checked_globals
                or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
                or checked.__closure__ is None or len(checked.__closure__)!=len(checked_cells)
                or any(c.cell_contents is not v for c,v in zip(checked.__closure__,checked_cells,strict=True))):
            raise ValueError('held FUTREND facts matcher changed before inspection')
        if (type(source) is not ModuleType or vars(source).get(inspector) is not inspect
                or vars(source).get(converter_name) is not convert
                or not checked(inspect_binding,inspect) or not checked(convert_binding,convert)):
            raise ValueError('original FUTREND facts producer changed')
        facts=inspect(opaque_observation)
        if (checked.__code__ is not checked_code or checked.__globals__ is not checked_globals
                or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
                or checked.__closure__ is None or len(checked.__closure__)!=len(checked_cells)
                or any(c.cell_contents is not v for c,v in zip(checked.__closure__,checked_cells,strict=True))):
            raise ValueError('held FUTREND facts matcher changed before conversion')
        if (sys.modules.get(module) is not source or vars(source).get(converter_name) is not convert
                or not checked(convert_binding,convert)):
            raise ValueError('original FUTREND facts converter changed before call')
        observed=convert(facts)
        if (checked.__code__ is not checked_code or checked.__globals__ is not checked_globals
                or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
                or checked.__closure__ is None or len(checked.__closure__)!=len(checked_cells)
                or any(c.cell_contents is not v for c,v in zip(checked.__closure__,checked_cells,strict=True))):
            raise ValueError('held FUTREND facts matcher changed after conversion')
        if (sys.modules.get(module) is not source or vars(source).get(inspector) is not inspect or not checked(inspect_binding,inspect)
                or vars(source).get(converter_name) is not convert
                or not checked(convert_binding,convert)):
            raise ValueError('original FUTREND facts producer changed after call')
    else:
        observed=inspect(opaque_observation).to_native()
    with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
        if not acquired:
            raise TimeoutError('original receipt ledger admission deadline expired')
        if not state['active']:raise ValueError('native receipt binding is sealed')
        context=json.loads(state['context_bytes'])
        if (canonical(observed['scope'])!=canonical(context['scope'])
                or context['generation'] is not None and context['generation']!=observed['entry_id']):
            raise ValueError('original spot observation differs from its registered context')
        if observed['kind'] == 'native_cross_risk_cas_commit_observation_v1':
            if slot_basket is None or observed['phase'] != cas_phase:
                raise ValueError('original CROSS basket and CAS phase required')
            basket = slot_basket
            prior_basket = state['emitted'].get('cross:'+basket['observation_id'])
            risk = json.loads(observed['actual_cas_params'][0])
            slot = risk['risk']['pending']['slot'] if cas_phase == 'claim' else risk['slot']
            if (basket['kind'] != 'original_cross_basket_observation_v1'
                    or basket['phase'] != 'apply_completed'
                    or basket['basket_operation_id'] != observed['apply_operation_id']
                    or basket['target_payload_sha256'] != observed['target_payload_sha256']
                    or basket['slot'] != slot
                    or canonical(_registration(observed['generation_registration'])) != state['registration_bytes']
                    or prior_basket is None or prior_basket['accepted'] is not True
                    or prior_basket['observation_sha256'] != digest(basket)):
                raise ValueError('original CROSS CAS differs from the admitted basket')
        key=domain+':'+observed['observation_id']
        fingerprint=digest(observed)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise TimeoutError('original receipt admission deadline expired')
        prior=state['emitted'].get(key)
        if prior is not None:
            if prior['observation_sha256']!=fingerprint:
                raise ValueError('original spot observation identity conflict')
            result = _facts(prior)
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original receipt admission deadline expired')
            return result
        from importlib import import_module
        contract_module=import_module(contract)
        OBSERVATION_SPECS=contract_module.OBSERVATION_SPECS
        kinds=[kind for kind,(source,check,_,observation_kind) in OBSERVATION_SPECS.items()
            if source==module and check==inspector and observation_kind==observed['kind']]
        if cas_phase is not None:
            kinds = [kind for kind in kinds if contract_module.CROSS_CAS_RECEIPT_PHASES.get(kind) == cas_phase]
        if len(kinds)!=1:raise ValueError('exact original spot observation domain required')
        kind=kinds[0]
        record=dict(schema_version=4 if 'scope_version' in context['scope'] else 3,kind=kind,record_id=uuid4().hex,**context,
            observation=observed,observation_sha256=fingerprint,verification_flags=dict(_FLAGS))
        validator=getattr(contract_module,'validate_original_'+domain+'_receipt')
        validator(record)
        return _admit_record(state,record,key,observation_sha256=fingerprint,
                             deadline_monotonic=deadline_monotonic)


def _admit_record(state,record,frame_id,*,deadline_monotonic=None,**extra):
    # Caller holds _LOCK across admission and ledger publication.
    with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
        if not acquired:
            raise TimeoutError('original receipt ledger admission deadline expired')
        if not state['active']:raise ValueError('native receipt binding is sealed')
        if len(state['emitted'])>=_MAX_RECORDS or state['emitted_bytes']+1024>_MAX_BYTES:
            raise ValueError('native source emission ledger capacity exhausted')
        raw=canonical(record)
        if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
            raise TimeoutError('original receipt admission deadline expired')
        # The cumulative backend budget is never refunded by releasing a
        # producer. It covers source ledgers and retained opaque deliveries.
        _charge_binding(state,2,len(raw)+1024)
        result=dict(record_id=record['record_id'],request_frame_id=frame_id,accepted=False,
            record_sha256=hashlib.sha256(raw).hexdigest(),reason_code=None,**extra)
        if (len(state['accepted'])>=_MAX_RECORDS or state['accepted_bytes']+len(raw)>_MAX_BYTES):
            result['reason_code']='native_source_ledger_capacity'
        else:
            from trading.native_training_qualification import _origin as original, original_quote_source_deadline
            submit=getattr(state['queue'],'submit')
            with original_quote_source_deadline(deadline_monotonic):
                native,_=original('trading.original_persistence_receipts','ReceiptQueue.submit')
            if getattr(submit,'__func__',None) is not native or getattr(submit,'__self__',None) is not state['queue']:
                raise ValueError('original receipt queue admission was replaced')
            # The worker takes this same lock before using the admission ledger;
            # a fast consumer cannot race submit's actual boolean return.
            options={} if deadline_monotonic is None else {'deadline_monotonic':deadline_monotonic}
            accepted=submit(record,**options)
            if accepted is True:
                state['accepted'][record['record_id']]=dict(raw=raw,backend=None)
                state['accepted_bytes']+=len(raw)
                result['accepted']=True
            else:result['reason_code']='receipt_queue_rejected'
        state['emitted'][frame_id]=result
        state['emitted_bytes']+=len(canonical(result))
        return _facts(result)


def _charge_binding(state,records,size):
    reference=state['backend_ref']
    if reference is not None:
        backend=reference()
        if backend is None or backend._closed:
            raise ValueError('native receipt backend is no longer available')
        backend._charge(records,size)


def _namespace(path):
    root, identity, directories = owners._plain_path_chain(path, directory=True)
    chain = [(str(part), str(pair[0]), str(pair[1])) for part, pair in directories]
    return root, identity, digest(chain)


class _ReceiptCursor(owners._OwnedCursor):
    def fetchmany(self,size=1):
        if type(size) is not int or not 1<=size<=64:
            raise ValueError('bounded native receipt cursor fetch size required')
        return self._fetch(lambda:self.cursor.fetchmany(size))


class _ReceiptConnection(owners._TrackedConnection):
    def __init__(self,connection,owner,backend):
        super().__init__(connection,owner);self.backend=backend
    def execute(self,statement,parameters=()):
        original=owners._sql(self.connection,self.backend._deadline,statement,parameters)
        cursor=_ReceiptCursor(original.cursor,original.owner)
        cursor._rowcount=original._rowcount
        return cursor

    def commit(self):
        activity=self.backend._append_active
        caller=sys._getframe(1)
        from core.original_receipt_store import ReceiptStore
        observed=(activity is not None and ReceiptStore.append is activity['function']
            and caller.f_code is activity['function'].__code__
            and caller.f_globals is activity['function'].__globals__
            and caller.f_locals.get('self') is self.backend._store
            and caller.f_locals.get('conn') is self
            and caller.f_locals.get('raw') is activity['raw'])
        tracked = owners._TrackedConnection(self.connection, self.owner)
        commit = owners._TrackedConnection.__getattr__(self, 'commit')
        if not observed:
            apply_remaining_busy_timeout(tracked, self.backend._deadline)
            return commit()
        start = time.monotonic_ns()
        before = _native_sample()
        # A COMMIT that actually succeeded must retain its observation even
        # if the remaining budget expires before the next SQL operation.
        result = retry_sqlite_busy_before_deadline(
            tracked, self.backend._deadline, commit, in_transaction=True, check_completion_deadline=False,
        )
        returned=time.monotonic_ns()
        if result is not None or self.connection.in_transaction:
            raise ValueError('native receipt commit return is unconfirmed')
        if ReceiptStore.append is not activity['function']:
            raise ValueError('original receipt append target changed during commit')
        ordinal=len(activity['commits'])+1
        kind=('native_receipt_fact_commit_return_v1' if ordinal==1
            else 'native_receipt_witness_commit_return_v1')
        span=_completed_span(kind,start,before,returned,activity['manifest_sha256'])
        activity['commits'].append(span)
        return result


class NativeFinanceReceiptBackend:
    """ReceiptWriter backend: one new worker-owned receipt connection only."""
    def __init__(self,connection_factory,*,binding,fixture_root,workspace):
        if not callable(connection_factory):raise ValueError('explicit receipt connection factory required')
        state=_binding(binding)
        self._fixture,self._fixture_identity,self._namespace_sha=_namespace(fixture_root)
        self._workspace,self._workspace_identity,self._workspace_namespace_sha=_namespace(workspace)
        if (self._workspace!=Path(__file__).resolve().parents[1]
                or self._fixture.is_relative_to(self._workspace) or self._workspace.is_relative_to(self._fixture)):
            raise ValueError('explicit isolated DEV receipt fixture namespace required')
        from trading.native_finance_journal import _main_database
        self._finance_path,self._finance_identity=_main_database(state['connection'])
        self._finance_object_id=id(state['connection'])
        self._binding=binding;self._factory=connection_factory
        self._pid=os.getpid();self._constructor_thread=threading.get_ident();self._worker_thread=None
        self._connection=None;self._owner=None;self._store=None;self._path=None;self._identity=None
        self._deadline=0.;self._closed=False;self._deliveries={};self._id=uuid4().hex
        self._append_active=None
        self._read_condition=threading.Condition(threading.RLock())
        self._read_busy=False;self._read_lease=None
        self._bindings={}
        self._budget_records=0;self._budget_bytes=0
        self._source_connection=state['connection'];self._source_capability=state['capability']
        self._source_queue=state['queue'];self._registration_bytes=state['registration_bytes']
        self._scope_bytes=canonical(dict(state['context'].scope))
        self.register_binding(binding)

    def _charge(self,records,size):
        # Callers hold _LOCK. Conservative cumulative charging bounds even
        # retired producer ledgers retained by their original session objects.
        if (self._budget_records+records>_MAX_BACKEND_RECORDS
                or self._budget_bytes+size>_MAX_BACKEND_BYTES):
            raise ValueError('native receipt backend lifetime evidence budget exhausted')
        self._budget_records+=records;self._budget_bytes+=size

    def _issuer(self):
        if self._pid!=os.getpid() or self._constructor_thread!=threading.get_ident():
            raise ValueError('native receipt registration belongs to its original issuer thread')
        if self._closed:
            raise ValueError('native receipt backend is closed')
        self._namespace_current()

    def register_binding(self,binding,*,deadline_monotonic=None):
        """Admit another genuine producer; sharing a queue grants no admission.

        Only the financial connection's issuer may register, between original
        transactions. The worker consumes frozen admissions, never that handle.
        """
        self._issuer()
        if deadline_monotonic is None:
            state = _binding(binding)
        else:
            from trading.native_training_qualification import original_quote_source_deadline

            with original_quote_source_deadline(deadline_monotonic):
                state = _binding(binding, deadline_monotonic=deadline_monotonic)
        if state['connection'].in_transaction:
            raise ValueError('native receipt registration must precede the original transaction')
        if (state['connection'] is not self._source_connection
                or state['capability'] is not self._source_capability
                or state['queue'] is not self._source_queue
                or state['registration_bytes']!=self._registration_bytes
                or canonical(dict(state['context'].scope))!=self._scope_bytes):
            raise ValueError('native receipt binding differs from the exact registered source')
        with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
            if not acquired:
                raise TimeoutError('original receipt registration deadline expired')
            if self._closed:raise ValueError('native receipt backend is closed')
            if not state['active']:raise ValueError('native receipt binding is sealed')
            if binding in self._bindings:return True
            if len(self._bindings)>=128:
                raise ValueError('native receipt backend binding registry bounded')
            if state['backend_ref'] is not None:
                raise ValueError('native receipt binding already belongs to a backend')
            records = 1 + len(state['prepared']) + len(state['accepted']) + len(state['emitted'])
            size = (len(state['context_bytes']) + state['prepared_bytes'] + state['accepted_bytes']
                    + sum(len(canonical(value)) for value in state['emitted'].values()))
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original receipt registration deadline expired')
            self._charge(records, size)
            self._bindings[binding]=state
            state['backend_ref']=ref(self)
        return True

    def seal_binding(self,binding,*,deadline_monotonic=None):
        """Stop new source admissions; the worker may finish already queued data."""
        self._issuer()
        if deadline_monotonic is not None:
            # The issuer alone can admit new records. Fence admission even if the
            # worker owns the backend lock and final sealing must be retried.
            state=self._bindings.get(binding)
            if state is None:raise ValueError('native receipt binding was not registered here')
            if state['connection'].in_transaction:
                raise ValueError('native receipt sealing needs an idle original connection')
            state['admission_closed']=True
        with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
            if not acquired:raise TimeoutError('original receipt seal deadline expired')
            if self._closed:raise ValueError('native receipt backend is closed')
            state=self._bindings.get(binding)
            if state is None:raise ValueError('native receipt binding was not registered here')
            if state['active']:
                if state['admission_closed']:
                    from trading.native_training_qualification import original_quote_source_deadline

                    with original_quote_source_deadline(deadline_monotonic):
                        _binding(binding, for_seal=True, deadline_monotonic=deadline_monotonic)
                else:
                    _binding(binding)
            if state['connection'].in_transaction:
                raise ValueError('native receipt sealing needs an idle original connection')
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original receipt seal deadline expired')
            state['active']=False
        return True

    def binding_status(self,binding,*,deadline_monotonic=None):
        """Bounded issuer metadata; not a persistence or authority grant."""
        self._issuer()
        with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
            if not acquired:raise TimeoutError('original receipt binding status deadline expired')
            if self._closed:raise ValueError('native receipt backend is closed')
            state=self._bindings.get(binding)
            if state is None:raise ValueError('native receipt binding was not registered here')
            _binding(binding,actor=False)
            pending=sum(record_id not in self._deliveries for record_id in state['accepted'])
            return _facts(dict(sealed=not state['active'],accepted=len(state['accepted']),pending=pending))

    def release_binding(self,binding,*,deadline_monotonic=None):
        """Release a sealed producer, retaining original deliveries unchanged.

        Unacknowledged prepared frames may be abandoned; an accepted but not
        delivered record must remain registered for its actual worker outcome.
        """
        self._issuer()
        with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
            if not acquired:raise TimeoutError('original receipt binding release deadline expired')
            if self._closed:raise ValueError('native receipt backend is closed')
            state=self._bindings.get(binding)
            if state is None:raise ValueError('native receipt binding was not registered here')
            _binding(binding,actor=False)
            if state['active']:
                raise ValueError('native receipt binding must be sealed before release')
            if state['connection'].in_transaction:
                raise ValueError('native receipt release needs an idle original connection')
            if any(record_id not in self._deliveries for record_id in state['accepted']):
                raise ValueError('native receipt delivery is still pending')
            if deadline_monotonic is not None and time.monotonic() >= deadline_monotonic:
                raise TimeoutError('original receipt binding release deadline expired')
            del self._bindings[binding]
            _BINDINGS.pop(binding,None)
        return True

    def _namespace_current(self):
        if (_namespace(self._fixture)!=(self._fixture,self._fixture_identity,self._namespace_sha)
                or _namespace(self._workspace)!=(self._workspace,self._workspace_identity,self._workspace_namespace_sha)):
            raise ValueError('native receipt parent namespace changed')

    def abandon_unstarted(self):
        """Constructor recovery; no worker or storage handle may have existed."""
        self._issuer()
        with _LOCK:
            if (self._worker_thread is not None or self._connection is not None
                    or any(state['prepared'] or state['accepted'] or state['emitted']
                           for state in self._bindings.values())):
                raise ValueError('native receipt backend has already acquired work')
            self._closed=True
            self._seal_all()
        return True

    def _worker(self):
        if self._pid!=os.getpid() or self._worker_thread!=threading.get_ident():
            raise ValueError('native receipt backend belongs to its worker process/thread')
        self._namespace_current()

    def initialize(self):
        from sqlite_safety import harden_sqlite_connection

        if self._worker_thread is not None or self._closed:raise ValueError('receipt backend already initialized or closed')
        if self._pid!=os.getpid() or self._constructor_thread==threading.get_ident():
            raise ValueError('receipt storage must initialize on its separate worker')
        self._worker_thread=threading.get_ident();self._namespace_current();self._deadline=time.monotonic()+5
        connection=self._factory()
        if not isinstance(connection,sqlite3.Connection) or id(connection)==self._finance_object_id:
            raise ValueError('new separate worker-owned receipt connection required')
        self._connection=connection
        if connection.in_transaction or id(connection) in owners._OWNERS:
            # Not ours to rollback or close. Retain the rejected handle and
            # report unconfirmed cleanup rather than destroy a foreign txn.
            raise ValueError('receipt factory returned an already owned transaction/connection')
        self._owner=owners._new_owner(connection)
        harden_sqlite_connection(connection, close_on_failure=False)
        path,identity=owners._database(connection)
        if (not path.is_relative_to(self._fixture) or path==self._finance_path or identity==self._finance_identity):
            raise ValueError('receipt file must be separate from the financial database')
        self._path,self._identity=path,identity
        self._owner['transaction_owned']=True
        from core.original_receipt_store import ReceiptStore
        self._store=ReceiptStore(_ReceiptConnection(connection,self._owner,self))
        return True

    def _receipt_identity(self):
        self._namespace_current()
        if owners._plain_path(self._path,directory=False)!=(self._path,self._identity):
            raise ValueError('native receipt file identity changed')
        from trading.native_finance_journal import _identity
        identity=_identity(self._path,directory=False)
        if (identity['volume_id'],identity['file_id'])!=(str(self._identity[0]),str(self._identity[1])):
            raise ValueError('native receipt identity changed during observation')
        return identity

    def append(self,raw,*,_writer=None):
        from trading.native_training_qualification import _origin
        if _writer is not None:
            from core.original_receipt_store import ReceiptWriter
            caller=sys._getframe(1)
            caller_locals=caller.f_locals
            target=vars(ReceiptWriter)['_run']
            if (type(self) is not NativeFinanceReceiptBackend or type(_writer) is not ReceiptWriter
                    or caller.f_code is not target.__code__ or caller.f_globals is not target.__globals__
                    or caller_locals.get('self') is not _writer or caller_locals.get('store') is not self
                    or caller_locals.get('raw') is not raw or _writer.backend is not self
                    or _writer.queue is not self._source_queue or _writer._thread is not threading.current_thread()):
                raise ValueError('actual original native receipt writer and source queue required')
            del caller,caller_locals
        method_names=('_begin_read_mutation','_end_read_mutation');compiled={}
        heads={name:_origin(__name__,'NativeFinanceReceiptBackend.'+name,compiled=compiled)for name in method_names}
        for name,(function,binding)in heads.items():
            bound=getattr(self,name)
            if getattr(bound,'__self__',None)is not self or getattr(bound,'__func__',None)is not function:
                raise ValueError('original native read-mutation group alias changed')
        begin=heads['_begin_read_mutation'][0];end=heads['_end_read_mutation'][0]
        begin(self);own_primary=None
        try:
            self._worker()
            if self._closed or self._store is None or type(raw) is not bytes:
                raise ValueError('native receipt backend is not ready')
            self._deadline=time.monotonic()+5
            self._receipt_identity()
            record=json.loads(raw);record_id=record.get('record_id')
            with _LOCK:
                admissions=[state['accepted'][record_id] for binding in self._bindings
                    if record_id in (state:=_binding(binding,actor=False))['accepted']]
                if len(admissions)!=1:
                    raise ValueError('receipt bytes have no unique explicitly registered native producer')
                accepted=admissions[0]
                if accepted['raw']!=raw or accepted['backend'] not in (None,self._id):
                    raise ValueError('receipt bytes were not natively admitted to this exact source queue')
                accepted['backend']=self._id
            from trading.native_training_qualification import _origin as original
            from core.original_receipt_store import ReceiptStore
            function,manifest=original('core.original_receipt_store','ReceiptStore.append')
            if type(self._store) is not ReceiptStore or ReceiptStore.append is not function or self._append_active is not None:
                raise ValueError('one exact original receipt append target required')
            activity=dict(function=function,manifest_sha256=manifest.sha256,raw=raw,commits=[])
            self._append_active=activity
            try:
                outcome=self._store.append(raw)
            finally:
                self._append_active=None
            if outcome not in ('inserted','existing','recovery_read'):
                raise ValueError('original receipt append outcome unavailable')
            from core.original_receipt_store import _FACTS,_WITNESSES,_validate_witness
            read_function,read_manifest=original('trading.native_finance_receipt_producer','NativeFinanceReceiptBackend.append')
            if type(self).append is not read_function:
                raise ValueError('original native receipt readback target changed')
            read_start=time.monotonic_ns();read_before=_native_sample()
            row=owners._sql(self._connection,self._deadline,
                f'SELECT CASE WHEN length(f.payload)<=? THEN f.payload END,f.payload_sha256,CASE WHEN length(w.payload)<=? THEN w.payload END,w.payload_sha256 FROM main.{_FACTS} f JOIN main.{_WITNESSES} w USING(record_id) WHERE f.record_id=?',
                (MAX_FACT_BYTES,MAX_FACT_BYTES,record_id)).fetchone()
            if row is None or row[0]!=raw or row[2] is None or row[1]!=hashlib.sha256(raw).hexdigest():
                raise ValueError('native receipt fact/witness readback unavailable')
            witness=_validate_witness(row[2],row[3],record_id,row[1])
            identity=self._receipt_identity()
            read_returned=time.monotonic_ns()
            readback=_completed_span('native_receipt_delivery_readback_v1',read_start,read_before,
                read_returned,read_manifest.sha256)
            commits=activity['commits']
            first_fact=(outcome=='inserted' and len(commits)==2)
            first_witness=(len(commits)==2 and witness['writer_id']==self._store.writer_id)
            persistence=dict(append_outcome=outcome,first_fact_commit_verified=first_fact,
                first_witness_commit_verified=first_witness,
                fact_commit_observation=commits[0] if first_fact else None,
                witness_commit_observation=commits[1] if first_witness else None,
                readback_observation=readback)
            facts=dict(schema_version=1,kind='native_finance_receipt_delivery_v1',record_id=record_id,
                record_sha256=row[1],source_record=record,receipt_file_identity=identity,witness=witness,
                witness_sha256=row[3],process_id=self._pid,worker_thread_id=self._worker_thread,
                readback_monotonic_ns=readback['monotonic_after_ns'],persistence_observation=persistence,
                verification_flags=dict(_FLAGS))
        except BaseException as own_error:
            own_primary=own_error
            raise
        finally:
            try:
                end(self)
                post_compiled={}
                for name,(function,binding)in heads.items():
                    current,current_binding=_origin(__name__,'NativeFinanceReceiptBackend.'+name,compiled=post_compiled)
                    bound=getattr(self,name)
                    if(current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256
                            or getattr(bound,'__self__',None)is not self or getattr(bound,'__func__',None)is not function):
                        raise ValueError('original native read-mutation group changed')
            except BaseException as cleanup:
                if own_primary is None:raise
                BaseException.add_note(own_primary,'Native receipt mutation cleanup: '+type(cleanup).__name__)
        delivery_deadline = self._deadline if _writer is not None else None
        with receipt_admission_lock(_LOCK, delivery_deadline) as acquired:
            if not acquired:
                raise TimeoutError('native receipt completion deadline elapsed')
            prior=self._deliveries.get(record_id)
            if prior is not None:
                old=json.loads(_DELIVERIES[prior]['raw'])
                if old['record_sha256']!=row[1] or old['witness_sha256']!=row[3] or old['receipt_file_identity']!=identity:
                    raise ValueError('native first delivery identity conflict')
                if _writer is None:
                    return 'existing'
                delivery=None
                publication=None
            else:
                frozen_delivery=canonical(facts)
                if _writer is None:
                    self._charge(1,len(frozen_delivery))
                delivery=NativeFinanceReceiptDelivery(_SEAL)
                publication=dict(pid=self._pid,raw=frozen_delivery,path=self._path,identity=self._identity,
                    fixture=self._fixture,fixture_identity=self._fixture_identity,namespace_sha=self._namespace_sha)
                if _writer is None:
                    _DELIVERIES[delivery]=publication
                    self._deliveries[record_id]=delivery
                    return 'stored'
            # The writer never acquires the native lock while holding its lock.
            # Readers of either side see only a fully confirmed completion.
            with receipt_admission_lock(_writer._lock, delivery_deadline) as acquired_writer:
                if not acquired_writer:
                    raise TimeoutError('native receipt completion deadline elapsed')
                previous_stored=_writer._stored
                previous_records=self._budget_records
                previous_bytes=self._budget_bytes
                try:
                    if delivery is not None:
                        self._charge(1,len(publication['raw']))
                        _DELIVERIES[delivery]=publication
                        self._deliveries[record_id]=delivery
                    _writer._stored=previous_stored+1
                    if time.monotonic()>=self._deadline:
                        raise TimeoutError('native receipt completion deadline elapsed')
                except BaseException:
                    # Both SQLite commits survive. Only this attempt's tentative
                    # delivery, quota and count can be rolled back here.
                    if delivery is not None:
                        if self._deliveries.get(record_id) is delivery:
                            del self._deliveries[record_id]
                        _DELIVERIES.pop(delivery,None)
                        self._budget_records=previous_records
                        self._budget_bytes=previous_bytes
                    _writer._stored=previous_stored
                    raise
        return 'existing' if prior is not None else 'stored'

    def delivery_for(self,record_id,*,deadline_monotonic=None):
        if self._pid!=os.getpid():raise ValueError('native receipt backend belongs to another process')
        with receipt_admission_lock(_LOCK, deadline_monotonic) as acquired:
            if not acquired:
                raise TimeoutError('native receipt delivery readback deadline expired')
            return self._deliveries.get(record_id)

    def _seal_all(self):
        with _LOCK:
            for binding,state in self._bindings.items():
                state['active']=False
                _BINDINGS.pop(binding,None)
            self._bindings.clear()

    def close(self):
        # Closing our already-owned handle must survive namespace replacement.
        # It performs no new path-based acquisition or namespace mutation.
        from trading.native_training_qualification import _origin
        method_names=('_begin_read_mutation','_end_read_mutation');compiled={}
        heads={name:_origin(__name__,'NativeFinanceReceiptBackend.'+name,compiled=compiled)for name in method_names}
        for name,(function,binding)in heads.items():
            bound=getattr(self,name)
            if getattr(bound,'__self__',None)is not self or getattr(bound,'__func__',None)is not function:
                raise ValueError('original native read-mutation group alias changed')
        begin=heads['_begin_read_mutation'][0];end=heads['_end_read_mutation'][0]
        begin(self);own_primary=None
        try:
            if self._pid!=os.getpid() or self._worker_thread!=threading.get_ident():
                raise ValueError('native receipt close belongs to its worker process/thread')
            if self._closed:return True
            if self._connection is None:
                with _LOCK:self._closed=True;self._seal_all()
                return True
            if (self._owner is None or self._owner['connection'] is not self._connection
                    or self._owner['thread']!=threading.get_ident()
                    or owners._OWNERS.get(id(self._connection)) is not self._owner):
                raise ValueError('foreign receipt connection ownership remains unconfirmed')
            try:
                owners._cleanup_owned(self._connection,self._owner)
                if self._connection.close() is not None:raise ValueError('native receipt close unconfirmed')
            except BaseException:
                self._owner['retained']=True
                raise
            owners._OWNERS.pop(id(self._connection),None)
            with _LOCK:
                self._connection=self._owner=self._store=None;self._closed=True
                self._seal_all()
            return True
        except BaseException as own_error:
            own_primary=own_error
            raise
        finally:
            try:
                end(self)
                post_compiled={}
                for name,(function,binding)in heads.items():
                    current,current_binding=_origin(__name__,'NativeFinanceReceiptBackend.'+name,compiled=post_compiled)
                    bound=getattr(self,name)
                    if(current is not function or not binding.matches(current)or current_binding.sha256!=binding.sha256
                            or getattr(bound,'__self__',None)is not self or getattr(bound,'__func__',None)is not function):
                        raise ValueError('original native read-mutation group changed')
            except BaseException as cleanup:
                if own_primary is None:raise
                BaseException.add_note(own_primary,'Native receipt mutation cleanup: '+type(cleanup).__name__)

    def _begin_read_mutation(self):
        # Worker mutations and the issuer's already-committed read snapshots
        # serialize on this existing backend, never on the finance connection.
        if self._pid!=os.getpid()or self._worker_thread!=threading.get_ident():
            raise ValueError('original native receipt worker required')
        with self._read_condition:
            while self._read_lease is not None:
                remaining=self._read_lease[1]-time.monotonic()
                if remaining<=0:
                    self._read_lease=None;self._read_condition.notify_all();break
                self._read_condition.wait(min(remaining,.05))
            if self._read_busy:raise ValueError('nested native receipt mutation refused')
            self._read_busy=True

    def _end_read_mutation(self):
        with self._read_condition:
            self._read_busy=False;self._read_condition.notify_all()

    def acquire_committed_read_lease(self,record_ids,*,deadline):
        """Selected actual deliveries only; queued/accepted is not COMMIT."""
        self._issuer()
        if(type(record_ids)is not tuple or not 2<=len(record_ids)<=130
                or len(set(record_ids))!=len(record_ids)
                or any(type(i)is not str or len(i)!=32 or any(c not in '0123456789abcdef'for c in i)for i in record_ids)
                or type(deadline)not in(int,float)or not 0<deadline-time.monotonic()<=30.):
            raise ValueError('bounded selected native receipt handoff required')
        with self._read_condition:
            if self._read_lease is not None and self._read_lease[1]<=time.monotonic():self._read_lease=None
            if self._read_lease is not None:raise ValueError('nested native receipt read lease refused')
            while True:
                remaining=deadline-time.monotonic()
                if remaining<=0 or self._closed:return None
                with _LOCK:ready=all(i in self._deliveries for i in record_ids)
                if ready and not self._read_busy:
                    token=object();self._read_lease=(token,float(deadline),record_ids)
                    return token
                self._read_condition.wait(min(remaining,.05))

    def committed_read_lease_current(self,token):
        self._issuer()
        with self._read_condition:
            return (self._read_lease is not None and self._read_lease[0]is token
                and time.monotonic()<self._read_lease[1]and not self._read_busy)

    def release_committed_read_lease(self,token):
        if self._pid!=os.getpid()or self._constructor_thread!=threading.get_ident():
            raise ValueError('original native receipt issuer release required')
        with self._read_condition:
            if self._read_lease is not None and self._read_lease[0]is token:self._read_lease=None
            self._read_condition.notify_all()



def inspect_native_finance_receipt_delivery(delivery):
    lock = _LOCK
    with lock:
        registry = _DELIVERIES
        if type(delivery) is not NativeFinanceReceiptDelivery or delivery not in registry:
            raise ValueError('registered native receipt delivery required')
        state = registry[delivery]
        if type(state) is not dict:
            raise ValueError('registered native receipt delivery required')
        snapshot = state.copy()

    # Filesystem checks can block. Do not hold the producer's admission lock
    # while verifying the published delivery's path and namespace.
    if (snapshot['pid'] != os.getpid()
            or owners._plain_path(snapshot['path'], directory=False) != (snapshot['path'], snapshot['identity'])
            or _namespace(snapshot['fixture']) != (snapshot['fixture'], snapshot['fixture_identity'], snapshot['namespace_sha'])):
        raise ValueError('native receipt delivery namespace changed')

    with lock:
        if (_LOCK is not lock or _DELIVERIES is not registry or registry.get(delivery) is not state
                or len(state) != len(snapshot)
                or any(key not in state or state[key] is not value for key, value in snapshot.items())):
            raise ValueError('registered native receipt delivery changed during inspection')
        return NativeFinanceReceiptFacts(snapshot['raw'])
