"""Versioned historical R1 domain comparison DATA, no math/result/ACK grant.

Only named source_refs and work budget are projected out AFTER complete source
and R1 input validation. Historical request/result/context/budget are untouched.
"""
from copy import deepcopy

PROFILE='funding_allocation_v3_r1'
SEMANTIC_SOURCE_AST='51c3c164cb095e31555dfa2f15cecaed272c8a8aba161fccdb594b263b727bf0'
SCOPE='allocation_request_domain_v1'

# Exact immutable-r1 dependencies: all ten request fields remain except budget;
# each named source_refs is validated by _validate, then only emitted in input
# fingerprint/native_cash provenance (never read by _charged_allowed/flow/family).
PROVENANCE_PATHS=('identity.source_refs','payment.source_refs','deals[*].source_refs',
    'consumers[*].source_refs','allocation_basis.source_refs',
    'constraints.precedence[*].source_refs','constraints.charge_time.source_refs',
    'constraints.charged_quantities.source_refs','constraints.valuation.source_refs',
    'booked_prefix[*].source_refs')


def _owner():
    from trading import futrend_cash_allocation_plan_v3
    return futrend_cash_allocation_plan_v3


def _codec():
    from trading import futrend_cash_batch_plan
    return futrend_cash_batch_plan


def _flags():
    from trading.funding_allocation_v3_r1 import authority_flags
    return authority_flags()


def _domain_nodes(value):
    from trading.allocation_replay_basis_v1 import NodeWriter
    writer=NodeWriter();root=writer.encode(value)['ref']
    return root,writer.nodes


def _domain(request):
    """Literal closed projection; no numeric, ordering or policy normalization."""
    value=deepcopy(request);budget=value.pop('budget');provenance={}
    def remove(row,path):
        provenance[path]=row.pop('source_refs')
    remove(value['identity'],'identity.source_refs');remove(value['payment'],'payment.source_refs')
    for name in ('deals','consumers','booked_prefix'):
        for index,row in enumerate(value[name]):remove(row,name+'['+str(index)+'].source_refs')
    if value['allocation_basis'] is not None:remove(value['allocation_basis'],'allocation_basis.source_refs')
    rules=value['constraints']
    for index,row in enumerate(rules['precedence']):remove(row,'constraints.precedence['+str(index)+'].source_refs')
    for name in ('charge_time','charged_quantities','valuation'):
        if rules[name] is not None:remove(rules[name],'constraints.'+name+'.source_refs')
    return value,provenance,budget


def _event_domain_data(payment,booked_prefix):
    """Same literal provenance projection as _domain, including EVERY booked row.

    Caller has already validated the actual R1 input. No ordering, numeric,
    amount, quantity, time, identity or policy field is changed.
    """
    clean_payment=deepcopy(payment);clean_payment.pop('source_refs')
    clean_booked=deepcopy(booked_prefix)
    for row in clean_booked:row.pop('source_refs')
    return dict(payment=clean_payment,booked_prefix=clean_booked)


def _common_and_event(domain):
    common=deepcopy(domain);payment=common.pop('payment')
    # A booked prefix is event-specific and affects legacy_conflict/status.
    booked=common.pop('booked_prefix')
    return common,dict(payment=payment,booked_prefix=booked)


def _immutable(value):
    """Private copied trees: no exposed mutable dictionary/list remains."""
    from types import MappingProxyType
    if type(value)is dict:
        if any(type(key)is not str for key in value):raise ValueError('plain immutable keys required')
        return MappingProxyType({key:_immutable(item)for key,item in value.items()})
    if type(value)is list:return ('list',tuple(_immutable(item)for item in value))
    if type(value)is tuple:return ('tuple',tuple(_immutable(item)for item in value))
    if any(type(value)is atom for atom in (type(None),bool,int,float,str,bytes)):return value
    raise ValueError('closed immutable DATA atom required')


def _mutable(value):
    """Always a new ordinary DATA tree; mutation cannot reach the held basis."""
    from types import MappingProxyType
    if type(value)is MappingProxyType:return {key:_mutable(item)for key,item in value.items()}
    if type(value)is tuple:
        kind,items=value
        if kind=='list':return [_mutable(item)for item in items]
        if kind=='tuple':return tuple(_mutable(item)for item in items)
        raise ValueError('closed immutable sequence required')
    return value


def _hold_r1(binding):
    owner=_owner();cls=type(binding)
    return (binding.module,tuple((name,fn,code,_immutable(defaults),_immutable(kw))
        for name,(fn,code,defaults,kw)in binding.functions.items()),_immutable(binding.constants),
        tuple(binding.imports.items()),tuple((module,name,fn,code,_immutable(defaults),_immutable(kw))
        for module,name,fn,code,defaults,kw in binding.backend),binding.profile,binding.raw_sha256,
        binding.exception,binding.sha256,cls,cls.__init__,cls.__init__.__code__,cls.matches,cls.matches.__code__,
        owner._plain_defaults_same,owner._plain_defaults_same.__code__)


def _binding_from_hold(held):
    """Ephemeral original checker; callers never receive a mutable held anchor."""
    module,functions,constants,imports,backend,profile,raw_sha,exception,sha,cls,init,init_code,matches,matches_code,plain,plain_code=held
    owner=_owner()
    if (owner._ClosedResolverBinding is not cls or cls.__bases__!=(object,)
            or cls.__init__ is not init or init.__code__ is not init_code
            or cls.matches is not matches or matches.__code__ is not matches_code
            or owner._plain_defaults_same is not plain or plain.__code__ is not plain_code
            or cls.__getattribute__ is not object.__getattribute__ or cls.__setattr__ is not object.__setattr__):
        raise ValueError('original closed owner checker changed')
    result=object.__new__(cls)
    result.module=module;result.functions={name:(fn,code,_mutable(defaults),_mutable(kw))for name,fn,code,defaults,kw in functions}
    result.constants=_mutable(constants);result.imports=dict(imports)
    result.backend=[(module,name,fn,code,_mutable(defaults),_mutable(kw))for module,name,fn,code,defaults,kw in backend]
    result.profile=profile;result.raw_sha256=raw_sha;result.exception=exception;result.sha256=sha
    return result


def _direct_owner_witness(module):
    """Fresh whole direct owner, not transitive Python/C or source authority."""
    from types import FunctionType,CodeType,MemberDescriptorType
    import sys
    import builtins
    if vars(module).get('__builtins__')is not vars(builtins):raise ValueError('actual direct builtins namespace required')
    owner=_owner();path,raw,top,sha=owner._read_compiled_owner(module);checks=[];classes=[];values=[]
    if sys.version_info[:3]!=(3,12,10):raise ValueError('closed class wordcode requires pinned CPython3.12.10')
    module_name=vars(module).get('__name__')
    if type(module_name)is not str:raise ValueError('exact direct module name required')
    if any(type(key)is not str for key in vars(module)):raise ValueError('exact direct namespace names required')
    for name,value in vars(module).items():
        if name in ('__builtins__','__loader__','__spec__','__cached__'):continue
        declared=top.get(name,[])
        if declared:
            if len(declared)!=1:raise ValueError('unique original declaration required')
            if declared[0].co_flags&2:
                if type(value)is not FunctionType or value.__globals__ is not vars(module):raise ValueError('actual defining direct function required')
            elif type(value)is not type:raise ValueError('actual direct class required')
        if type(value)is FunctionType and value.__globals__ is vars(module):
            codes=top.get(name,[])
            if len(codes)!=1 or value.__builtins__ is not vars(builtins) or not owner._code_matches_fresh_compile(value.__code__,codes[0]):raise ValueError('direct function differs from whole source')
            checks.append((name,value,value.__code__,_immutable(value.__defaults__),_immutable(value.__kwdefaults__)))
        elif declared and not declared[0].co_flags&2:
            for field in ('__module__','__name__','__qualname__'):
                if type(getattr(value,field))is not str:raise ValueError('exact original class metadata types required')
            if value.__module__!=module_name or value.__name__!=name or value.__qualname__!=name:
                raise ValueError('original source class identity metadata changed')
            codes=top.get(name,[])
            if len(codes)!=1:raise ValueError('unique original direct class required')
            expected_bases=(tuple,)if (module_name==__name__ and name=='CurrentDomainBasisData' or module_name=='trading.allocation_replay_basis_v1' and name=='SealedSource20BasisData')else(object,)
            # Exact original exception ABI used by the actual DAY direct owners.
            # The fresh whole-source class/method/slot proof remains mandatory;
            # no arbitrary exception subclass, module or replacement is allowed.
            if ((module_name=='core.futrend_cash_day_v4' and name=='DayDataUnavailable')
                    or (module_name=='core.futrend_cash_publication_sql_v1' and name=='PublicationPending')):
                expected_bases=(builtins.ValueError,)
            elif module_name=='trading.funding_allocation_v3_r1' and name=='_BudgetExhausted':
                expected_bases=(builtins.Exception,)
            if len(value.__bases__)!=1 or value.__bases__[0]is not expected_bases[0]:raise ValueError('closed original direct bases required')
            # Use ONLY the same native wholecompile class body, no ast/dis/parser
            # dispatch. Closed CPython3.12.10 wordcode: LOAD_CONST=100,
            # STORE_NAME=90, EXTENDED_ARG=144. Current reviewed class bodies have
            # no extended indices; unsupported new encodings fail closed.
            class_code=codes[0];words=class_code.co_code
            if any(words[offset]==144 for offset in range(0,len(words),2)):
                raise ValueError('extended class wordcode outside reviewed closed slot ABI')
            stores=[offset for offset in range(0,len(words),2)if words[offset]==90
                and class_code.co_names[words[offset+1]]=='__slots__']
            if len(stores)>1:raise ValueError('unique original slot store required')
            slots=();descriptors=[]
            if stores:
                offset=stores[0]
                if offset<2 or words[offset-2]!=100:raise ValueError('original slots require direct literal constant store')
                expected_slots=class_code.co_consts[words[offset-1]];actual_slots=vars(value).get('__slots__')
                if (type(expected_slots)is not tuple or any(type(item)is not str for item in expected_slots)
                        or len(set(expected_slots))!=len(expected_slots)
                        or type(actual_slots)is not tuple or any(type(item)is not str for item in actual_slots)
                        or actual_slots!=expected_slots):raise ValueError('exact original source slots required')
                slots=expected_slots
                for slot in slots:
                    descriptor=vars(value).get(slot)
                    if (type(descriptor)is not MemberDescriptorType or descriptor.__objclass__ is not value
                            or type(descriptor.__name__)is not str or descriptor.__name__!=slot):
                        raise ValueError('exact original slot member descriptor required')
                    descriptors.append((slot,descriptor))
            elif '__slots__'in vars(value):raise ValueError('unoriginal slot declaration')
            allowed=set(codes[0].co_names)|{'__dict__','__weakref__','__doc__'}|set(slots)
            if any(type(key)is not str or key not in allowed for key in vars(value)):raise ValueError('unoriginal direct class attribute')
            methods=[];fresh={code.co_name:code for code in codes[0].co_consts if type(code)is CodeType}
            for key,item in vars(value).items():
                fn=item.__func__ if type(item)is staticmethod else item.fget if type(item)is property else item
                if key in fresh and type(fn)is not FunctionType:raise ValueError('actual direct method function required')
                if type(fn)is FunctionType:
                    if key not in fresh or fn.__builtins__ is not vars(builtins) or not owner._code_matches_fresh_compile(fn.__code__,fresh[key]):raise ValueError('direct method differs from whole source')
                    methods.append((key,item,fn,fn.__code__,_immutable(fn.__defaults__),_immutable(fn.__kwdefaults__)))
            classes.append((name,value,value.__bases__,tuple(vars(value)),tuple(methods),None if not stores else slots,tuple(descriptors),(value.__module__,value.__name__,value.__qualname__)))
        elif any(type(value)is kind for kind in (type(None),bool,int,float,str,bytes,dict,list,tuple)):
            values.append((name,'plain',_immutable(value)))
        elif type(value)is FunctionType:values.append((name,'import_function',(value,value.__code__,value.__globals__)))
        else:values.append((name,'identity',value))
    if any(type(key)is not str for key in vars(module)):raise ValueError('exact direct namespace names required')
    return module,str(path),sha,tuple(vars(module)),tuple(checks),tuple(classes),tuple(values)


def _check_direct_owners(witnesses,*,fresh=False):
    import sys,builtins
    from trading import allocation_replay_basis_v1
    owner=_owner()
    if (sys.modules.get(__name__)is not witnesses[0][0] or owner is not witnesses[1][0]
            or allocation_replay_basis_v1 is not witnesses[2][0] or _codec()is not witnesses[3][0]):
        raise ValueError('actual direct module routing changed')
    for module,path,sha,names,checks,classes,values in witnesses:
        if vars(module).get('__builtins__')is not vars(builtins):raise ValueError('actual direct builtins namespace changed')
        if any(type(key)is not str for key in vars(module)) or tuple(vars(module))!=names:raise ValueError('direct owner namespace changed')
        for name,fn,code,defaults,kw in checks:
            if (vars(module).get(name)is not fn or fn.__code__ is not code or fn.__globals__ is not vars(module) or fn.__builtins__ is not vars(builtins)
                    or not owner._plain_defaults_same(fn.__defaults__,_mutable(defaults))
                    or not owner._plain_defaults_same(fn.__kwdefaults__,_mutable(kw))):raise ValueError('direct helper/code/defaults changed')
        for name,cls,bases,keys,methods,slots,descriptors,metadata in classes:
            if (vars(module).get(name)is not cls or type(cls)is not type
                    or len(cls.__bases__)!=len(bases) or any(a is not b for a,b in zip(cls.__bases__,bases))
                    or any(type(key)is not str for key in vars(cls)) or tuple(vars(cls))!=keys):raise ValueError('direct class owner changed')
            actual_metadata=tuple(getattr(cls,field)for field in ('__module__','__name__','__qualname__'))
            if any(type(item)is not str for item in actual_metadata)or actual_metadata!=metadata:
                raise ValueError('direct original class metadata changed')
            if slots is None:
                if '__slots__'in vars(cls):raise ValueError('direct slot declaration changed')
            else:
                actual_slots=vars(cls).get('__slots__')
                if type(actual_slots)is not tuple or any(type(item)is not str for item in actual_slots)or actual_slots!=slots:
                    raise ValueError('direct original slot names changed')
            for slot,descriptor in descriptors:
                if vars(cls).get(slot)is not descriptor:raise ValueError('direct original member descriptor changed')
            for key,item,fn,code,defaults,kw in methods:
                if (vars(cls).get(key)is not item or fn.__code__ is not code or fn.__globals__ is not vars(module) or fn.__builtins__ is not vars(builtins)
                        or not owner._plain_defaults_same(fn.__defaults__,_mutable(defaults))
                        or not owner._plain_defaults_same(fn.__kwdefaults__,_mutable(kw))):raise ValueError('direct method/code/defaults changed')
        for name,kind,value in values:
            actual=vars(module).get(name)
            if kind=='identity':
                if actual is not value:raise ValueError('direct import owner changed')
            elif kind=='import_function':
                fn,code,namespace=value
                if actual is not fn or fn.__code__ is not code or fn.__globals__ is not namespace:raise ValueError('direct imported function changed')
            elif _immutable(actual)!=value:raise ValueError('direct plain constant changed')
        if fresh:
            current=_direct_owner_witness(module)
            if current[1]!=path or current[2]!=sha:raise ValueError('direct whole source changed during phase')


class CurrentDomainBasisData(tuple):
    """Immutable conditional DATA; genuine SQL controller retains its own identity.

    tuple.__new__ can fabricate DATA of this type, never a SQL admission. The
    controller must create/hold this exact object itself under original-owner
    PRE/POST and final actual Source/Head/Claim CAS; it accepts no caller basis.
    """
    __slots__=()
    def __new__(cls,source_plan,*,prefix_lookup=None):
        import sys
        from trading import allocation_replay_basis_v1
        owner=_owner();codec=_codec()
        witnesses=tuple(_direct_owner_witness(module)for module in (sys.modules[__name__],owner,allocation_replay_basis_v1,codec))
        if (source_plan['source_facts']['funding'].get('schema_version')==3
                or source_plan['legacy_prefix'].get('schema')==2):
            from core import futrend_allocation_dag_sql_v1 as actual_index_owner
            witnesses+=(_direct_owner_witness(actual_index_owner),)
        if source_plan['source_facts']['funding'].get('schema_version')==3:
            from core import futrend_funding_source_stage_v1 as actual_source_owner
            witnesses+=(_direct_owner_witness(actual_source_owner),)
        source=owner.validate_shared_source_plan_v20(source_plan,prefix_lookup=prefix_lookup);policy=source['replay_policy']
        if policy['resolver_profile']!=PROFILE:raise ValueError('closed reviewed R1 domain owner required')
        function,binding,version=owner._resolver_snapshot(PROFILE)
        if owner._REPLAY_PROFILES.get(PROFILE)!=('trading.funding_allocation_v3_r1',SEMANTIC_SOURCE_AST):raise ValueError('reviewed original R1 dependencies changed')
        if version['resolver_closure_sha256']!=policy['resolver_closure_sha256']:raise ValueError('actual policy owner differs')
        funding=source['source_facts']['funding'];actual_lookup=None;sequence=None
        if funding.get('schema_version')==3:
            from trading.allocation_replay_basis_v1 import (_actual_prefix_sequence_lookup,
                prefix_sequence_item_handle_data,NodeReader)
            actual_lookup=_actual_prefix_sequence_lookup(prefix_lookup);sequence=funding['native_sequence']
            if sequence['index_seal_root']!=sequence['sequence_root']:
                raise ValueError('actual native index seal root differs')
            natives=None
            if sequence['event_count']==0:first=None
            else:
                from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
                first_handle=prefix_sequence_item_handle_data(sequence['sequence_root'],sequence['event_count'],0,actual_lookup)
                first=NodeReader(actual_lookup).value(first_handle)
                indexed=read_prefix_sequence_event_handle_db(actual_lookup.conn,sequence['sequence_root'],sequence['event_count'],first['event_id'])
                if indexed!=first_handle:raise ValueError('actual first native index membership differs')
        else:
            natives={row['event_id']:deepcopy(row)for row in funding['payments']}
            if len(natives)!=len(funding['payments']):raise ValueError('complete native inventory differs')
            first=next(iter(natives.values())) if natives else None
        common=None;common_root=None;common_nodes={};template=None
        if first is not None:
            actual=first;facts=source['source_facts']
            template=owner._request(source['header']['scope'],source['inventory'],actual,
                facts['funding']['facts_sha256'],facts['entry_identity']['identity_sha256'],policy['budget'])
            function.__globals__['_validate'](template)
            domain,_,_=_domain(template);common,_=_common_and_event(domain);common_root,common_nodes=_domain_nodes(common)
        payload=_immutable(dict(source=source,source_sha256=codec.digest(source),version=version,natives=natives,
            common=common,common_sha256=common_root,common_nodes=common_nodes,template=template))
        result=tuple.__new__(cls,(payload,_hold_r1(binding),witnesses,actual_lookup,
            None if actual_lookup is None else actual_lookup.conn))
        result.check();_check_direct_owners(witnesses,fresh=True)
        return result

    @property
    def source(self):return _mutable(self[0]['source'])
    @property
    def source_sha256(self):return self[0]['source_sha256']
    @property
    def version(self):return _mutable(self[0]['version'])
    @property
    def common_sha256(self):return self[0]['common_sha256']
    @property
    def common_nodes(self):return _mutable(self[0]['common_nodes'])
    @property
    def function(self):return self[1][0].resolve_allocation_v3
    @property
    def validate(self):return self[1][0]._validate
    @property
    def binding(self):return _binding_from_hold(self[1])
    @property
    def budget(self):return _mutable(self[0]['source']['replay_policy']['budget'])

    def native(self,event_id):
        natives=self[0]['natives']
        if natives is not None:return natives.get(event_id)
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        from trading.allocation_replay_basis_v1 import NodeReader
        sequence=self[0]['source']['source_facts']['funding']['native_sequence'];lookup=self[3]
        handle=read_prefix_sequence_event_handle_db(lookup.conn,sequence['sequence_root'],sequence['event_count'],event_id)
        if handle is None:return None
        native=NodeReader(lookup).value(handle)
        if type(native) is not dict or native.get('event_id')!=event_id:raise ValueError('actual indexed native event differs')
        return _immutable(native)

    def payment(self,native):
        source=self[0]['source']
        return _owner()._payment_request(source['inventory']['identity'],native,source['source_facts']['funding']['facts_sha256'])

    def booked_prefix(self):return [] if self[0]['template']is None else _mutable(self[0]['template']['booked_prefix'])

    def check(self):
        _check_direct_owners(self[2])
        if self[3] is not None and self[3].conn is not self[4]:
            raise ValueError('actual original sequence connection changed')
        if not self.binding.matches(self.function):raise ValueError('actual original closed R1 owner changed')


def prepare_current_domain_basis_data(source_plan,*,prefix_lookup=None):
    return CurrentDomainBasisData(source_plan,prefix_lookup=prefix_lookup)


def finish_current_domain_basis_data(basis):
    """Fresh original source/profile check outside SQL/State locks before CAS."""
    if type(basis)is not CurrentDomainBasisData:raise ValueError('actual current domain DATA basis required')
    basis.check();_owner()._resolver_postimage(basis.function,basis.binding,basis.version);_check_direct_owners(basis[2],fresh=True)
    return dict(schema=1,kind='historical_domain_phase_closed_v1',source_plan_sha256=basis.source_sha256,
        current_replayed=False,authority_flags=_flags())


def _validate_actual_historical_input_data(basis,*,old_request,old_context,old_ref,old_head,actual_input):
    """Validate actual archived operands once; never mint or recompute a result.

    SQL must independently supply original typed head/input/Source-FK/backfill
    membership, then final fresh Claim/Head/Root CAS. No caller hash is admission.
    """
    if type(basis)is not CurrentDomainBasisData:raise ValueError('actual current domain DATA basis required')
    basis.check();codec=_codec();owner=_owner()
    codec.canonical(old_request,8388608);codec.canonical(old_context);codec.canonical(old_ref)
    codec.canonical(old_head);codec.canonical(actual_input)
    codec.shape(old_head,('version','revision','resolution_sha256','semantic_sha256','resolution_status','unresolved_exact_cost'))
    codec.shape(actual_input,('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256'))
    if (type(old_head['version'])is not int or old_head['version']not in (3,20)
            or type(old_head['revision'])is not int or old_head['revision']<1):raise ValueError('actual typed historical head required')
    owner._validate_ref(old_ref)
    allowed_status=('computed_unique','ambiguous','policy_missing','legacy_conflict','evidence_inconsistent','budget_exhausted')
    if old_ref['status'] not in allowed_status or (old_ref['budget_exhaustive']is False)!=(old_ref['status']=='budget_exhausted'):
        raise ValueError('actual original exhaustive/status relation differs')
    for name in ('resolution_sha256','semantic_sha256'):codec.hash_text(old_head[name])
    if (old_head['resolution_sha256']!=old_ref['result_sha256'] or old_head['semantic_sha256']!=old_ref['semantic_sha256']
            or old_head['resolution_status']!=old_ref['status']
            or codec.canonical(old_head['unresolved_exact_cost'])!=codec.canonical(old_ref['unresolved_exact_cost'])):
        raise ValueError('actual original compact/head identity differs')
    if codec.digest(old_context)!=old_ref['context_sha256']:raise ValueError('actual original context/ref differs')
    # Unsupported historical policy is never silently interpreted as this owner.
    old_profile=owner._context_profile(old_context)
    if old_profile!=PROFILE:raise ValueError('another historical algorithm cannot use this domain version')
    validated=basis.validate(old_request)  # Original closed schema, flags and finite resource limits.
    if validated[-1]!=old_ref['input_sha256']:raise ValueError('full original request/ref fingerprint differs')
    inventory={key:deepcopy(old_request[key]) for key in ('identity','deals','consumers')}
    owner._validate_replay_context(old_context,codec.digest(inventory),old_context['source_context_sha256'],basis.version)
    codec.hash_text(actual_input['scope_sha256']);codec.hash_text(actual_input['native_payment_sha256'])
    native_cost=basis.function.__globals__['pack'](validated[3]);payment=old_request['payment']
    if (actual_input['scope_sha256']!=codec.digest(old_request['scope']) or actual_input['position_id']!=payment['position_id']
            or actual_input['native_event_id']!=payment['event_id'] or actual_input['entry_id']!=old_request['identity']['entry_id']
            or type(actual_input['settle_time_ms'])is not int or actual_input['settle_time_ms']!=payment['settle_time_ms']
            or native_cost!=dict(num=actual_input['signed_cost_num'],den=actual_input['signed_cost_den'])
            or actual_input['native_payment_sha256']not in payment['source_refs']
            or type(actual_input['settlement_economic_day'])is not str or len(actual_input['settlement_economic_day'])!=10):
        raise ValueError('actual original input/native amount, generation or time differs')
    basis.check()
    return _domain(old_request)


def prepare_historical_domain_data(basis,*,old_request,old_context,old_ref,old_head,actual_input):
    """ONE actual old-head derivation/backfill; no solver or authority is issued.

    SQL stages common_domain and event_domain as shared immutable DAG values,
    then seals record plus their exact DAG roots to the actual Head/Source FKs.
    """
    domain,provenance,budget=_validate_actual_historical_input_data(basis,old_request=old_request,old_context=old_context,
        old_ref=old_ref,old_head=old_head,actual_input=actual_input)
    common,event=_common_and_event(domain);codec=_codec()
    common_root,common_nodes=_domain_nodes(common);event_root,event_nodes=_domain_nodes(event)
    nodes=dict(common_nodes);nodes.update(event_nodes)
    record=dict(schema=1,kind='validated_historical_r1_domain_ref_v1',
        resolver_profile=PROFILE,resolver_closure_sha256=basis.version['resolver_closure_sha256'],
        common_domain_sha256=common_root,event_domain_sha256=event_root,
        original_provenance_sha256=codec.digest(provenance),original_budget=deepcopy(budget),
        original_request_sha256=old_ref['input_sha256'],original_context_sha256=old_ref['context_sha256'],
        original_ref=deepcopy(old_ref),original_head=deepcopy(old_head),actual_original_input=deepcopy(actual_input),
        original_context=deepcopy(old_context),current_replayed=False,authority_flags=_flags())
    comparison=compare_historical_domain_record_data(basis,record,actual_old_head=old_head,actual_input=actual_input)
    return dict(schema=1,kind='historical_r1_domain_derivation_package_v1',record=record,
        common_domain=common,event_domain=event,nodes=nodes,initial_comparison=comparison,authority_flags=_flags())


def compare_historical_domain_record_data(basis,record,*,actual_old_head,actual_input):
    """Compare an ACTUAL SQL/FK-sealed prior derivation, not a caller certificate.

    SQL must prove the domain record's original Head/Source/Node/Backfill FKs;
    this pure comparison neither proves those facts nor permits a writer skip.
    """
    if type(basis)is not CurrentDomainBasisData:raise ValueError('actual current domain DATA basis required')
    basis.check();codec=_codec()
    codec.canonical(record);codec.canonical(actual_old_head);codec.canonical(actual_input)
    if type(record)is not dict or type(record.get('schema'))is not int or record['schema']not in(1,2):
        raise ValueError('closed historical domain record version required')
    extra=()if record['schema']==1 else('provenance_basis',)
    codec.shape(record,('schema','kind','resolver_profile','resolver_closure_sha256','common_domain_sha256','event_domain_sha256',
        'original_provenance_sha256','original_budget','original_request_sha256','original_context_sha256','original_ref',
        'original_head','actual_original_input','original_context','current_replayed','authority_flags')+extra)
    expected_kind='validated_historical_r1_domain_ref_v1'if record['schema']==1 else'validated_original_phase_r1_domain_ref_v2'
    if record['schema']==2 and (record['provenance_basis']!='exact_original_full_r1_request_fingerprint_v2'
            or record['original_provenance_sha256']!=record['original_request_sha256']):
        raise ValueError('actual versioned original full request provenance differs')
    if (record['kind']!=expected_kind
            or record['current_replayed']is not False or type(record['authority_flags'])is not dict
            or set(record['authority_flags'])!=set(_flags()) or any(v is not False for v in record['authority_flags'].values())):
        raise ValueError('closed actual historical domain DATA required')
    if codec.canonical(actual_old_head)!=codec.canonical(record['original_head']) or codec.canonical(actual_input)!=codec.canonical(record['actual_original_input']):
        raise ValueError('actual original SQL head/input no longer matches domain derivation')
    for key in ('common_domain_sha256','event_domain_sha256','original_provenance_sha256'):codec.hash_text(record[key])
    old_ref=record['original_ref'];_owner()._validate_ref(old_ref)
    if old_ref['input_sha256']!=record['original_request_sha256'] or old_ref['context_sha256']!=record['original_context_sha256']:
        raise ValueError('original request/context domain binding differs')
    if (codec.digest(record['original_context'])!=record['original_context_sha256']
            or actual_old_head['resolution_sha256']!=old_ref['result_sha256']
            or actual_old_head['semantic_sha256']!=old_ref['semantic_sha256']
            or actual_old_head['resolution_status']!=old_ref['status']
            or codec.canonical(actual_old_head['unresolved_exact_cost'])!=codec.canonical(old_ref['unresolved_exact_cost'])):
        raise ValueError('actual sealed original context/head/ref differs')
    old_budget=record['original_budget'];codec.shape(old_budget,('max_states','max_paths','max_vectors'))
    for key,cap in (('max_states',100000),('max_paths',10000),('max_vectors',1024)):
        if type(old_budget[key])is not int or not 1<=old_budget[key]<=cap:raise ValueError('original resource budget malformed')
    native=basis.native(actual_input['native_event_id']);reasons=[]
    current_event=None;current_event_root=None;current_budget=basis.budget
    if (record['resolver_profile']!=PROFILE or record['resolver_closure_sha256']!=basis.version['resolver_closure_sha256']):
        return _comparison_verdict_data(basis,record,old_ref,old_budget,current_budget,['different_historical_policy'],None)
    if native is None:reasons.append('current_complete_inventory_has_no_native_event')
    else:
        # Only event-specific scalar validation is repeated. Full current common
        # input/source validation was performed once at basis creation.
        payment=basis.payment(native);r1=basis.function.__globals__
        r1['native_id'](payment['event_id']);r1['_integer'](payment['settle_time_ms'],1)
        r1['decimal_fraction'](payment['signed_cost']);r1['refs'](payment['source_refs'])
        if (payment['position_id']!=basis[0]['source']['inventory']['identity']['position_id']
                or payment['symbol']!=basis[0]['source']['inventory']['identity']['symbol']):raise ValueError('actual current native event leaves basis subject')
        current_event=_event_domain_data(payment,basis.booked_prefix())
        current_event_root,_=_domain_nodes(current_event)
        if record['common_domain_sha256']!=basis.common_sha256:reasons.append('common_economic_or_chronological_domain_changed')
        if record['event_domain_sha256']!=current_event_root:reasons.append('native_event_or_booked_domain_changed')
        if native['native_row_sha256']!=actual_input['native_payment_sha256']:reasons.append('actual_native_record_identity_changed')
        if old_ref['budget_exhaustive']is False and any(current_budget[k]>old_budget[k] for k in old_budget):
            reasons.append('incomplete_historical_result_has_new_resource_opportunity')
    basis.check()
    return _comparison_verdict_data(basis,record,old_ref,old_budget,current_budget,reasons,current_event_root)


def _comparison_verdict_data(basis,record,old_ref,old_budget,current_budget,reasons,current_event_root):
    """One closed verdict shape, including policy-change replay requirements."""
    codec=_codec()
    return dict(schema=1,kind=SCOPE,decision='needs_actual_replay' if reasons else 'historical_reuse',reasons=reasons,
        historical_head_preserved=True,historical_state='not_current_replayed',current_replayed=False,current_qualification=False,
        source_plan_sha256=basis.source_sha256,original_request_sha256=record['original_request_sha256'],
        original_context_sha256=record['original_context_sha256'],original_result_sha256=old_ref['result_sha256'],
        original_budget=deepcopy(old_budget),current_declared_budget=deepcopy(current_budget),
        resource_budget_equal=codec.canonical(old_budget)==codec.canonical(current_budget),
        common_domain_sha256=basis.common_sha256,old_common_domain_sha256=record['common_domain_sha256'],
        old_event_domain_sha256=record['event_domain_sha256'],current_event_domain_sha256=current_event_root,
        authority_flags=_flags())


def compare_actual_historical_head_domain_data(basis,*,old_request,old_context,old_ref,old_head,actual_input):
    """One-time actual full-input adapter; recurring readers use sealed refs."""
    return prepare_historical_domain_data(basis,old_request=old_request,old_context=old_context,
        old_ref=old_ref,old_head=old_head,actual_input=actual_input)['initial_comparison']


def domain_dependency_contract_data():
    """Source-reviewed original-R1 projection contract, not runtime authority."""
    return dict(schema=1,kind='original_r1_domain_dependency_contract_v1',profile=PROFILE,
        semantic_source_ast_sha256=SEMANTIC_SOURCE_AST,provenance_paths=list(PROVENANCE_PATHS),
        removed_resource_path='budget',all_other_request_fields_preserved=True,
        status_relevance='resource-only change reopens incomplete historical result when an allowance increases',
        historical_semantics='original request/context/ref/result/budget retained; not current replayed or fresh',
        required_SQL='genuine actual original Head/Source/Input plus domain-record and shared-domain Node/FK seals; fresh final Claim/Head/Root CAS',
        no_claim='dicts and hashes are integrity DATA; no authority, ACK, new current result or financial projection',authority_flags=_flags())



def _bind_domain_basis_to_original_phase_data(current_basis,sealed_basis):
    """Private ORIGINAL generator binding, not a caller Source/hash permission."""
    import sys
    from trading import allocation_replay_basis_v1 as replay
    caller=sys._getframe(1)
    try:
        if (caller.f_code is not replay.selected_source20_request_phase_data.__code__ or caller.f_globals is not vars(replay)
                or caller.f_locals.get('basis')is not sealed_basis or caller.f_locals.get('domain_basis')is not current_basis):
            raise ValueError('actual original phase domain binding frame required')
    finally:del caller
    if type(current_basis)is not CurrentDomainBasisData or type(sealed_basis)is not replay.SealedSource20BasisData:
        raise ValueError('actual locally held current/sealed domain bases required')
    current_basis.check();sealed_basis.check();codec=_codec()
    if (current_basis.source_sha256!=sealed_basis[0]['manifest']['source_plan_sha256']
            or codec.canonical(current_basis.version)!=codec.canonical(_mutable(sealed_basis[0]['version']))
            or codec.canonical(_mutable(current_basis[0]['source']['header']))!=codec.canonical(_mutable(sealed_basis[0]['header']))):
        raise ValueError('current domain and actual sealed Source20 differ')
    if sealed_basis[0]['count']and current_basis.common_sha256 is None:
        raise ValueError('actual nonempty current common domain root missing')
    return current_basis.common_sha256


def _original_phase_domain_template_data(current_basis,request,context,ref,native):
    """Bind ACTUALLY used R1 operands inside original helper, no common copy.

    R1 already validated/ran on this very request. Its original full input SHA
    binds ALL provenance as well as economics/budget. Schema2 explicitly names
    that provenance form; retained schema1 keeps its whole-provenance JSON SHA.
    No full request is exposed, validated twice, or rebuilt per Head revision.
    """
    import sys
    from trading import allocation_replay_basis_v1 as replay
    caller=sys._getframe(1)
    try:
        if (caller.f_code is not replay._derive_selected_event_data.__code__ or caller.f_globals is not vars(replay)
                or caller.f_locals.get('_phase_domain_basis')is not current_basis
                or caller.f_locals.get('request')is not request or caller.f_locals.get('compact')is not ref
                or caller.f_locals.get('context')is not context or caller.f_locals.get('native')is not native
                or caller.f_locals.get('_phase_common')is None):
            raise ValueError('actual original R1 phase operand frame required')
    finally:del caller
    if type(current_basis)is not CurrentDomainBasisData:raise ValueError('actual current domain basis required')
    current_basis.check();codec=_codec();owner=_owner();owner._validate_ref(ref)
    if (codec.canonical(_mutable(current_basis.native(native['event_id'])))!=codec.canonical(native)
            or codec.canonical(request['payment'])!=codec.canonical(current_basis.payment(native))
            or codec.canonical(request['budget'])!=codec.canonical(current_basis.budget)
            or codec.canonical(request['booked_prefix'])!=codec.canonical(current_basis.booked_prefix())
            or codec.digest(context)!=ref['context_sha256']):
        raise ValueError('actual selected request/context/native differs from held current basis')
    event=_event_domain_data(request['payment'],request['booked_prefix'])
    event_root,nodes=_domain_nodes(event)
    r1=current_basis.function.__globals__;cost=r1['pack'](r1['decimal_fraction'](request['payment']['signed_cost']))
    expected=dict(scope_sha256=codec.digest(request['scope']),position_id=request['payment']['position_id'],
        native_event_id=request['payment']['event_id'],entry_id=request['identity']['entry_id'],
        settle_time_ms=request['payment']['settle_time_ms'],signed_cost_num=cost['num'],signed_cost_den=cost['den'],
        native_payment_sha256=native['native_row_sha256'])
    template=dict(schema=2,kind='original_phase_r1_domain_template_v2',resolver_profile=PROFILE,
        resolver_closure_sha256=current_basis.version['resolver_closure_sha256'],common_domain_sha256=current_basis.common_sha256,
        event_domain_sha256=event_root,original_provenance_sha256=ref['input_sha256'],
        provenance_basis='exact_original_full_r1_request_fingerprint_v2',original_budget=deepcopy(request['budget']),
        original_request_sha256=ref['input_sha256'],original_context_sha256=ref['context_sha256'],
        original_ref=deepcopy(ref),original_context=deepcopy(context),expected_native_input=expected,
        source_plan_sha256=current_basis.source_sha256,current_replayed=False,authority_flags=_flags())
    codec.canonical(template)
    return dict(schema=2,kind='original_phase_r1_domain_event_package_v2',template=template,event_domain=event,
        nodes=nodes,common_domain_root=current_basis.common_sha256,common_nodes_included=False,
        original_full_request_exposed=False,authority_flags=_flags())


def bind_original_phase_domain_head_data(package,*,actual_head,actual_input):
    """Small DATA-only final Head/Input binding; SQL authenticates real FK/CAS.

    Controller must use the package from its ACTUAL private generator and bind
    actual immutable Source/Head/Input/Domain node FKs. Hash/dict/kind is never
    authority. New-head values are asserted against the short committed CAS;
    no prior Head, ACK, historical result or Source status is fabricated here.
    """
    from datetime import date
    codec=_codec();owner=_owner()
    codec.canonical(package,8388608);codec.canonical(actual_head);codec.canonical(actual_input)
    codec.shape(package,('schema','kind','template','event_domain','nodes','common_domain_root',
        'common_nodes_included','original_full_request_exposed','authority_flags'))
    if (type(package['schema'])is not int or package['schema']!=2
            or package['kind']!='original_phase_r1_domain_event_package_v2'
            or package['common_nodes_included']is not False or package['original_full_request_exposed']is not False):
        raise ValueError('closed actual original phase domain package required')
    template=package['template'];codec.shape(template,('schema','kind','resolver_profile','resolver_closure_sha256',
        'common_domain_sha256','event_domain_sha256','original_provenance_sha256','provenance_basis','original_budget',
        'original_request_sha256','original_context_sha256','original_ref','original_context','expected_native_input',
        'source_plan_sha256','current_replayed','authority_flags'))
    if (type(template['schema'])is not int or template['schema']!=2 or template['kind']!='original_phase_r1_domain_template_v2'
            or template['provenance_basis']!='exact_original_full_r1_request_fingerprint_v2'
            or template['current_replayed']is not False or template['resolver_profile']!=PROFILE):
        raise ValueError('closed original phase domain template required')
    for flags in (package['authority_flags'],template['authority_flags']):
        if type(flags)is not dict or set(flags)!=set(_flags())or any(value is not False for value in flags.values()):
            raise ValueError('phase domain DATA has no authority flags')
    codec.shape(actual_head,('version','revision','resolution_sha256','semantic_sha256','resolution_status','unresolved_exact_cost'))
    codec.shape(actual_input,('scope_sha256','position_id','native_event_id','entry_id','settle_time_ms',
        'settlement_economic_day','signed_cost_num','signed_cost_den','native_payment_sha256'))
    expected=template['expected_native_input'];codec.shape(expected,tuple(k for k in actual_input if k!='settlement_economic_day'))
    if codec.canonical(expected)!=codec.canonical({k:v for k,v in actual_input.items()if k!='settlement_economic_day'}):
        raise ValueError('actual new head input differs from genuine phase operands')
    day=actual_input['settlement_economic_day']
    if type(day)is not str or len(day)!=10 or date.fromisoformat(day).isoformat()!=day:
        raise ValueError('actual persisted settlement calendar day required')
    for key in ('resolver_closure_sha256','common_domain_sha256','event_domain_sha256','original_request_sha256',
            'original_provenance_sha256','original_context_sha256','source_plan_sha256'):codec.hash_text(template[key])
    event_root,event_nodes=_domain_nodes(package['event_domain'])
    if codec.canonical(event_nodes)!=codec.canonical(package['nodes']):
        raise ValueError('actual original phase event nodes differ')
    ref=template['original_ref'];owner._validate_ref(ref)
    if (type(actual_head['version'])is not int or actual_head['version']!=20
            or type(actual_head['revision'])is not int or actual_head['revision']<1
            or actual_head['resolution_sha256']!=ref['result_sha256']or actual_head['semantic_sha256']!=ref['semantic_sha256']
            or actual_head['resolution_status']!=ref['status']
            or codec.canonical(actual_head['unresolved_exact_cost'])!=codec.canonical(ref['unresolved_exact_cost'])
            or template['original_request_sha256']!=ref['input_sha256']or template['original_provenance_sha256']!=ref['input_sha256']
            or codec.digest(template['original_context'])!=ref['context_sha256']
            or template['original_context_sha256']!=ref['context_sha256']
            or package['common_domain_root']!=template['common_domain_sha256']
            or event_root!=template['event_domain_sha256']):
        raise ValueError('actual original phase Head/Context/Domain binding differs')
    record={k:deepcopy(template[k])for k in ('schema','resolver_profile','resolver_closure_sha256','common_domain_sha256',
        'event_domain_sha256','original_provenance_sha256','provenance_basis','original_budget','original_request_sha256',
        'original_context_sha256','original_ref','original_context','current_replayed','authority_flags')}
    record.update(kind='validated_original_phase_r1_domain_ref_v2',original_head=deepcopy(actual_head),actual_original_input=deepcopy(actual_input))
    codec.canonical(record)
    return dict(schema=2,kind='original_phase_r1_head_domain_package_v2',record=record,event_domain=deepcopy(package['event_domain']),
        nodes=deepcopy(package['nodes']),common_domain_root=template['common_domain_sha256'],
        source_plan_sha256=template['source_plan_sha256'],common_nodes_included=False,authority_flags=_flags())
