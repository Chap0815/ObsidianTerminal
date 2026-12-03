"""Native source -> Plan3 allocation product contract, before schema19 publication.

Only this builder owns allocation construction. Original execution/source binders
remain the sole owners of fragment joins. Legacy SQL members remain verbatim.
This version has no money writer or ACK producer: the original Plan2 SQL gates
must reject it until the separately reviewed schema19/WAL adapters are present.
"""
from copy import deepcopy
from decimal import Decimal, localcontext
from fractions import Fraction

from trading.funding_allocation_v3_r1 import (
    authority_flags, decimal_fraction,
)

CONTRACT = dict(schema=3, kind='linear_usdt_funding_allocation_contract',
    weight='charged_contracts', equation='funding=crypto_quantity*fair_price*rate',
    meaning='computed accounting allocation; not venue per-trade fees',
    membership='all source-supported native paths; no FIFO or ID tie priority',
    formula_source='https://www.mexc.com/support/article/mexc-futures-funding-rate-305432020820705280',
    optional_fields_source='https://www.mexc.com/api-docs/futures/account-and-trading-endpoints/get-funding-fee-details',
    currency_quantization=None)

# Concrete publication ABI: each item is an independent native cash effect;
# allocation vectors are accounting distribution DATA, never another cash post.
SQL19_ABI = dict(schema=19,
    native_cash_fields=['scope_sha256','entry_id','position_id','native_event_id',
        'settle_time_ms','settlement_economic_day','signed_cost_num','signed_cost_den',
        'native_payment_sha256','source_plan_sha256','legacy_event_record_id'],
    allocation_fields=['scope_sha256','entry_id','native_event_id','allocation_revision',
        'consumer_id','consumer_kind','exact_cost_num','exact_cost_den','unresolved',
        'coupled_resolution_sha256','actual_trade_record_id','actual_funding_operand_hex',
        'actual_funding_operand_num','actual_funding_operand_den','original_payload_sha256'],
    consumer_kinds=['trade','open','unresolved'],
    native_effect='one immutable -F on actual settlement day, unique scope/PID/native_event_id',
    trade_effect='actual original P plus actual deducted B on unchanged original sell day',
    vector_effect='no daily cash effect; never subtract computed rational allocation again',
    unresolved_effect='native cash may be posted once; unresolved allocation cannot mint a trade cost',
    legacy='existing events/trades/BOOKED/WAL remain exact; no UPDATE or synthetic replacement ACK',
    rounding='no currency quantum; actual binary64 B and original payload/readback are explicit',
    requirement='original serialized Claim/Carrier/complete prefixes/WAL Source19 adapter before publication')


SQL19_TABLE_CONTRACTS = dict(
    native_payment=dict(table='futrend_cash_native_payments_v3',
        primary_key=['scope_sha256','position_id','native_event_id'], append_only=True,
        fields=dict(entry_id='bounded original generation',settle_time_ms='positive integer native cash date',
            settlement_economic_day='original calendar result, not trade date',
            signed_cost_num='reduced signed integer text <=1024 chars',signed_cost_den='positive reduced integer text <=1024 chars',
            native_payment_sha256='actual retained native row SHA',source_plan_sha256='actual original Plan3 SQL selection',
            legacy_event_record_id='NULL for new cohort; real retained record otherwise, never new cash'),
        effect='one native -F cash post; existing legacy record key suppresses every new native effect'),
    allocation_revision=dict(table='futrend_cash_allocation_revisions_v3',
        primary_key=['scope_sha256','position_id','native_event_id','revision'],append_only=True,
        fields=dict(entry_id='same original generation',previous_revision='actual prior SQL revision CAS',
            resolution_status='computed_unique|ambiguous|policy_missing|budget_exhausted|evidence_inconsistent',
            unresolved_num='exact signed remainder',unresolved_den='exact positive denominator',
            vector_sha256='complete coupled result canonical SHA',plan_sha256='actual Source/Plan3 reference',
            expected_claim_sha256='actual original Claim CAS, not caller grant'),
        effect='no new cash effect; refine unresolved accounting by actual new source constraints only'),
    component=dict(table='futrend_cash_allocation_components_v3',
        primary_key=['scope_sha256','position_id','native_event_id','revision','consumer_kind','consumer_id'],
        append_only=True,fields=dict(consumer_kind='trade|open|unresolved',
            cost_num='NULL iff unresolved; exact signed rational otherwise',cost_den='NULL iff unresolved; reduced denominator otherwise',
            coupled_bounds_ref='whole coupled resolution; bounds never independently selectable',
            actual_trade_record_id='NULL for open/unresolved, actual existing original SQL record for posted trade',
            original_payload_sha256='actual original normalized payload read/receipt comparison DATA',
            actual_funding_operand_hex='actual original B.hex(), never inferred from event float',
            actual_funding_operand_num='actual B.as_integer_ratio numerator',
            actual_funding_operand_den='actual B.as_integer_ratio denominator'),
        effect='allocation only; no duplicate native event, no extra funding subtraction'),
    day_projection=dict(table='futrend_cash_day_projections_v3',
        primary_key=['projection_kind','original_record_key_sha256'],append_only=True,
        fields=dict(projection_kind='native_cash|trade_funding_addback',
            economic_day='native settlement day or original immutable trade sell day respectively',
            exact_num='-F or actual stored B respectively',exact_den='reduced denominator',
            sql_operand_hex='actual chosen finite original REAL, explicit representation remainder',
            remainder_num='exact minus original REAL, never assigned to final trade',remainder_den='exact positive denominator',
            actual_payload_sha256='original SQL/readback comparison',cohort='new schema19 entry cohort only'),
        effect='native -F exactly once plus original trade P+B; no trade backdate; legacy daily rows untouched',
        unavailable='nonzero underflow/overflow cannot publish a fabricated SQL0; native exact ledger may remain unprojected'))

FAIR_PRICE_HEAL_SOURCE = dict(
    endpoint='kline/fair_price/{symbol}',api=['contract','public'],method='GET',request_cost=2,
    docs='https://www.mexc.com/api-docs/futures/market-endpoints/get-fair-price-candles',
    interval='Min1',request_clock_unit='Unix seconds',native_fields=['time','high','low'],
    coverage='entire source-bound PID entry episode, never invented nominal charged_window',
    max_rows=2000,requirements=['bounded segmented completeness','every expected candle present',
        'no silent 2000-row truncation','original market/contractSize/native units',
        'request scope and Origin PRE/POST','actual API reservations','source-bound observation clocks'],
    integrated=False,availability='missing until actual collector proof; no synthetic fair price bounds')


def _text(value):
    # Native deal amounts are exact decimals. Converting a compatibility float
    # is permitted only for an already losslessly checked original contract size.
    number = Decimal(str(value))
    result = format(number, 'f')
    if '.' in result:
        result = result.rstrip('0').rstrip('.')
    return result if number else '0'


def _source_header(snapshot, observation, identity, carrier, policy):
    from trading.futrend_cash_batch_plan import digest, physical_set_sha256
    from trading.allocation_replay_basis_v1 import native_funding_count_data
    activity, funding = observation['activity'], observation['funding']
    header=dict(schema=2, policy_id=policy['policy_id'], scope=deepcopy(snapshot['scope']),
        entry_id=carrier['entry_id'], symbol=identity['symbol'].split('/')[0],
        position_id=identity['position_id'], position_type='LONG', buy_time=carrier['buy_time'],
        entry_identity_sha256=identity['identity_sha256'], physical_revision=carrier['physical_revision'],
        base_carrier_revision=carrier['revision'], physical_set_sha256=physical_set_sha256(carrier),
        source_policy_sha256=digest(policy),
        source_windows=dict(activity_since_ms=activity['since_ms'],activity_until_ms=activity['until_ms'],
            funding_since_ms=funding['since_ms'],funding_until_ms=funding['until_ms'],
            observation_lower_ms=observation['observation_lower_ms'],observation_upper_ms=observation['observation_upper_ms']),
        activity_facts_sha256=activity['facts_sha256'],funding_facts_sha256=funding['facts_sha256'],
        initial_bookings_sha256=snapshot['bookings_sha256'],initial_events_sha256=snapshot['events_sha256'],
        original_contracts=carrier['original_contracts'],remaining_contracts=carrier['remaining_contracts'],
        contract_size=carrier['contract_size'],fragment_count=len(carrier['fragments']),
        payment_count=native_funding_count_data(funding),collector_max_pages=10,collector_page_size=50,collector_max_bytes=8388608)
    if funding.get('schema_version')==3:
        header.update(header_abi_version=2,collector_max_pages=None,collector_max_bytes=None)
    return header


def _native_inventory(activity, carrier, identity):
    """Project every already validated real DealTime fill; no fragment rejoin."""
    orders = {row['order_id']:row for row in activity['orders']}
    deals = []
    for fill in activity['fills']:
        order = orders[fill['order_id']]
        deals.append(dict(deal_id=fill['fill_id'],order_id=fill['order_id'],
            client_order_id=order['client_order_id'],entry_id=identity['entry_id'],
            position_id=identity['position_id'],symbol=identity['symbol'],
            side='entry' if fill['side']==1 else 'close',quantity=fill['contracts'],
            time_basis='native_deal_time',time_ms=[fill['timestamp_ms'],fill['timestamp_ms']],
            source_refs=list(dict.fromkeys((fill['native_row_sha256'],fill['order_row_sha256'],activity['facts_sha256'])))))
    consumers = []
    for fragment in carrier['fragments']:
        owned = [row for row in deals if row['order_id']==fragment['order_id']]
        amount = sum((decimal_fraction(row['quantity'],positive=True) for row in owned),Fraction(0))
        if not owned:
            raise ValueError('validated physical consumer lost its native deals')
        # Finite-decimal native operands are preserved; never infer from partial %.
        with localcontext() as context:
            context.prec=512
            quantity=_text(sum((Decimal(row['quantity']) for row in owned),Decimal(0)))
        if decimal_fraction(quantity) != amount:
            raise ValueError('native consumer amount lost exactness')
        consumers.append(dict(consumer_id=fragment['consumer_id'],entry_id=identity['entry_id'],
            order_id=fragment['order_id'],client_order_id=fragment['client_id'],quantity=quantity,
            deal_ids=[row['deal_id'] for row in owned],source_refs=[fragment['execution_evidence_sha256'],activity['facts_sha256']]))
    with localcontext() as context:
        context.prec=512
        entry=_text(sum((Decimal(row['quantity']) for row in deals if row['side']=='entry'),Decimal(0)))
    original=dict(entry_id=identity['entry_id'],position_id=identity['position_id'],symbol=identity['symbol'],
        entry_order_id=identity['order_id'],entry_client_order_id=identity['client_order_id'],
        entry_quantity=entry,remaining_quantity=activity['position']['hold_contracts'],
        contract_size=_text(identity['contract_size']),quantity_step=None,
        source_refs=[identity['identity_sha256'],activity['facts_sha256']])
    return dict(identity=original,deals=deals,consumers=consumers)


def _payment_request(identity,native,funding_hash):
    return dict(event_id=native['event_id'],position_id=identity['position_id'],
        symbol=identity['symbol'],signed_cost=native['cost_usdt'],
        settle_time_ms=native['settle_time_ms'],source_refs=[native['native_row_sha256'],funding_hash])


def _request_common(scope, inventory, identity_hash):
    """Original common R1 operands; source phase may hold this private tree once."""
    from trading.futrend_cash_batch_plan import digest
    return dict(schema=3,scope=deepcopy(scope),**deepcopy(inventory),
        constraints=dict(precedence=[],charge_time=None,charged_quantities=None,valuation=None),
        allocation_basis=dict(weight='charged_contracts',homogeneous_linear=True,source_refs=[digest(CONTRACT),identity_hash]),
        booked_prefix=[])


def _request(scope, inventory, native, funding_hash, identity_hash, budget):
    return dict(_request_common(scope,inventory,identity_hash),
        payment=_payment_request(inventory['identity'],native,funding_hash),budget=deepcopy(budget))



def allocation_resolution_semantics(result):
    """One closed owner for accounting meaning, excluding availability lineage."""
    return {key:deepcopy(result[key]) for key in ('status','exposure_status','allocation_status',
        'components','unresolved','admissible_families','quantity_step','coupling_semantics','legacy_conflicts')}


# Immutable semantic owner registry. Comments/docstrings do not select a new
# math algorithm; executable AST edits require a NEW r2 module/profile, while
# existing r1 remains installed and readable. Never overwrite/retag r1 records.
_CURRENT_REPLAY_PROFILE='funding_allocation_v3_r1'
_REPLAY_PROFILES={
    'funding_allocation_v3_r1':('trading.funding_allocation_v3_r1',
        '51c3c164cb095e31555dfa2f15cecaed272c8a8aba161fccdb594b263b727bf0')}
_HISTORICAL_PROTOTYPE_SOURCE='06f3f895dba8c7ff1934ab4a295d770acf9c95bbed045b71f040cda87bdfa6bf'
_RESOLVER_FUNCTIONS=('authority_flags','shape','token','native_id','refs',
    'decimal_fraction','rational','pack','_integer','_interval','_value_bounds',
    '_validate','_charged_allowed','_flow_extreme','_family','resolve_allocation_v3')



def _semantic_source_ast(raw,path):
    import ast
    from hashlib import sha256
    class WithoutDocumentation(ast.NodeTransformer):
        def visit(self,node):
            node=super().visit(node)
            if (isinstance(node,(ast.Module,ast.FunctionDef,ast.AsyncFunctionDef,ast.ClassDef))
                    and node.body and isinstance(node.body[0],ast.Expr)
                    and isinstance(node.body[0].value,ast.Constant)
                    and type(node.body[0].value.value) is str):
                node.body=node.body[1:]
            return node
    tree=WithoutDocumentation().visit(ast.parse(raw,filename=str(path)))
    return sha256(ast.dump(tree,annotate_fields=True,include_attributes=False).encode('utf8')).hexdigest()


def _plain_defaults_same(actual,expected):
    if expected is None:return actual is None
    if type(actual) is not type(expected):return False
    if type(expected) is tuple:
        return len(actual)==len(expected) and all(type(a) is type(b) and a==b for a,b in zip(actual,expected))
    if type(expected) is dict:
        if any(type(k) is not str for k in actual):return False
        return set(actual)==set(expected) and all(type(actual[k]) is type(v) and actual[k]==v for k,v in expected.items())
    return False


class _ClosedResolverBinding:
    """Source-checked own helpers/constants/import owners, not native authority."""
    def __init__(self,module,functions,constants,imports,backend,profile,ast_sha,raw_sha):
        from trading.futrend_cash_batch_plan import digest
        self.module=module;self.functions=functions;self.constants=constants;self.imports=imports
        self.backend=backend;self.profile=profile;self.raw_sha256=raw_sha
        self.sha256=digest(dict(schema=1,kind='closed_immutable_rational_owner_v1',
            profile=profile,semantic_source_ast_sha256=ast_sha))
        self.exception=module._BudgetExhausted

    def matches(self,function):
        from types import FunctionType
        import builtins
        m=self.module;ns=vars(m)
        allowed=set(_RESOLVER_FUNCTIONS)|set(self.constants)|set(self.imports)|{
            '_BudgetExhausted','__name__','__doc__','__package__','__loader__',
            '__spec__','__file__','__cached__','__builtins__'}
        if set(ns)-allowed or ns.get('__builtins__') is not vars(builtins):return False
        if function is not ns.get('resolve_allocation_v3'):return False
        for name,expected in self.constants.items():
            actual=ns.get(name)
            if type(expected) is tuple:
                if not _plain_defaults_same(actual,expected):return False
            elif type(actual) is not type(expected) or actual!=expected:return False
        for name,(fn,code,defaults,kwdefaults) in self.functions.items():
            actual=ns.get(name)
            if (actual is not fn or type(fn) is not FunctionType or fn.__code__ is not code
                    or fn.__globals__ is not ns or fn.__closure__ is not None
                    or not _plain_defaults_same(fn.__defaults__,defaults) or not _plain_defaults_same(fn.__kwdefaults__,kwdefaults)):return False
        for name,value in self.imports.items():
            if ns.get(name) is not value:return False
        # Explicit canonical import owners and used direct backend callables.
        import decimal,fractions,hashlib,json,re
        if (ns['Decimal'] is not decimal.Decimal or ns['Fraction'] is not fractions.Fraction
                or ns['hashlib'] is not hashlib or ns['json'] is not json or ns['re'] is not re):return False
        for module,name,fn,code,defaults,kwdefaults in self.backend:
            actual=getattr(module,name,None)
            if actual is not fn or getattr(actual,'__code__',None) is not code or not _plain_defaults_same(getattr(actual,'__defaults__',None),defaults) or not _plain_defaults_same(getattr(actual,'__kwdefaults__',None),kwdefaults):return False
        cls=ns.get('_BudgetExhausted')
        if (cls is not self.exception or type(cls) is not type or cls.__bases__!=(Exception,)
                or cls.__new__ is not Exception.__new__ or cls.__init__ is not Exception.__init__
                or set(vars(cls))-{'__module__','__doc__','__weakref__','__dict__'}):return False
        return True


def _code_matches_fresh_compile(actual,expected):
    """Native code proof after exact metadata/constant types, no foreign EQ."""
    from types import CodeType
    count=0
    integer_fields=('co_argcount','co_posonlyargcount','co_kwonlyargcount','co_nlocals','co_stacksize','co_flags','co_firstlineno')
    string_fields=('co_filename','co_name','co_qualname')
    byte_fields=('co_code','co_linetable','co_exceptiontable')
    name_fields=('co_names','co_varnames','co_freevars','co_cellvars')
    atoms=(type(None),bool,int,float,complex,str,bytes)
    def atom_type(kind):return any(kind is item for item in atoms)
    def plain(a,b,depth=0):
        nonlocal count
        count+=1
        if depth>64 or count>100000 or type(a) is not type(b):return False
        if type(b) is CodeType:
            # Even native CodeType may retain str/bytes subclasses in metadata.
            # Reject every such field BEFORE equality or native CodeType.__eq__.
            for fields,kind in ((integer_fields,int),(string_fields,str),(byte_fields,bytes)):
                for field in fields:
                    if type(getattr(a,field)) is not kind or type(getattr(b,field)) is not kind:return False
            for field in name_fields:
                av,bv=getattr(a,field),getattr(b,field)
                if type(av) is not tuple or type(bv) is not tuple:return False
                if any(type(x) is not str for x in av) or any(type(x) is not str for x in bv):return False
            if not plain(a.co_consts,b.co_consts,depth+1):return False
            for field in integer_fields+string_fields+byte_fields+name_fields:
                if getattr(a,field)!=getattr(b,field):return False
            return a==b
        if type(b) is tuple:
            return len(a)==len(b) and all(plain(x,y,depth+1) for x,y in zip(a,b))
        if type(b) is frozenset:
            return (len(a)==len(b) and all(atom_type(type(x)) for x in a)
                and all(atom_type(type(x)) for x in b)
                and {(type(x),x) for x in a}=={(type(x),x) for x in b})
        return atom_type(type(b)) and a==b
    return type(actual) is CodeType and type(expected) is CodeType and plain(actual,expected)


def _read_compiled_owner(module):
    """Fresh bounded source -> builtin compile DATA; never exec the result."""
    import builtins
    from pathlib import Path
    from types import BuiltinFunctionType,CodeType,ModuleType
    from hashlib import sha256
    if type(module) is not ModuleType:raise ValueError('actual normal module owner required')
    compiler=vars(builtins).get('compile')
    if (type(compiler) is not BuiltinFunctionType or compiler.__module__!='builtins'
            or compiler.__name__!='compile' or compiler.__self__ is not builtins):
        raise ValueError('actual native builtin compile dispatch required')
    path=Path(module.__file__).resolve(strict=True)
    if path.suffix.lower()!='.py' or path.stat().st_size>2097152:
        raise ValueError('bounded whole Python source owner required')
    with path.open('rb') as stream:raw=stream.read(2097153)
    if len(raw)>2097152:raise ValueError('whole source owner exceeds read cap')
    code=compiler(raw,str(path),'exec',dont_inherit=True,optimize=0)
    if type(code) is not CodeType:raise ValueError('native compiled module code required')
    top={}
    for child in code.co_consts:
        if type(child) is CodeType:top.setdefault(child.co_name,[]).append(child)
    return path,raw,top,sha256(raw).hexdigest()


def _resolver_snapshot(profile=None):
    # Every phase reads a new bounded whole-source buffer. No mtime/hash cache.
    from importlib import import_module
    from types import FunctionType
    profile=_CURRENT_REPLAY_PROFILE if profile is None else profile
    if type(profile) is not str or profile not in _REPLAY_PROFILES:
        raise ValueError('unsupported immutable resolver profile; retain DATA, never retag')
    module_name,expected_ast=_REPLAY_PROFILES[profile];module=import_module(module_name)
    function=getattr(module,'resolve_allocation_v3',None)
    path,raw,top,raw_sha=_read_compiled_owner(module)
    if _semantic_source_ast(raw,path)!=expected_ast:
        raise ValueError('immutable resolver semantic owner changed; add a new profile/owner')
    functions={}
    for name in _RESOLVER_FUNCTIONS:
        fn=getattr(module,name,None)
        if (type(fn) is not FunctionType or fn.__module__!=module_name or fn.__qualname__!=name
                or fn.__globals__ is not vars(module) or fn.__closure__ is not None):
            raise ValueError('closed resolver helper owner changed')
        defaults=(0,2**63-1) if name=='_integer' else None
        kwdefaults=({'nonnegative':False,'positive':False} if name=='decimal_fraction' else
            {'positive':False,'nonnegative':False} if name=='_value_bounds' else None)
        if not _plain_defaults_same(fn.__defaults__,defaults) or not _plain_defaults_same(fn.__kwdefaults__,kwdefaults):
            raise ValueError('closed resolver helper defaults changed')
        expected=top.get(name,[])
        if len(expected)!=1 or expected[0].co_qualname!=name or not _code_matches_fresh_compile(fn.__code__,expected[0]):
            raise ValueError('actual helper code differs from fresh native whole-source compile')
        functions[name]=(fn,fn.__code__,defaults,None if kwdefaults is None else dict(kwdefaults))
    import decimal,fractions,hashlib,json,re
    imports=dict(Decimal=decimal.Decimal,Fraction=fractions.Fraction,hashlib=hashlib,json=json,re=re)
    backend=[];backend_sources={}
    for mod,name in ((json,'dumps'),(re,'fullmatch'),(re,'_compile')):
        # One new source buffer per backend module in this PRE/POST phase.
        if mod.__name__ not in backend_sources:backend_sources[mod.__name__]=_read_compiled_owner(mod)
        _,_,codes,_=backend_sources[mod.__name__]
        fn=getattr(mod,name,None);expected=codes.get(name,[])
        if (type(fn) is not FunctionType or fn.__globals__ is not vars(mod)
                or fn.__module__!=mod.__name__ or fn.__qualname__!=name or fn.__closure__ is not None
                or len(expected)!=1 or not _code_matches_fresh_compile(fn.__code__,expected[0])):
            raise ValueError('direct backend differs from fresh native source compile')
        expected_defaults=(0,) if (mod is re and name=='fullmatch') else None
        expected_kw=(dict(skipkeys=False,ensure_ascii=True,check_circular=True,allow_nan=True,
            cls=None,indent=None,separators=None,default=None,sort_keys=False) if mod is json else None)
        if (not _plain_defaults_same(fn.__defaults__,expected_defaults)
                or not _plain_defaults_same(fn.__kwdefaults__,expected_kw)):
            raise ValueError('direct standard backend body/defaults changed')
        backend.append((mod,name,fn,fn.__code__,expected_defaults,expected_kw))
    import _hashlib
    from types import BuiltinFunctionType
    fn=hashlib.sha256
    if fn is not _hashlib.openssl_sha256 or type(fn) is not BuiltinFunctionType:
        raise ValueError('original native hash constructor required')
    backend.append((hashlib,'sha256',fn,None,None,None))
    constants=dict(MAX_DEALS=500,MAX_CONSUMERS=128,MAX_BYTES=8388608,
        MAX_FRONTIER=2048,CHARGE='@charge',OPEN='@open',AUTHORITY_FIELDS=(
        'account_truth_verified','source_authority_verified','original_first_ack_verified',
        'receipt_ack_verified','pit_availability_verified','native_exposure_verified',
        'venue_trade_fee_verified','finance_qualified','training_label_eligible',
        'promotion_eligible','serving_eligible'))
    closed=_ClosedResolverBinding(module,functions,constants,imports,backend,profile,expected_ast,raw_sha)
    if not closed.matches(function):
        raise ValueError('closed immutable resolver globals/helper owner changed')
    return function,closed,dict(resolver_profile=profile,resolver_closure_sha256=closed.sha256)


def _resolver_postimage(function,binding,identity):
    actual,after,current=_resolver_snapshot(identity['resolver_profile'])
    if (actual is not function or not binding.matches(function) or current!=identity
            or after.raw_sha256!=binding.raw_sha256):
        raise ValueError('whole immutable resolver owner changed during DATA replay')


def _replay_context(inventory,facts,identity):
    from trading.futrend_cash_batch_plan import digest
    return dict(schema=2,kind='coupled_resolution_replay_context_v2',
        inventory_sha256=digest(inventory),source_context_sha256=digest(facts),**identity)


def _context_profile(context):
    from trading.futrend_cash_batch_plan import shape,hash_text
    if type(context) is not dict:raise ValueError('closed versioned replay context required')
    if type(context.get('schema')) is int and context['schema']==2:
        shape(context,('schema','kind','inventory_sha256','source_context_sha256','resolver_profile','resolver_closure_sha256'))
        if context['kind']!='coupled_resolution_replay_context_v2':raise ValueError('unknown immutable replay context kind')
        return context['resolver_profile']
    # Historical V3 prototype context is immutable DATA. Its source version is
    # explicitly recognized, but historical function-body/ACK authority is NOT
    # inferred. Recompute with genuine r1 and issue separate replay DATA proof.
    shape(context,('schema','kind','inventory_sha256','source_context_sha256','resolver_body_sha256','resolver_source_sha256'))
    if (type(context['schema']) is not int or context['schema']!=1
            or context['kind']!='coupled_resolution_replay_context_v1'
            or context['resolver_source_sha256']!=_HISTORICAL_PROTOTYPE_SOURCE):
        raise ValueError('unsupported historical replay version; preserve original DATA')
    hash_text(context['resolver_body_sha256'])
    return 'funding_allocation_v3_r1'


def _validate_replay_context(context,inventory_sha,source_sha,identity):
    from trading.futrend_cash_batch_plan import canonical
    profile=_context_profile(context)
    if profile!=identity['resolver_profile'] or context['inventory_sha256']!=inventory_sha or context['source_context_sha256']!=source_sha:
        raise ValueError('complete replay source/inventory/profile changed')
    if context['schema']==2:
        expected=dict(schema=2,kind='coupled_resolution_replay_context_v2',
            inventory_sha256=inventory_sha,source_context_sha256=source_sha,**identity)
        if canonical(context)!=canonical(expected):raise ValueError('immutable closure replay context changed')


def _resolution_ref(request,result,context):
    from trading.futrend_cash_batch_plan import digest
    # The shared complete inventory/source plus this exact work budget reconstruct
    # ALL coupled families. No independent endpoint choice or charged window.
    return dict(schema=1,kind='coupled_resolution_replay_ref_v1',context_sha256=digest(context),
        input_sha256=digest(request),result_sha256=digest(result),
        semantic_sha256=digest(allocation_resolution_semantics(result)),
        status=result['status'],exposure_status=result['exposure_status'],
        allocation_status=result['allocation_status'],unresolved_exact_cost=deepcopy(result['unresolved']['exact_cost']),
        budget_exhaustive=result['budget']['exhaustive'])


def _resolve_ref(request,context,function,binding):
    if not binding.matches(function):raise ValueError('original resolver changed before replay')
    result=function(request)
    if not binding.matches(function):raise ValueError('original resolver changed after replay')
    return _resolution_ref(request,result,context),result


def _validate_ref(value):
    from trading.futrend_cash_batch_plan import shape,hash_text
    shape(value,('schema','kind','context_sha256','input_sha256','result_sha256','semantic_sha256',
        'status','exposure_status','allocation_status','unresolved_exact_cost','budget_exhaustive'))
    if type(value['schema']) is not int or value['schema']!=1 or value['kind']!='coupled_resolution_replay_ref_v1' or type(value['budget_exhaustive']) is not bool:
        raise ValueError('closed versioned coupled replay reference required')
    for key in ('context_sha256','input_sha256','result_sha256','semantic_sha256'):hash_text(value[key])


class _ReplayDataContext:
    """Snapshot-local complete immutable SQL-plan DATA, never a source grant."""
    __slots__=('plan','inventory_sha256','source_context_sha256','native','inputs')

    def __init__(self,plan):
        from trading.futrend_cash_batch_plan import canonical,digest
        canonical(plan,8388608)
        self.plan=plan
        self.inventory_sha256=digest(plan['inventory'])
        self.source_context_sha256=digest(plan['source_facts'])
        self.native={x['event_id']:x for x in plan['source_facts']['funding']['payments']}
        self.inputs={x['event_id']:x for x in plan['resolution_inputs']}
        if (len(self.native)!=len(plan['source_facts']['funding']['payments'])
                or len(self.inputs)!=len(plan['resolution_inputs'])):
            raise ValueError('duplicate immutable replay DATA inventory')


def _prepare_allocation_replay_data(plan):
    # All hashes are derived here from the actual complete plan object, never
    # supplied by a caller as permission. The SQL owner separately admits it.
    return _ReplayDataContext(plan)


def expand_allocation_payment_data(plan,payment,*,_context=None):
    """Reconstruct one full coupled DATA result; this is no plan/source admission.

    SQL callers separately validate the full Plan3 and actual transaction scope.
    This function grants no read/ACK/venue/financial authority to any dictionary.
    """
    from trading.futrend_cash_batch_plan import canonical,shape
    shared=_prepare_allocation_replay_data(plan) if _context is None else _context
    if type(shared) is not _ReplayDataContext or shared.plan is not plan:
        raise ValueError('actual same-plan replay DATA context required')
    context=plan['resolution_context']
    function,binding,identity=_resolver_snapshot(_context_profile(context))
    _validate_replay_context(context,shared.inventory_sha256,shared.source_context_sha256,identity)
    key=payment['native']['event_id']
    actual=shared.native.get(key);x=shared.inputs.get(key)
    if actual is None or canonical(actual)!=canonical(payment['native']):
        raise ValueError('replay payment is not the complete retained native DATA')
    if payment['legacy_locked_event'] is not None:
        if x is not None or payment['resolution'] is not None:raise ValueError('legacy allocations cannot replay')
        _resolver_postimage(function,binding,identity)
        return None
    if x is None:raise ValueError('one closed original replay request required')
    shape(x,('event_id','request_sha256','budget'));_validate_ref(payment['resolution'])
    request=_request(plan['header']['scope'],plan['inventory'],actual,
        plan['source_facts']['funding']['facts_sha256'],plan['source_facts']['entry_identity']['identity_sha256'],x['budget'])
    compact,result=_resolve_ref(request,context,function,binding)
    if compact['input_sha256']!=x['request_sha256'] or canonical(compact)!=canonical(payment['resolution']):
        raise ValueError('coupled replay hash/status/exact remainder/exhaustiveness differs')
    _resolver_postimage(function,binding,identity)
    return result


def _validate_legacy_native_prefix_data(events,native):
    """All retained cash events stay complete and exact; no allocation replay."""
    if type(events)is not list or type(native)is not list or len(events)>500 or len(native)>500:
        raise ValueError('bounded complete original/native event inventories required')
    retained={record['event_id']:record for record in events}
    actual={payment['event_id']:payment for payment in native}
    if len(retained)!=len(events) or len(actual)!=len(native):
        raise ValueError('duplicate original/native event identity')
    if not set(retained)<=set(actual):
        raise ValueError('complete native inventory lost an old event')
    for event_id,old in retained.items():
        payment=actual[event_id]
        if (old['settle_time_ms']!=payment['settle_time_ms'] or old['signed_cost_decimal']!=payment['cost_usdt']
                or old['native_payment_sha256']!=payment['native_row_sha256']):
            raise ValueError('actual old native payment changed')
    return retained


def validate_legacy_snapshot_sequence_data(snapshot, lookup):
    """Validate complete v2 event DATA; SQL/worker still own provenance/CAS."""
    from hashlib import sha256
    from trading.allocation_replay_basis_v1 import iter_legacy_prefix_events_data,_actual_prefix_sequence_lookup
    from trading.futrend_cash_batch_plan import canonical,digest,hash_text,shape
    from trading.futrend_cash_event_schema import validate_event_record
    from trading.native_training_qualification import _origin
    from core import futrend_allocation_sql_v3 as typed_module
    from core.futrend_allocation_sql_v3 import ActualLegacySequenceNodeHashData
    if type(snapshot) is not dict or type(snapshot.get('event_sequence')) is not dict:
        raise ValueError('actual legacy snapshot sequence required')
    lookup=_actual_prefix_sequence_lookup(lookup);seq=snapshot['event_sequence']
    shape(seq,('events_root','events_count','events_sha256','raw_v1_node_sha256'))
    hash_text(seq['events_root']);hash_text(seq['events_sha256']);hash_text(seq['raw_v1_node_sha256'])
    typed_bindings=[]
    for name in ('__init__','update','finish'):
        fn,binding=_origin('core.futrend_allocation_sql_v3','ActualLegacySequenceNodeHashData.'+name)
        if getattr(ActualLegacySequenceNodeHashData,name) is not fn or not binding.matches(fn):
            raise ValueError('actual original typed-prefix owner differs')
        typed_bindings.append((name,fn,fn.__code__,fn.__globals__,binding))
    typed_state=ActualLegacySequenceNodeHashData(seq['events_count'],seq['raw_v1_node_sha256'])
    if lookup.conn.in_transaction:raise ValueError('isolated actual prefix index read required')
    seal=lookup.conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
        'WHERE sequence_root=?',(seq['events_root'],)).fetchone()
    if seal is None or tuple(seal)!=(seq['events_count'],):raise ValueError('actual prefix index seal absent')
    if seq['events_sha256']!=snapshot['events_sha256'] or digest(snapshot['bookings'])!=snapshot['bookings_sha256']:
        raise ValueError('actual original prefix snapshot digest differs')
    identity=snapshot['entry_identity'];scope=snapshot['scope'];scope_sha=digest(scope)
    prefix=dict(schema=2,bookings=snapshot['bookings'],events_count=seq['events_count'],events_root=seq['events_root'])
    h=sha256();h.update(b'[');last=0;count=0
    for event in iter_legacy_prefix_events_data(prefix,lookup):
        validate_event_record(event);record=event['committed_record_id']
        if (type(record) is not int or record<=last or event['scope_sha256']!=scope_sha
                or event['venue']!=scope['venue'] or event['position_id']!=identity['position_id']
                or event['entry_id']!=identity['entry_id'] or event['symbol']!=identity['symbol'].split('/')[0]
                or event['position_type']!='LONG'):
            raise ValueError('actual ordered original prefix subject differs')
        if count:h.update(b',')
        h.update(canonical(event,4096));typed_state.update(event);count+=1;last=record
    h.update(b']')
    if count!=seq['events_count'] or h.hexdigest()!=seq['events_sha256']:
        raise ValueError('actual complete original prefix sequence differs')
    if typed_state.finish()!=seq['raw_v1_node_sha256']:
        raise ValueError('actual original typed-prefix digest differs')
    if (typed_module.ActualLegacySequenceNodeHashData is not ActualLegacySequenceNodeHashData
            or any(getattr(ActualLegacySequenceNodeHashData,name) is not fn or fn.__code__ is not code
                or fn.__globals__ is not glob or not binding.matches(fn)
                for name,fn,code,glob,binding in typed_bindings)):
        raise ValueError('actual original typed-prefix owner changed')
    return True


def _validate_legacy_native_prefix_sequence_data(prefix,native,lookup,expected_sha256,header):
    """Validate every actual v2 event against the complete native inventory."""
    from hashlib import sha256
    from trading.allocation_replay_basis_v1 import iter_legacy_prefix_events_data,_actual_prefix_sequence_lookup
    from trading.futrend_cash_batch_plan import canonical,digest as canonical_digest,hash_text,shape
    from trading.futrend_cash_event_schema import validate_event_record
    lookup=_actual_prefix_sequence_lookup(lookup)
    shape(prefix,('schema','bookings','events_count','events_root'))
    if type(prefix['schema']) is not int or prefix['schema']!=2:
        raise ValueError('closed original sequence required')
    hash_text(expected_sha256)
    if lookup.conn.in_transaction:raise ValueError('isolated actual prefix index read required')
    seal=lookup.conn.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
        'WHERE sequence_root=?',(prefix['events_root'],)).fetchone()
    if seal is None or tuple(seal)!=(prefix['events_count'],):raise ValueError('actual prefix index seal absent')
    if type(native) is list:
        actual={payment['event_id']:payment for payment in native}
        if len(actual)!=len(native):raise ValueError('duplicate actual native event identity')
        get_native=actual.get
    elif type(native) is dict and native.get('schema_version')==3:
        from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
        from trading.allocation_replay_basis_v1 import NodeReader
        seq=native['native_sequence']
        if seq['index_seal_root']!=seq['sequence_root']:raise ValueError('actual native index seal differs')
        def get_native(event_id):
            handle=read_prefix_sequence_event_handle_db(lookup.conn,seq['sequence_root'],seq['event_count'],event_id)
            if handle is None:return None
            value=NodeReader(lookup).value(handle)
            if type(value) is not dict or value.get('event_id')!=event_id:
                raise ValueError('actual indexed native event differs')
            return value
    else:raise ValueError('closed complete native inventory required')
    used=set() if type(native) is list else None
    digest=sha256();digest.update(b'[');last=0;count=0
    for old in iter_legacy_prefix_events_data(prefix,lookup):
        validate_event_record(old)
        if (old['scope_sha256']!=canonical_digest(header['scope']) or old['venue']!=header['scope']['venue']
                or old['position_id']!=header['position_id'] or old['entry_id']!=header['entry_id']
                or old['symbol']!=header['symbol'] or old['position_type']!='LONG'):
            raise ValueError('actual event prefix scope differs')
        record=old['committed_record_id'];event_id=old['event_id']
        payment=get_native(event_id)
        if used is None:
            handle=read_prefix_sequence_event_handle_db(lookup.conn,prefix['events_root'],prefix['events_count'],event_id)
            if handle is None or canonical(NodeReader(lookup).value(handle),4096)!=canonical(old,4096):
                raise ValueError('actual sealed legacy event index differs')
        if type(record) is not int or record<=last or (used is not None and event_id in used) or payment is None:
            raise ValueError('actual ordered legacy/native membership differs')
        if (old['settle_time_ms']!=payment['settle_time_ms'] or old['signed_cost_decimal']!=payment['cost_usdt']
                or old['native_payment_sha256']!=payment['native_row_sha256']):
            raise ValueError('actual old native payment changed')
        if count:digest.update(b',')
        digest.update(canonical(old,4096));count+=1;last=record
        if used is not None:used.add(event_id)
    digest.update(b']')
    if count!=prefix['events_count'] or digest.hexdigest()!=expected_sha256:
        raise ValueError('actual complete legacy event sequence digest differs')
    return True


def _read_terminal_operation_subject_data(funding,scope,lookup):
    """Original immutable Stage subject DATA; current Claim authority stays SQL-owned."""
    from trading.allocation_replay_basis_v1 import _actual_prefix_sequence_lookup
    from trading.native_training_qualification import _origin
    from core import futrend_funding_source_stage_v1 as stage
    actual=_actual_prefix_sequence_lookup(lookup)
    reader,proof=_origin('core.futrend_funding_source_stage_v1','read_actual_funding_operation_subject_db')
    if reader is not stage.read_actual_funding_operation_subject_db or not proof.matches(reader):
        raise ValueError('actual original terminal operation subject reader required')
    result=reader(actual.conn,funding['source_operation_id'],runtime_scope=scope)
    if reader is not stage.read_actual_funding_operation_subject_db or not proof.matches(reader):
        raise ValueError('actual terminal operation subject reader changed')
    return result


def _validate_terminal_source_binding_data(binding,facts,header,fragments,lookup):
    """Explicit Terminal3 DATA and original persisted Stage3 subject, never an OPEN alias."""
    from trading.futrend_cash_batch_plan import canonical,digest,shape,hash_text,integer
    shape(binding,('schema','kind','subject_kind','snapshot_subject_sha256','operation_subject_sha256',
        'claim_sha256','carrier_sha256','prefix_epoch','schema_cookie','event_sequence'))
    if (type(binding['schema']) is not int or binding['schema']!=1
            or binding['kind']!='actual_terminal_snapshot3_source_binding_v1'
            or binding['subject_kind']!='terminal_claim_v1'
            or facts['funding'].get('schema_version')!=3 or header.get('header_abi_version')!=2
            or header['remaining_contracts']!=0 or not fragments):
        raise ValueError('explicit complete terminal Source20 subject required')
    for key in ('snapshot_subject_sha256','operation_subject_sha256','claim_sha256','carrier_sha256'):
        hash_text(binding[key])
    integer(binding['prefix_epoch'],1);integer(binding['schema_cookie'],0)
    seq=binding['event_sequence'];shape(seq,('events_root','events_count','events_sha256','raw_v1_node_sha256'))
    for key in ('events_root','events_sha256','raw_v1_node_sha256'):hash_text(seq[key])
    integer(seq['events_count'],0,2**63-1)
    if seq['events_sha256']!=header['initial_events_sha256']:
        raise ValueError('terminal source event sequence differs')
    operation=_read_terminal_operation_subject_data(facts['funding'],header['scope'],lookup)
    preimage=operation['preimage'];identity=facts['entry_identity']
    if (operation['operation_id']!=facts['funding']['source_operation_id']
            or operation['scope_sha256']!=digest(header['scope'])
            or operation['entry_id']!=header['entry_id'] or operation['position_id']!=header['position_id']
            or operation['closed_anchor_id'] is not None or operation['native_anchor_membership'] is not None
            or type(preimage.get('schema')) is not int or preimage['schema']!=3
            or preimage.get('kind')!='original_native_funding_query_subject_v3'
            or preimage.get('subject_kind')!='terminal_claim_v1' or preimage['anchor_raw'] is not None
            or canonical(preimage['identity'])!=canonical(identity)
            or preimage['snapshot_subject_sha256']!=binding['snapshot_subject_sha256']
            or operation['subject_sha256']!=binding['operation_subject_sha256']
            or preimage['prefix_epoch']!=binding['prefix_epoch'] or preimage['schema_cookie']!=binding['schema_cookie']):
        raise ValueError('actual persisted terminal operation subject differs')
    closes=[fill['timestamp_ms'] for fill in facts['activity']['fills'] if fill['side']!=1]
    if not closes or header['source_windows']['funding_until_ms']<max(closes):
        raise ValueError('terminal funding source does not cover the final actual native close fill')
    return True


def _terminal_snapshot_binding_data(snapshot,funding,lookup):
    """Capture a genuine Terminal3 snapshot and its actual immutable query operation."""
    from trading.futrend_cash_batch_plan import canonical,digest,shape
    from trading.futures_physical_close_pending import FIELD
    from trading.native_training_qualification import _origin
    from core import futrend_funding_source_stage_v1 as stage
    shape(snapshot,('schema','kind','scope','entry_identity','claim','row','carrier','claim_sha256',
        'carrier_sha256','bookings','bookings_sha256','events_sha256','event_sequence','prefix_epoch','schema_cookie'))
    row,carrier=snapshot['row'],snapshot['carrier']
    if (type(snapshot['schema']) is not int or snapshot['schema']!=3
            or snapshot['kind']!='original_futrend_terminal_cash_sql_snapshot_v3'
            or carrier['batch'] is not None or carrier['remaining_contracts']!=0 or not carrier['fragments']
            or row.get('verified_flat_pending_accounting') is not True
            or canonical(row.get(FIELD))!=canonical(carrier)
            or any(row.get(key) is not None for key in ('futrend_exit_reporting_v1',
                'partial_exit_client_order_id','full_exit_client_order_id')) or row.get('accounting_pending_partials')
            or digest(snapshot['claim'])!=snapshot['claim_sha256'] or digest(carrier)!=snapshot['carrier_sha256']
            or digest(snapshot['bookings'])!=snapshot['bookings_sha256']):
        raise ValueError('actual batchless terminal physical/Claim snapshot required')
    operation=_read_terminal_operation_subject_data(funding,snapshot['scope'],lookup)
    subject,proof=_origin('core.futrend_funding_source_stage_v1','source_snapshot_subject_sha256_data')
    if subject is not stage.source_snapshot_subject_sha256_data or not proof.matches(subject):
        raise ValueError('actual original quote-independent subject owner required')
    snapshot_subject_sha256=subject(snapshot)
    if subject is not stage.source_snapshot_subject_sha256_data or not proof.matches(subject):
        raise ValueError('actual original terminal subject owner changed')
    if operation['preimage']['snapshot_subject_sha256']!=snapshot_subject_sha256:
        raise ValueError('actual terminal snapshot differs from collected query subject')
    return dict(schema=1,kind='actual_terminal_snapshot3_source_binding_v1',subject_kind='terminal_claim_v1',
        snapshot_subject_sha256=snapshot_subject_sha256,operation_subject_sha256=operation['subject_sha256'],
        claim_sha256=snapshot['claim_sha256'],carrier_sha256=snapshot['carrier_sha256'],
        prefix_epoch=snapshot['prefix_epoch'],schema_cookie=snapshot['schema_cookie'],
        event_sequence=deepcopy(snapshot['event_sequence']))


def _validate_closed_source_binding_data(binding,facts,header,fragments,lookup):
    """NativeClosed4 subject DATA; no Claim, source admission or receipt grant."""
    from trading.futrend_cash_batch_plan import canonical,digest,shape,hash_text,integer
    shape(binding,('schema','kind','subject_kind','anchor_id','anchor_payload_sha256','publication_sha256',
        'snapshot_subject_sha256','operation_subject_sha256','prefix_epoch','schema_cookie','event_sequence'))
    if (type(binding['schema']) is not int or binding['schema']!=1
            or binding['kind']!='actual_native_closed4_source_binding_v1'
            or binding['subject_kind']!='native_terminal_anchor_v1'
            or facts['funding'].get('schema_version')!=3 or header.get('header_abi_version')!=2
            or header['remaining_contracts']!=0 or not fragments):
        raise ValueError('explicit complete NativeClosed4 source subject required')
    integer(binding['anchor_id'],1);integer(binding['prefix_epoch'],1);integer(binding['schema_cookie'],0)
    for key in ('anchor_payload_sha256','publication_sha256','snapshot_subject_sha256','operation_subject_sha256'):
        hash_text(binding[key])
    sequence=binding['event_sequence']
    shape(sequence,('events_root','events_count','events_sha256','raw_v1_node_sha256'))
    for key in ('events_root','events_sha256','raw_v1_node_sha256'):hash_text(sequence[key])
    integer(sequence['events_count'],0,2**63-1)
    if sequence['events_sha256']!=header['initial_events_sha256']:
        raise ValueError('actual NativeClosed4 source event sequence differs')
    # This existing operation reader is generic immutable Stage DATA. It creates
    # neither a TerminalClaim nor a replacement current SQL/State preimage.
    operation=_read_terminal_operation_subject_data(facts['funding'],header['scope'],lookup)
    subject=operation['preimage'];anchor=subject.get('anchor_raw')
    if (operation['operation_id']!=facts['funding']['source_operation_id']
            or operation['scope_sha256']!=digest(header['scope'])
            or operation['entry_id']!=header['entry_id'] or operation['position_id']!=header['position_id']
            or operation['closed_anchor_id'] is not None
            or operation['native_anchor_membership']!=dict(anchor_id=binding['anchor_id'],
                anchor_payload_sha256=binding['anchor_payload_sha256'])
            or type(subject.get('schema')) is not int or subject['schema']!=3
            or subject.get('kind')!='original_native_funding_query_subject_v3'
            or subject.get('subject_kind')!='native_terminal_anchor_v1'
            or type(anchor) is not list or len(anchor)!=7
            or tuple(anchor[:6])!=(binding['anchor_id'],digest(header['scope']),header['entry_id'],
                header['position_id'],header['symbol'],binding['anchor_payload_sha256'])
            or canonical(subject['identity'])!=canonical(facts['entry_identity'])
            or subject['snapshot_subject_sha256']!=binding['snapshot_subject_sha256']
            or operation['subject_sha256']!=binding['operation_subject_sha256']
            or subject['prefix_epoch']!=binding['prefix_epoch'] or subject['schema_cookie']!=binding['schema_cookie']):
        raise ValueError('actual persisted NativeClosed4 operation subject differs')
    # The publication key is part of the actual immutable anchor body, rather
    # than an independently caller-chosen extra next to its payload hash.
    import json
    from core import futrend_native_terminal_v1 as terminal
    from trading.native_training_qualification import _origin
    blob=anchor[6];shape(blob,('kind','value'))
    if (blob['kind']!='original_native_anchor_sql_blob_utf8_v1' or type(blob['value']) is not str
            or not 0<len(blob['value'].encode('utf8'))<=32768):
        raise ValueError('actual bounded native anchor SQL-body operand required')
    validator,validator_proof=_origin('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data')
    if validator is not terminal.validate_native_terminal_anchor_data or not validator_proof.matches(validator):
        raise ValueError('actual original native anchor validator required')
    anchored=validator(json.loads(blob['value']))
    if (canonical(anchored,32768).decode('utf8')!=blob['value']
            or anchored['anchor_payload_sha256']!=binding['anchor_payload_sha256']
            or anchored['publication_sha256']!=binding['publication_sha256']
            or anchored['scope_sha256']!=digest(header['scope']) or anchored['entry_id']!=header['entry_id']
            or anchored['position_id']!=header['position_id'] or anchored['symbol']!=header['symbol']
            or anchored['terminal_physical_revision']!=header['physical_revision']
            or anchored['physical_set_sha256']!=header['physical_set_sha256']
            or not validator_proof.matches(validator)):
        raise ValueError('actual source publication/physical anchor differs')
    # Revalidation is also used on independently supplied persisted source30
    # DATA. Read the actual anchored Publication producer instead of rebuilding
    # a carrier from caller fragments and trusting its copied header digest.
    from trading.allocation_replay_basis_v1 import _actual_prefix_sequence_lookup
    from trading.futures_physical_close_pending import FIELD,validate_physical_pending
    from core import futrend_cash_publication_sql_v1 as publication
    actual=_actual_prefix_sequence_lookup(lookup)
    factory,factory_proof=_origin('core.futrend_cash_publication_sql_v1','_prepare_certified_totals_db')
    physical_validator,physical_proof=_origin('trading.futures_physical_close_pending','validate_physical_pending')
    if (factory is not publication._prepare_certified_totals_db or not factory_proof.matches(factory)
            or physical_validator is not validate_physical_pending or not physical_proof.matches(physical_validator)):
        raise ValueError('actual original closed publication producer reader required')
    original=factory(actual.conn,binding['publication_sha256']).data
    original_header=original['header'];producer=original_header['producer_row']
    actual_carrier=physical_validator(producer[FIELD],row=producer,bot_name='FUTREND',mode_is_sim=False,
        symbol=header['symbol'],runtime_scope=header['scope'])
    if (original['summary']['publication_sha256']!=binding['publication_sha256']
            or original_header['scope']!=header['scope'] or original_header['entry_id']!=header['entry_id']
            or original_header['position_id']!=header['position_id'] or original_header['symbol']!=header['symbol']
            or original_header['physical_revision']!=header['physical_revision']
            or original_header['physical_set_sha256']!=header['physical_set_sha256']
            or canonical(actual_carrier['fragments'])!=canonical(fragments)
            or any(actual_carrier[key]!=header[key] for key in ('original_contracts','remaining_contracts','contract_size','buy_time'))
            or actual_carrier['revision']!=header['base_carrier_revision']
            or not factory_proof.matches(factory) or not physical_proof.matches(physical_validator)):
        raise ValueError('actual anchored publication physical producer differs from source30')
    closes=[fill['timestamp_ms'] for fill in facts['activity']['fills'] if fill['side']!=1]
    if not closes or header['source_windows']['funding_until_ms']<max(max(closes),anchored['final_native_fill_ms']):
        raise ValueError('closed funding source does not cover the final actual native close fill')
    return True


def _closed_snapshot_binding_data(snapshot,funding,lookup):
    """Bind genuine immutable anchor and historical Stage operation, without a Claim."""
    from trading.futrend_cash_batch_plan import canonical,digest,shape,integer
    from trading.native_training_qualification import _origin
    from core import futrend_funding_source_stage_v1 as stage
    from core import futrend_native_terminal_v1 as terminal
    shape(snapshot,('schema','kind','scope','anchor','entry_identity','producer_row','bookings',
        'bookings_sha256','events_sha256','event_sequence','prefix_epoch','schema_cookie'))
    if (type(snapshot['schema']) is not int or snapshot['schema']!=4
            or snapshot['kind']!='actual_futrend_native_closed_cash_source_snapshot_v1'):
        raise ValueError('explicit actual immutable NativeClosed4 snapshot required')
    record=snapshot['anchor'];integer(record['anchor_id'],1)
    validator,validator_proof=_origin('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data')
    subject,subject_proof=_origin('core.futrend_funding_source_stage_v1','source_snapshot_subject_sha256_data')
    if (validator is not terminal.validate_native_terminal_anchor_data or not validator_proof.matches(validator)
            or subject is not stage.source_snapshot_subject_sha256_data or not subject_proof.matches(subject)):
        raise ValueError('actual original closed anchor/subject owners required')
    anchor=validator({key:value for key,value in record.items() if key!='anchor_id'})
    if (anchor['scope_sha256']!=digest(snapshot['scope'])
            or canonical(anchor['entry_identity'])!=canonical(snapshot['entry_identity'])
            or anchor['bookings_sha256']!=snapshot['bookings_sha256']
            or digest(snapshot['bookings'])!=snapshot['bookings_sha256']
            or snapshot['event_sequence']['events_sha256']!=snapshot['events_sha256']):
        raise ValueError('actual closed snapshot anchor/booking identity differs')
    operation=_read_terminal_operation_subject_data(funding,snapshot['scope'],lookup)
    snapshot_subject=subject(snapshot)
    if operation['preimage']['snapshot_subject_sha256']!=snapshot_subject:
        raise ValueError('actual closed snapshot differs from the collected operation subject')
    if not validator_proof.matches(validator) or not subject_proof.matches(subject):
        raise ValueError('actual original closed snapshot owners changed')
    return dict(schema=1,kind='actual_native_closed4_source_binding_v1',subject_kind='native_terminal_anchor_v1',
        anchor_id=record['anchor_id'],anchor_payload_sha256=anchor['anchor_payload_sha256'],
        publication_sha256=anchor['publication_sha256'],snapshot_subject_sha256=snapshot_subject,
        operation_subject_sha256=operation['subject_sha256'],prefix_epoch=snapshot['prefix_epoch'],
        schema_cookie=snapshot['schema_cookie'],event_sequence=deepcopy(snapshot['event_sequence']))


def _prepare_closed_allocation_source_data(prepared,*,prefix_lookup):
    """Closed4 source DATA from the actual published producer, never fake OPEN state."""
    from trading.futrend_cash_batch_plan import canonical,bind_activity_fragment_executions,physical_set_sha256
    from trading.futrend_cash_policy import capture_futrend_cash_policy_descriptor
    from trading.futures_physical_close_pending import FIELD,validate_physical_pending
    if (type(prepared) is not dict or prepared.get('status')!='closed_sources_ready'
            or prepared.get('kind')!='actual_native_closed_ready_sources_v1'):
        raise ValueError('actual complete closed source preparation required')
    canonical(prepared,8388608)
    snapshot=prepared['snapshot'];observation=prepared['source_observation'];row=prepared['producer_row']
    identity=snapshot['entry_identity'];scope=snapshot['scope'];symbol=identity['symbol'].split('/')[0]
    if canonical(row)!=canonical(snapshot['producer_row']):
        raise ValueError('actual historical closed publication producer differs')
    carrier=validate_physical_pending(row[FIELD],row=row,bot_name='FUTREND',mode_is_sim=False,
        symbol=symbol,runtime_scope=scope)
    anchor=snapshot['anchor']
    if (carrier['batch'] is not None or carrier['remaining_contracts']!=0 or not carrier['fragments']
            or carrier['entry_id']!=anchor['entry_id'] or carrier['physical_revision']!=anchor['terminal_physical_revision']
            or physical_set_sha256(carrier)!=anchor['physical_set_sha256']
            or type(observation) is not dict or type(observation.get('schema')) is not int or observation['schema']!=3
            or observation.get('status')!='native_funding_stream_step'
            or observation.get('kind')!='original_futrend_native_closed_cash_source_facts_v1'
            or observation.get('scope')!=scope or observation.get('entry_id')!=identity['entry_id']
            or observation.get('entry_identity_sha256')!=identity['identity_sha256']
            or observation.get('anchor_id')!=anchor['anchor_id']
            or observation.get('anchor_payload_sha256')!=anchor['anchor_payload_sha256']
            or observation.get('snapshot_bookings_sha256')!=snapshot['bookings_sha256']
            or observation.get('snapshot_events_sha256')!=snapshot['events_sha256']):
        raise ValueError('actual closed physical/source subject differs')
    activity=observation['activity'];funding=observation['funding']
    if (type(activity.get('schema_version')) is not int or activity['schema_version']!=2
            or type(funding.get('schema_version')) is not int or funding['schema_version']!=3
            or funding.get('status')!='complete' or observation.get('native_funding_sequence')!=funding):
        raise ValueError('actual complete DealTime2/native sequence3 required')
    executions=bind_activity_fragment_executions(activity,carrier=carrier,identity=identity)
    if canonical(executions)!=canonical(prepared['execution_facts']):
        raise ValueError('actual closed execution inventory differs')
    policy=capture_futrend_cash_policy_descriptor(activity_version=2,native_sequence=True)
    header=_source_header(snapshot,observation,identity,carrier,policy)
    header['closed_snapshot_binding']=_closed_snapshot_binding_data(snapshot,funding,prefix_lookup)
    if header['source_windows']['funding_until_ms']<anchor['final_native_fill_ms']:
        raise ValueError('actual funding window does not cover anchored terminal native fill')
    facts=dict(activity=deepcopy(activity),funding=deepcopy(funding),entry_identity=deepcopy(identity),source_policy=policy)
    with localcontext() as context:
        context.prec=512
        _validate_actual_sequence_source_data(facts,header,carrier['fragments'],prefix_lookup)
    sequence=snapshot['event_sequence']
    prefix=dict(schema=2,bookings=snapshot['bookings'],events_count=sequence['events_count'],events_root=sequence['events_root'])
    _validate_legacy_native_prefix_sequence_data(prefix,funding,prefix_lookup,snapshot['events_sha256'],header)
    return dict(snapshot=snapshot,identity=identity,scope=scope,carrier=carrier,funding=funding,
        source_header=header,facts=facts,inventory=_native_inventory(activity,carrier,identity))


def build_closed_source_plan_v30(prepared,*,prefix_lookup):
    """Explicit claimless source DATA; original R1/SQL owners must still admit it."""
    from trading.futrend_cash_batch_plan import digest
    shared=_prepare_closed_allocation_source_data(prepared,prefix_lookup=prefix_lookup)
    snapshot=shared['snapshot'];carrier=shared['carrier'];sequence=snapshot['event_sequence']
    header=dict(shared['source_header'],schema=30,source_schema=2,allocation_contract_sha256=digest(CONTRACT),
        legacy_cohort=bool(snapshot['bookings'] or sequence['events_count']))
    function,binding,version=_resolver_snapshot()
    replay_policy=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
        budget=dict(max_states=max(1,100000//max(1,header['payment_count'])),max_paths=10000,max_vectors=1024))
    value=dict(header=header,kind='native_closed_shared_source_plan_v30',source_facts=shared['facts'],
        inventory=shared['inventory'],fragments=deepcopy(carrier['fragments']),
        legacy_prefix=dict(schema=2,bookings=deepcopy(snapshot['bookings']),events_count=sequence['events_count'],events_root=sequence['events_root']),
        allocation_contract=deepcopy(CONTRACT),replay_policy=replay_policy,
        publication=dict(status='unprojected_closed_source_replay_data_only',writable=False,cash_effect_applied=False),
        authority_flags=authority_flags())
    _resolver_postimage(function,binding,version)
    return validate_closed_source_plan_v30(value,prefix_lookup=prefix_lookup)


def validate_closed_source_plan_v30(value,*,prefix_lookup):
    from trading.futrend_cash_batch_plan import canonical,shape
    shape(value,('header','kind','source_facts','inventory','fragments','legacy_prefix','allocation_contract','replay_policy','publication','authority_flags'))
    canonical(value,8388608);flags=value['authority_flags']
    shape(value['publication'],('status','writable','cash_effect_applied'))
    if (value['kind']!='native_closed_shared_source_plan_v30' or type(flags) is not dict
            or set(flags)!=set(authority_flags()) or any(flag is not False for flag in flags.values())
            or value['publication']['status']!='unprojected_closed_source_replay_data_only'
            or value['publication']['writable'] is not False or value['publication']['cash_effect_applied'] is not False):
        raise ValueError('closed source30 DATA-only contract required')
    _validate_allocation_source_basis(value,expected_schema=30,prefix_lookup=prefix_lookup)
    policy=value['replay_policy'];shape(policy,('schema','kind','resolver_profile','resolver_closure_sha256','budget'))
    function,binding,version=_resolver_snapshot(policy['resolver_profile'])
    expected=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
        budget=dict(max_states=max(1,100000//max(1,value['header']['payment_count'])),max_paths=10000,max_vectors=1024))
    if canonical(policy)!=canonical(expected):raise ValueError('actual closed original R1 profile/budget differs')
    _resolver_postimage(function,binding,version)
    return deepcopy(value)


def read_closed_source30_selected_event_data(value,event_index,*,prefix_lookup):
    """Bind one real immutable Source30 member to its original R1 request.

    Full source admission remains the genuine actor's responsibility. This
    reader checks the stored subject, original common operands and selected
    sealed ordinal; it never replays all earlier native funding events.
    """
    from trading.futrend_cash_batch_plan import canonical,digest,shape,HEADER_FIELDS,_validate_source_common
    from trading.allocation_replay_basis_v1 import (_actual_prefix_sequence_lookup,NodeReader,
        native_funding_count_data,prefix_sequence_item_handle_data,_selected_prefix_event_data)
    from core.futrend_allocation_dag_sql_v1 import read_prefix_sequence_event_handle_db
    from core.futrend_funding_source_stage_v1 import validate_actual_funding_sequence_db
    shape(value,('header','kind','source_facts','inventory','fragments','legacy_prefix',
        'allocation_contract','replay_policy','publication','authority_flags'))
    h=value['header'];facts=value['source_facts'];funding=facts['funding']
    shape(h,HEADER_FIELDS | {'source_schema','allocation_contract_sha256','legacy_cohort',
        'header_abi_version','closed_snapshot_binding'})
    if (value['kind']!='native_closed_shared_source_plan_v30' or type(h['schema']) is not int or h['schema']!=30
            or type(h['source_schema']) is not int or h['source_schema']!=2 or h['header_abi_version']!=2
            or canonical(value['allocation_contract'])!=canonical(CONTRACT)
            or h['allocation_contract_sha256']!=digest(CONTRACT)
            or value['publication']!=dict(status='unprojected_closed_source_replay_data_only',writable=False,cash_effect_applied=False)
            or type(value['authority_flags']) is not dict or set(value['authority_flags'])!=set(authority_flags())
            or any(flag is not False for flag in value['authority_flags'].values())):
        raise ValueError('actual immutable closed Source30 DATA required')
    lookup=_actual_prefix_sequence_lookup(prefix_lookup)
    original={key:deepcopy(h[key]) for key in HEADER_FIELDS};original['schema']=2
    original['header_abi_version']=2
    validate_actual_funding_sequence_db(lookup.conn,funding,scope=h['scope'],identity=facts['entry_identity'],
        window=dict(since_ms=funding['since_ms'],until_ms=funding['until_ms'],page_size=50))
    if (funding['facts_sha256']!=h['funding_facts_sha256']
            or funding['since_ms']!=h['source_windows']['funding_since_ms']
            or funding['until_ms']!=h['source_windows']['funding_until_ms']):
        raise ValueError('actual closed funding/header facts and window differ')
    _validate_closed_source_binding_data(h['closed_snapshot_binding'],facts,original,value['fragments'],lookup)
    _validate_source_common(facts,original,value['fragments'])
    prefix=value['legacy_prefix'];binding=h['closed_snapshot_binding'];seq=binding['event_sequence']
    if (type(prefix) is not dict or set(prefix)!={'schema','bookings','events_count','events_root'}
            or type(prefix['schema']) is not int or prefix['schema']!=2
            or prefix['events_count']!=seq['events_count'] or prefix['events_root']!=seq['events_root']
            or digest(prefix['bookings'])!=h['initial_bookings_sha256']
            or type(h['legacy_cohort']) is not bool or h['legacy_cohort'] is not bool(prefix['bookings'] or prefix['events_count'])):
        raise ValueError('actual closed source retained prefix differs')
    carrier=dict(entry_id=h['entry_id'],symbol=facts['entry_identity']['symbol'],position_type='LONG',
        contract_size=h['contract_size'],original_contracts=h['original_contracts'],
        remaining_contracts=h['remaining_contracts'],fragments=value['fragments'])
    inventory=_native_inventory(facts['activity'],carrier,facts['entry_identity'])
    if canonical(inventory)!=canonical(value['inventory']):
        raise ValueError('actual original closed common inventory differs')
    count=native_funding_count_data(funding)
    if count!=h['payment_count']:raise ValueError('actual closed source payment count differs')
    handle=prefix_sequence_item_handle_data(funding['native_sequence']['sequence_root'],count,event_index,lookup)
    native=NodeReader(lookup).value(handle)
    if read_prefix_sequence_event_handle_db(lookup.conn,funding['native_sequence']['sequence_root'],count,native['event_id'])!=handle:
        raise ValueError('actual closed selected native ordinal/index differs')
    locked=_selected_prefix_event_data(prefix,native['event_id'],lookup)
    if locked is not None and (locked['settle_time_ms']!=native['settle_time_ms']
            or locked['signed_cost_decimal']!=native['cost_usdt']
            or locked['native_payment_sha256']!=native['native_row_sha256']):
        raise ValueError('actual retained closed funding event changed')
    policy=value['replay_policy'];shape(policy,('schema','kind','resolver_profile','resolver_closure_sha256','budget'))
    function,resolver,version=_resolver_snapshot(policy['resolver_profile'])
    expected=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
        budget=dict(max_states=max(1,100000//max(1,count)),max_paths=10000,max_vectors=1024))
    if canonical(policy)!=canonical(expected):raise ValueError('actual closed original R1 policy differs')
    request=None if locked is not None else _request(h['scope'],inventory,native,funding['facts_sha256'],
        facts['entry_identity']['identity_sha256'],policy['budget'])
    _resolver_postimage(function,resolver,version)
    return dict(native_index=event_index,native=native,source_input_root=handle['ref'],
        locked=locked,request=request)


def closed_source30_request_phase_data(value,*,prefix_lookup):
    """Actual Source30 validation and original R1 generator, held by Closed25.

    Each selected event is detached DATA; authority comes from the real actor
    frame, committed admission and fresh immutable anchor/source/Head CAS.
    """
    import threading
    from trading.allocation_replay_basis_v1 import NodeWriter
    from trading.futrend_cash_batch_plan import digest
    plan=validate_closed_source_plan_v30(value,prefix_lookup=prefix_lookup)
    token=object();thread=threading.current_thread()
    writer=NodeWriter();source_root=writer.encode(plan)['ref']
    function,binding,version=_resolver_snapshot(plan['replay_policy']['resolver_profile'])
    context=_replay_context(plan['inventory'],plan['source_facts'],version)
    try:
        command=yield dict(schema=1,kind='actual_closed30_request_phase_data_v1',phase_identity=token,
            source_plan_sha256=digest(plan),source_root=source_root,nodes=writer.nodes)
        writer=None
        while True:
            if threading.current_thread() is not thread:raise ValueError('actual closed30 phase thread changed')
            _resolver_postimage(function,binding,version)
            if type(command) is not tuple or len(command) not in (2,3) or command[0] is not token:
                raise ValueError('actual closed30 private phase command required')
            if len(command)==2 and command[1]=='finish':return digest(plan)
            if len(command)!=3 or command[1]!='derive':raise ValueError('actual closed30 phase operation differs')
            selected=read_closed_source30_selected_event_data(plan,command[2],prefix_lookup=prefix_lookup)
            request=selected['request'];result=None
            if request is not None:
                compact,result=_resolve_ref(request,context,function,binding)
            _resolver_postimage(function,binding,version)
            event_writer=NodeWriter()
            packet=dict(selected,result=result,request_root=None if request is None else event_writer.encode(request)['ref'],
                result_root=None if result is None else event_writer.encode(result)['ref'])
            packet['nodes']=event_writer.nodes
            command=yield packet
            packet=None;selected=None;request=None;result=None;event_writer=None
    finally:
        plan=None;context=None;command=None;packet=None;writer=None


def _validate_actual_sequence_source_data(facts,header,fragments,lookup):
    """Revalidate the actual completed SQL source operation and original rules."""
    from trading.allocation_replay_basis_v1 import _actual_prefix_sequence_lookup
    from trading.futrend_cash_batch_plan import _validate_source_common,validate_funding_sequence_data
    from core.futrend_funding_source_stage_v1 import validate_actual_funding_sequence_db
    actual=_actual_prefix_sequence_lookup(lookup);funding=facts['funding']
    window=dict(since_ms=funding['since_ms'],until_ms=funding['until_ms'],page_size=50)
    validate_actual_funding_sequence_db(actual.conn,funding,scope=header['scope'],
        identity=facts['entry_identity'],window=window)
    terminal=header.get('terminal_snapshot_binding');closed=header.get('closed_snapshot_binding')
    if terminal is not None and closed is not None:raise ValueError('ambiguous actual native source subject')
    if terminal is not None:
        _validate_terminal_source_binding_data(terminal,facts,header,fragments,actual)
    elif closed is not None:
        _validate_closed_source_binding_data(closed,facts,header,fragments,actual)
    elif header['remaining_contracts']==0:
        raise ValueError('terminal native sequence requires an explicit actual subject')
    original_header={key:value for key,value in header.items() if key not in ('terminal_snapshot_binding','closed_snapshot_binding')}
    _validate_source_common(facts,original_header,fragments)
    validate_funding_sequence_data(funding,original_header,actual)
    return True


def _prepare_allocation_source_data(prepared, *, prefix_lookup=None):
    from trading.futrend_cash_batch_plan import canonical,bind_activity_fragment_executions,validate_sources
    from trading.futrend_cash_policy import capture_futrend_cash_policy_descriptor
    from trading.futures_physical_close_pending import FIELD,validate_physical_pending
    if type(prepared) is not dict or prepared.get('status')!='sources_ready':
        raise ValueError('complete actual maintenance sources required')
    canonical(prepared,8388608)
    snapshot,observation,row=prepared['snapshot'],prepared['source_observation'],prepared['expected_row']
    streamed=(type(observation) is dict and type(observation.get('schema')) is int and observation['schema']==3
        and observation.get('status')=='native_funding_stream_step')
    if streamed:
        funding=observation.get('funding')
        if (type(funding) is not dict or funding.get('schema_version')!=3 or funding.get('status')!='complete'
                or observation.get('native_funding_sequence')!=funding):
            raise ValueError('actual completed native funding stream required')
    identity=snapshot['entry_identity'];scope=snapshot['scope'];symbol=identity['symbol'].split('/')[0]
    carrier=validate_physical_pending(snapshot['carrier'],row=row,bot_name='FUTREND',mode_is_sim=False,symbol=symbol,runtime_scope=scope)
    if (canonical(row[FIELD])!=canonical(carrier) or not carrier['fragments']
            or (observation['status']!='complete' and not streamed) or observation['scope']!=scope
            or observation['entry_id']!=identity['entry_id'] or observation['entry_identity_sha256']!=identity['identity_sha256']
            or carrier['batch'] is not None and carrier['batch']['commit_ready'] is not None):
        raise ValueError('actual native allocation subject changed or WAL held')
    activity,funding=observation['activity'],observation['funding']
    if (type(activity['schema_version']) is not int or activity['schema_version']!=2
            or type(funding['schema_version']) is not int or funding['schema_version'] not in (2,3)):
        raise ValueError('new allocation requires exact DealTime2 and retained native operands2')
    executions=bind_activity_fragment_executions(activity,carrier=carrier,identity=identity)
    if canonical(executions)!=canonical(prepared['execution_facts']):
        raise ValueError('actual original execution binding differs')
    policy=capture_futrend_cash_policy_descriptor(activity_version=2,native_sequence=funding['schema_version']==3)
    source_header=_source_header(snapshot,observation,identity,carrier,policy)
    facts=dict(activity=deepcopy(activity),funding=deepcopy(funding),entry_identity=deepcopy(identity),source_policy=policy)
    if snapshot.get('schema')==3 or snapshot.get('kind')=='original_futrend_terminal_cash_sql_snapshot_v3':
        if funding['schema_version']!=3 or prefix_lookup is None:
            raise ValueError('actual terminal Source20 requires completed native sequence and SQL prefix')
        source_header['terminal_snapshot_binding']=_terminal_snapshot_binding_data(snapshot,funding,prefix_lookup)
    source_payments=(None if funding['schema_version']==3 else [dict(event_id=p['event_id'],settle_time_ms=p['settle_time_ms'],signed_cost_decimal=p['cost_usdt'],native_payment_sha256=p['native_row_sha256']) for p in funding['payments']])
    # Original source validator owns all scope/page/quantity/execution checks.
    # Its schema2 refers to Activity2; this is not a disguised monetary Plan2.
    with localcontext() as context:
        context.prec=512
        if funding['schema_version']==3:
            if prefix_lookup is None:raise ValueError('actual source sequence SQL lookup required')
            _validate_actual_sequence_source_data(facts,source_header,carrier['fragments'],prefix_lookup)
        else:validate_sources(facts,source_header,carrier['fragments'],source_payments)
    inventory=_native_inventory(activity,carrier,identity)
    if 'event_sequence' in snapshot:
        seq=snapshot['event_sequence']
        prefix=dict(schema=2,bookings=snapshot['bookings'],events_count=seq['events_count'],events_root=seq['events_root'])
        if prefix_lookup is None:raise ValueError('actual sealed prefix sequence lookup required')
        _validate_legacy_native_prefix_sequence_data(prefix,funding if funding['schema_version']==3 else funding['payments'],prefix_lookup,snapshot['events_sha256'],source_header)
    elif funding['schema_version']==3:
        raise ValueError('actual source sequence requires original prefix sequence snapshot')
    else:_validate_legacy_native_prefix_data(snapshot['events'],funding['payments'])
    return dict(snapshot=snapshot,identity=identity,scope=scope,carrier=carrier,funding=funding,
        source_header=source_header,facts=facts,inventory=inventory)


def build_allocation_plan_v3(prepared):
    from trading.futrend_cash_batch_plan import digest
    shared=_prepare_allocation_source_data(prepared)
    snapshot=shared['snapshot'];identity=shared['identity'];scope=shared['scope'];carrier=shared['carrier']
    funding=shared['funding'];source_header=shared['source_header'];facts=shared['facts'];inventory=shared['inventory']
    retained=_validate_legacy_native_prefix_data(snapshot['events'],funding['payments'])
    function,binding,resolver_identity=_resolver_snapshot()
    resolution_context=_replay_context(inventory,facts,resolver_identity)
    payments=[];resolutions=[]
    per_payment_work=max(1,100000//max(1,len(funding['payments'])))
    for native in funding['payments']:
        old=retained.get(native['event_id'])
        if old is not None:
            if (old['settle_time_ms']!=native['settle_time_ms'] or old['signed_cost_decimal']!=native['cost_usdt'] or old['native_payment_sha256']!=native['native_row_sha256']):
                raise ValueError('actual old native payment changed')
            resolution=None
        else:
            # The formula supplies homogeneous contract weighting, never a lot
            # assignment. No nominal settle time or guessed 15s window enters
            # these constraints. Optional V/rate are retained until genuine
            # FairPrice/charged-unit semantics can bind candidate pruning.
            budget=dict(max_states=per_payment_work,max_paths=10000,max_vectors=1024)
            request=_request(scope,inventory,native,funding['facts_sha256'],identity['identity_sha256'],budget)
            resolution,_=_resolve_ref(request,resolution_context,function,binding)
            resolutions.append(dict(event_id=native['event_id'],request_sha256=digest(request),budget=budget))
        payments.append(dict(native=deepcopy(native),legacy_locked_event=deepcopy(old),
            resolution=deepcopy(resolution),native_cash_effect='legacy_unchanged' if old is not None else 'unpublished_native_settlement',
            constraints_status='no_native_exposure_time_or_fair_price_bounds',
            charged_quantity_field_semantics='unqualified; no quantity inferred from spelling'))
    header=dict(source_header,schema=3,source_schema=2,allocation_contract_sha256=digest(CONTRACT),
        legacy_cohort=bool(snapshot['bookings'] or snapshot['events']))
    result=dict(header=header,kind='native_cash_allocation_plan_v3',source_facts=facts,
        inventory=inventory,fragments=deepcopy(carrier['fragments']),payments=payments,
        legacy_prefix=dict(bookings=deepcopy(snapshot['bookings']),events=deepcopy(snapshot['events'])),
        allocation_contract=deepcopy(CONTRACT),resolution_inputs=resolutions,resolution_context=resolution_context,
        publication=dict(status='requires_schema19_and_original_WAL_adapters',writable=False,
            native_cash='one -F at native settlement day',trade_cash='original P plus actual B at original sell day',
            allocation='no independent cash effect',sql_abi=deepcopy(SQL19_ABI),
            table_contracts=deepcopy(SQL19_TABLE_CONTRACTS),heal_source=deepcopy(FAIR_PRICE_HEAL_SOURCE)),authority_flags=authority_flags())
    _resolver_postimage(function,binding,resolver_identity)
    return validate_allocation_plan_v3(result)


def _validate_allocation_source_basis(value,*,expected_schema,prefix_lookup=None):
    from trading.futrend_cash_batch_plan import canonical,digest,shape,HEADER_FIELDS,validate_sources,validate_native_source_header
    from trading.position_activity_v2 import validate_position_activity_v2
    h=value['header'];sequence=value['source_facts']['funding'].get('schema_version')==3
    terminal='terminal_snapshot_binding' in h;closed='closed_snapshot_binding' in h
    shape(h,HEADER_FIELDS | {'source_schema','allocation_contract_sha256','legacy_cohort'} | ({'header_abi_version'} if sequence else set())
        | ({'terminal_snapshot_binding'} if terminal else set()) | ({'closed_snapshot_binding'} if closed else set()))
    if (closed and (expected_schema!=30 or not sequence or terminal)) or (expected_schema==30 and not closed):
        raise ValueError('NativeClosed4 subject belongs only to explicit source30')
    if terminal and (expected_schema!=20 or not sequence):
        raise ValueError('Terminal3 subject belongs only to actual sequence Source20')
    if (type(h['schema']) is not int or h['schema']!=expected_schema or type(h['source_schema']) is not int or h['source_schema']!=2
            or type(h['legacy_cohort']) is not bool or canonical(value['allocation_contract'])!=canonical(CONTRACT)
            or h['allocation_contract_sha256']!=digest(CONTRACT)):
        raise ValueError('closed original native source/contract header differs')
    source=value['source_facts'];activity,funding=source['activity'],source['funding'];identity=source['entry_identity']
    if (type(funding['schema_version']) is not int or funding['schema_version'] not in ((2,3) if expected_schema in (20,30) else (2,))
            or type(activity['schema_version']) is not int or activity['schema_version']!=2):
        raise ValueError('Plan3 must preserve new native operands/DealTime2')
    validate_position_activity_v2(activity,identity=identity)
    if sequence:
        from trading.allocation_replay_basis_v1 import native_funding_count_data
        if prefix_lookup is None or native_funding_count_data(funding)!=h['payment_count']:
            raise ValueError('actual complete native sequence required')
        native=funding
    else:
        native=funding['payments']
        if type(native)is not list or not 0<=len(native)<=500 or len(native)!=h['payment_count']:
            raise ValueError('complete native funding inventory required')
    prefix=value['legacy_prefix']
    if terminal or closed:
        seq=h['terminal_snapshot_binding' if terminal else 'closed_snapshot_binding']['event_sequence']
        if (type(prefix) is not dict or prefix.get('schema')!=2
                or prefix['events_root']!=seq['events_root'] or prefix['events_count']!=seq['events_count']):
            raise ValueError('terminal Source20 cannot replace its collected sealed prefix')
    if type(prefix) is dict and prefix.get('schema')==2 and expected_schema in (20,30):
        if prefix_lookup is None:raise ValueError('actual sealed prefix sequence lookup required')
        _validate_legacy_native_prefix_sequence_data(prefix,native,prefix_lookup,h['initial_events_sha256'],h)
        has_events=bool(prefix['events_count'])
    else:
        shape(prefix,('bookings','events'))
        if sequence:raise ValueError('actual native sequence requires original prefix sequence')
        _validate_legacy_native_prefix_data(prefix['events'],native)
        if digest(prefix['events'])!=h['initial_events_sha256']:raise ValueError('original immutable events changed')
        has_events=bool(prefix['events'])
    if (digest(prefix['bookings'])!=h['initial_bookings_sha256']
            or h['legacy_cohort'] is not bool(prefix['bookings'] or has_events)):
        raise ValueError('original immutable prefixes changed')
    # Source validator remains the sole owner of complete native prefix, scope,
    # pagination and exact physical execution binding. No duplicate join logic.
    native_view=(None if sequence else [dict(event_id=n['event_id'],settle_time_ms=n['settle_time_ms'],
        signed_cost_decimal=n['cost_usdt'],native_payment_sha256=n['native_row_sha256']) for n in native])
    source_header={k:deepcopy(h[k]) for k in HEADER_FIELDS};source_header['schema']=2
    if sequence:
        from trading.futrend_cash_batch_plan import validate_native_sequence_source_header
        source_header['header_abi_version']=h['header_abi_version'];validate_native_sequence_source_header(source_header)
        if terminal:source_header['terminal_snapshot_binding']=deepcopy(h['terminal_snapshot_binding'])
        if closed:source_header['closed_snapshot_binding']=deepcopy(h['closed_snapshot_binding'])
    else:validate_native_source_header(source_header)
    if len(value['fragments'])!=h['fragment_count']:
        raise ValueError('complete physical fragment count differs')
    with localcontext() as context:
        context.prec=512
        if sequence:_validate_actual_sequence_source_data(source,source_header,value['fragments'],prefix_lookup)
        else:validate_sources(source,source_header,value['fragments'],native_view)
    carrier_view=dict(entry_id=h['entry_id'],symbol=identity['symbol'],position_type='LONG',
        contract_size=h['contract_size'],original_contracts=h['original_contracts'],
        remaining_contracts=h['remaining_contracts'],fragments=value['fragments'])
    inventory=_native_inventory(activity,carrier_view,identity)
    if canonical(value['inventory'])!=canonical(inventory):
        raise ValueError('allocation inventory is not the complete original bound native deals')
    return inventory


def _validate_allocation_plan_v3(value, *, selected_event_ids=None):
    from trading.futrend_cash_batch_plan import canonical,digest,shape,HEADER_FIELDS
    shape(value,('header','kind','source_facts','inventory','fragments','payments','legacy_prefix','allocation_contract','resolution_inputs','resolution_context','publication','authority_flags'))
    canonical(value,8388608)
    h=value['header'];shape(h,HEADER_FIELDS | {'source_schema','allocation_contract_sha256','legacy_cohort'})
    flags=value['authority_flags']
    if (type(h['schema']) is not int or h['schema']!=3 or type(h['source_schema']) is not int or h['source_schema']!=2
            or type(h['legacy_cohort']) is not bool or value['kind']!='native_cash_allocation_plan_v3'
            or type(flags) is not dict or set(flags)!=set(authority_flags()) or any(x is not False for x in flags.values())
            or canonical(value['allocation_contract'])!=canonical(CONTRACT)
            or h['allocation_contract_sha256']!=digest(CONTRACT)):
        raise ValueError('closed allocation3 contract differs; no writer grant')
    shape(value['publication'],('status','writable','native_cash','trade_cash','allocation','sql_abi','table_contracts','heal_source'))
    if (value['publication']['writable'] is not False
            or value['publication']['status']!='requires_schema19_and_original_WAL_adapters'
            or canonical(value['publication']['sql_abi'])!=canonical(SQL19_ABI)
            or canonical(value['publication']['table_contracts'])!=canonical(SQL19_TABLE_CONTRACTS)
            or canonical(value['publication']['heal_source'])!=canonical(FAIR_PRICE_HEAL_SOURCE)):
        raise ValueError('publication requires the new original schema19/WAL adapters')
    source=value['source_facts'];funding=source['funding'];identity=source['entry_identity']
    payments=value['payments'];native=funding['payments']
    if type(payments) is not list or len(payments)!=h['payment_count'] or not 0<=len(payments)<=500:
        raise ValueError('complete native payment inventory required')
    if len(native)!=len(payments) or any(canonical(p['native'])!=canonical(n) for p,n in zip(payments,native)):
        raise ValueError('native payment inventory was truncated or changed')
    inventory=_validate_allocation_source_basis(value,expected_schema=3)
    function,binding,resolver_identity=_resolver_snapshot(_context_profile(value['resolution_context']))
    _validate_replay_context(value['resolution_context'],digest(inventory),digest(source),resolver_identity)
    old={x['event_id']:x for x in value['legacy_prefix']['events']}
    if len(old)!=len(value['legacy_prefix']['events']):
        raise ValueError('duplicate retained original event')
    if type(value['resolution_inputs']) is not list:
        raise ValueError('closed bounded resolution inventory required')
    expected={x['event_id']:x for x in value['resolution_inputs']}
    if len(expected)!=len(value['resolution_inputs']):
        raise ValueError('duplicate allocation resolution')
    declared=0;selected_results={};selected_found=set()
    selected=None if selected_event_ids is None else set(selected_event_ids)
    for p in payments:
        shape(p,('native','legacy_locked_event','resolution','native_cash_effect','constraints_status','charged_quantity_field_semantics'))
        key=p['native']['event_id'];retained=old.get(key)
        if selected is not None and key in selected:selected_found.add(key)
        if canonical(p['legacy_locked_event'])!=canonical(retained):
            raise ValueError('retained allocation/payload cannot be edited or invented')
        if retained is not None:
            if key in expected or p['resolution'] is not None or p['native_cash_effect']!='legacy_unchanged':
                raise ValueError('legacy original allocation cannot be recomputed')
            n=p['native']
            if retained['settle_time_ms']!=n['settle_time_ms'] or retained['signed_cost_decimal']!=n['cost_usdt'] or retained['native_payment_sha256']!=n['native_row_sha256']:
                raise ValueError('original native payment changed')
        else:
            x=expected.pop(key,None)
            if x is None or p['native_cash_effect']!='unpublished_native_settlement':
                raise ValueError('native cash input lacks one allocation result')
            shape(x,('event_id','request_sha256','budget'))
            budget=x['budget'];shape(budget,('max_states','max_paths','max_vectors'))
            if type(budget['max_states']) is not int or budget['max_states']<1:
                raise ValueError('bounded pure work required')
            declared+=budget['max_states']
            if declared>100000:
                raise ValueError('aggregate native allocation work budget exceeded')
            _validate_ref(p['resolution'])
            if selected is None or key in selected:
                request=_request(h['scope'],inventory,p['native'],funding['facts_sha256'],identity['identity_sha256'],budget)
                compact,replayed=_resolve_ref(request,value['resolution_context'],function,binding)
                if digest(request)!=x['request_sha256'] or canonical(compact)!=canonical(p['resolution']):
                    raise ValueError('exact original coupled replay inputs/results differ')
                if selected is not None and key in selected:selected_results[key]=replayed
    if expected or not set(old)<={p['native']['event_id'] for p in payments}:
        raise ValueError('extra/missing complete native allocation inventory')
    _resolver_postimage(function,binding,resolver_identity)
    if selected is not None:
        if selected_found!=selected:raise ValueError('selected actual native event is absent')
        for key in selected:selected_results.setdefault(key,None)
        return deepcopy(value),deepcopy(selected_results)
    return deepcopy(value)


def validate_allocation_plan_v3(value):
    # Full validator retains its original public semantics and every event replay.
    return _validate_allocation_plan_v3(value)


def validate_allocation_plan_event_data(value,event_id):
    # All shared Source/Activity/Generation/Inventory/Legacy guards are original.
    # Only this event is replay-qualified DATA; no claim about other results/ACKs.
    from trading.funding_allocation_v3_r1 import native_id
    native_id(event_id)
    plan,results=_validate_allocation_plan_v3(value,selected_event_ids=(event_id,))
    return dict(plan=plan,event_id=event_id,result=results[event_id],other_events_replayed=False,
        authority_flags=authority_flags())



def validate_allocation_plan_events_data(value,event_ids):
    # One common source traversal; only actual selected head results are replayed.
    from trading.funding_allocation_v3_r1 import native_id
    if type(event_ids) is not tuple or not 1<=len(event_ids)<=500 or len(set(event_ids))!=len(event_ids):
        raise ValueError('closed bounded unique selected original event keys required')
    for event_id in event_ids:native_id(event_id)
    plan,results=_validate_allocation_plan_v3(value,selected_event_ids=event_ids)
    return dict(plan=plan,results=results,selected_event_ids=list(event_ids),other_events_replayed=False,
        authority_flags=authority_flags())


def allocation_replay_verification_data(value,event_id):
    """New replay comparison DATA, never overwrite retained context/body/ACK."""
    from trading.futrend_cash_batch_plan import digest
    value=validate_allocation_plan_v3(value)
    payments=[x for x in value['payments'] if x['native']['event_id']==event_id]
    if len(payments)!=1:raise ValueError('one actual retained payment required')
    result=expand_allocation_payment_data(value,payments[0])
    context=value['resolution_context'];profile=_context_profile(context)
    function,binding,identity=_resolver_snapshot(profile)
    return dict(schema=1,kind='retained_allocation_replay_comparison_v1',
        original_plan_sha256=digest(value),original_context_sha256=digest(context),
        resolver_profile=profile,resolver_closure_sha256=identity['resolver_closure_sha256'],
        replayed_result_sha256=None if result is None else digest(result),
        adapter='historical_prototype_context_v1_to_immutable_r1' if context['schema']==1 else 'immutable_profile_direct',
        original_context_unchanged=True,historical_body_identity_reproven=False,
        original_ack_created=False,authority_flags=authority_flags())


def build_shared_source_plan_v20(prepared, *, prefix_lookup=None):
    """New actual source producer. No unused payment result contexts are created."""
    from trading.futrend_cash_batch_plan import digest
    shared=_prepare_allocation_source_data(prepared,prefix_lookup=prefix_lookup);snapshot=shared['snapshot'];carrier=shared['carrier']
    if 'event_sequence' in snapshot:
        seq=snapshot['event_sequence']
        legacy_prefix=dict(schema=2,bookings=deepcopy(snapshot['bookings']),events_count=seq['events_count'],events_root=seq['events_root'])
        has_events=bool(seq['events_count'])
    else:
        legacy_prefix=dict(bookings=deepcopy(snapshot['bookings']),events=deepcopy(snapshot['events']))
        has_events=bool(snapshot['events'])
    header=dict(shared['source_header'],schema=20,source_schema=2,allocation_contract_sha256=digest(CONTRACT),
        legacy_cohort=bool(snapshot['bookings'] or has_events))
    function,binding,version=_resolver_snapshot()
    replay_policy=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
        budget=dict(max_states=max(1,100000//max(1,header['payment_count'])),max_paths=10000,max_vectors=1024))
    value=dict(header=header,kind='native_cash_shared_source_plan_v20',source_facts=shared['facts'],
        inventory=shared['inventory'],fragments=deepcopy(carrier['fragments']),
        legacy_prefix=legacy_prefix,
        allocation_contract=deepcopy(CONTRACT),replay_policy=replay_policy,publication=dict(status='unprojected_source_replay_data_only',
            writable=False,cash_effect_applied=False),authority_flags=authority_flags())
    _resolver_postimage(function,binding,version)
    return validate_shared_source_plan_v20(value,prefix_lookup=prefix_lookup)


def validate_shared_source_plan_v20(value, *, prefix_lookup=None):
    from trading.futrend_cash_batch_plan import canonical,shape
    shape(value,('header','kind','source_facts','inventory','fragments','legacy_prefix','allocation_contract','replay_policy','publication','authority_flags'))
    canonical(value,8388608)
    flags=value['authority_flags'];shape(value['publication'],('status','writable','cash_effect_applied'))
    if (value['kind']!='native_cash_shared_source_plan_v20' or type(flags)is not dict or set(flags)!=set(authority_flags())
            or any(x is not False for x in flags.values()) or value['publication']['status']!='unprojected_source_replay_data_only'
            or value['publication']['writable']is not False or value['publication']['cash_effect_applied']is not False):
        raise ValueError('closed source20 DATA-only contract required')
    _validate_allocation_source_basis(value,expected_schema=20,prefix_lookup=prefix_lookup)
    policy=value['replay_policy'];shape(policy,('schema','kind','resolver_profile','resolver_closure_sha256','budget'))
    function,binding,version=_resolver_snapshot(policy['resolver_profile'])
    expected=dict(schema=1,kind='original_r1_selected_replay_policy_v1',**version,
        budget=dict(max_states=max(1,100000//max(1,value['header']['payment_count'])),max_paths=10000,max_vectors=1024))
    if canonical(policy)!=canonical(expected):raise ValueError('explicit original replay profile/budget differs')
    _resolver_postimage(function,binding,version)
    return deepcopy(value)
