"""Original FUTREND MEXC admin calls, invocation-only observation."""
import inspect,json,os,sys,threading,time
from types import FunctionType,MethodType,ModuleType
from uuid import uuid4
from weakref import WeakKeyDictionary
from trading.original_persistence_receipts import _RUNTIME,canonical,digest

_SEAL=object();_LOCK=threading.RLock();_TICKETS=WeakKeyDictionary();_OBSERVATIONS=WeakKeyDictionary()
class _Token:
    __slots__=('__weakref__',)
    def __new__(cls,seal=None):
        if seal is not _SEAL:raise TypeError('original FUTREND admin token required')
        return object.__new__(cls)
    def __copy__(self):raise TypeError('native token cannot be copied')
    def __deepcopy__(self,memo):raise TypeError('native token cannot be copied')
    def __reduce__(self):raise TypeError('native token cannot be serialized')
class _Ticket(_Token):pass
class OriginalFutrendAdminObservation(_Token):pass
class _Facts:
    __slots__=('raw',)
    def __init__(self,raw):
        if type(raw) is not bytes:raise TypeError('original admin facts bytes required')
        object.__setattr__(self,'raw',raw)
    def __setattr__(self,name,value):raise TypeError('original admin facts are immutable')
    def to_native(self):return json.loads(self.raw)

_PIN_OBJECT=object;_PIN_BUILTINS=sys.modules['builtins']
_PIN_TOKEN=_Token;_PIN_TICKET=_Ticket;_PIN_OBSERVATION=OriginalFutrendAdminObservation;_PIN_FACTS=_Facts
_PIN_FACTS_RAW_SLOT=vars(_Facts)['raw']
_PIN_TOKEN_NEW=_Token.__new__;_PIN_FACTS_INIT=_Facts.__init__
_PIN_FACTS_SETATTR=_Facts.__setattr__;_PIN_FACTS_NATIVE=_Facts.to_native

_ROLES={
 'token_new':(__name__,'_Token.__new__'),
 'facts_init':(__name__,'_Facts.__init__'),
 'facts_setattr':(__name__,'_Facts.__setattr__'),
 'facts_native':(__name__,'_Facts.to_native'),
 'json_loads':('json','loads'),
 'entry':('trading.futrend_entry_policy','_run_futrend_open_position'),
 'wrapper':('trading.futrend_entry_policy','run_futrend_open_position'),
 'invoke':('trading.original_runtime_capture','invoke_original'),
 'leaf':('trading.original_close_capture','invoke_native_close_leaf'),
 'must':('config.exchange_config','must_set_leverage'),
 'leverage':('config.exchange_config','try_set_leverage'),
 'margin':('config.exchange_config','safe_set_margin_mode'),
 'sdk_market':('ccxt.base.exchange','Exchange.market'),
 'sdk_load_markets':('ccxt.base.exchange','Exchange.load_markets'),
 'sdk_safe_number':('ccxt.base.exchange','Exchange.safe_number'),
 'sdk_safe_string':('ccxt.base.exchange','Exchange.safe_string'),
 'sdk_parse_number':('ccxt.base.exchange','Exchange.parse_number'),
 'sdk_safe_integer':('ccxt.base.exchange','Exchange.safe_integer'),
 'sdk_extend':('ccxt.base.exchange','Exchange.extend'),
 'receiver':('trading.original_futures_public_capture','_source_receiver'),
 'transport':('trading.original_futures_public_capture','_source_transport'),
 'https':('bot_utils.funding_schedule','_bitget_transport'),
 'https_role':('bot_utils.funding_schedule','_bitget_transport_role'),
 'router':('trading.spot_cash_native_collect','_receiver'),
 'same_lease':('trading.spot_cash_native_collect','_same_lease'),
 'descriptor':('trading.original_futrend_mexc_admin_descriptor','inspect_mexc_admin_descriptor'),
 'owner_guard':('trading.original_futrend_owner_capture','FutrendOwnerRecorder._guard'),
 'current':('trading.original_runtime_capture','_Invocation.current'),
 'owner_matches':('trading.original_runtime_capture','RuntimeCapture._owner_matches'),
 'budget':('bot_utils.api_budget','try_consume_api_call'),
 'budget_policy':('bot_utils.api_budget','_durable_endpoint_policy'),
 'admin_endpoint':('config.exchange_config','_admin_budget_endpoint'),
 'admin_reservation':('config.exchange_config','_reserve_admin_call'),
 'admin_pause':('config.exchange_config','_admin_pause'),
 'admin_throttle_wait':('config.exchange_config','_throttle_admin_bounded'),
 'admin_throttle':('config.exchange_config','_throttle_admin'),
 'owner_state':('trading.native_owner_write_capture','_state'),
 'finance_state':('trading.native_finance_capture','_state'),
 'owner_observations':('trading.native_owner_write_capture','native_owner_write_observations'),
 'owner_inspect':('trading.native_owner_write_journal','inspect_native_owner_write_observation'),
 'journal':('trading.native_finance_journal','inspect_native_finance_journal'),
 'validate':('trading.original_futrend_admin_receipt_contract','validate_original_futrend_admin_observation'),
 'enqueue':('trading.native_finance_receipt_producer','enqueue_original_futrend_admin_observation'),
 'binding':('trading.native_finance_receipt_producer','_binding'),
 'domain_enqueue':('trading.native_finance_receipt_producer','_enqueue_spot_observation'),
 'admit':('trading.native_finance_receipt_producer','_admit_record'),
 'receipt_validate':('trading.original_futrend_admin_receipt_contract','validate_original_futrend_admin_receipt'),
 'submit':('trading.original_persistence_receipts','ReceiptQueue.submit'),
 'canonical':('trading.original_persistence_receipts','canonical'),
 'digest':('trading.original_persistence_receipts','digest'),
}
for _name in ('_group','_class_fence','_owner','_frames','_request','_receiver','_post',
              'begin_original_futrend_admin_call','finish_original_futrend_admin_call',
              'inspect_original_futrend_admin_observation','inspect_original_futrend_admin_facts'):
    _ROLES[_name]=(__name__,_name)
del _name


def _group():
    if (sys.modules.get('builtins') is not _PIN_BUILTINS
            or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
            or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT):
        raise ValueError('original admin object dispatch required')
    # Before dotted _origin resolution, reject alien class aliases/descriptors
    # without letting their getters or constructors run.
    if (_Token is not _PIN_TOKEN or _Ticket is not _PIN_TICKET
            or OriginalFutrendAdminObservation is not _PIN_OBSERVATION or _Facts is not _PIN_FACTS
            or any(type(cls) is not type for cls in (_PIN_TOKEN,_PIN_TICKET,_PIN_OBSERVATION,_PIN_FACTS))
            or _PIN_TOKEN.__bases__!=(object,) or _PIN_TICKET.__bases__!=(_PIN_TOKEN,)
            or _PIN_OBSERVATION.__bases__!=(_PIN_TOKEN,) or _PIN_FACTS.__bases__!=(object,)
            or _PIN_TOKEN.__new__ is not _PIN_TOKEN_NEW or _PIN_TICKET.__new__ is not _PIN_TOKEN_NEW
            or _PIN_OBSERVATION.__new__ is not _PIN_TOKEN_NEW
            or _PIN_TICKET.__init__ is not object.__init__ or _PIN_OBSERVATION.__init__ is not object.__init__
            or _PIN_TICKET.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_TICKET.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_OBSERVATION.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_OBSERVATION.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_TICKET.__getattribute__ is not object.__getattribute__
            or _PIN_OBSERVATION.__getattribute__ is not object.__getattribute__
            or _PIN_TICKET.__setattr__ is not object.__setattr__ or _PIN_OBSERVATION.__setattr__ is not object.__setattr__
            or vars(_PIN_FACTS).get('__init__') is not _PIN_FACTS_INIT
            or vars(_PIN_FACTS).get('__setattr__') is not _PIN_FACTS_SETATTR
            or vars(_PIN_FACTS).get('to_native') is not _PIN_FACTS_NATIVE
            or vars(_PIN_FACTS).get('raw') is not _PIN_FACTS_RAW_SLOT
            or _PIN_FACTS.__new__ is not object.__new__ or _PIN_FACTS.__getattribute__ is not object.__getattribute__
            or type(vars(_PIN_FACTS).get('__slots__')) is not tuple or vars(_PIN_FACTS)['__slots__']!=('raw',)
            or type(vars(_PIN_TOKEN).get('__slots__')) is not tuple or vars(_PIN_TOKEN)['__slots__']!=('__weakref__',)):
        raise ValueError('original admin token/facts class changed before source lookup')
    from trading.native_training_qualification import _origin
    matcher,_=_origin('trading.loaded_code_identity','FrozenFunction.matches')
    module=sys.modules.get('trading.loaded_code_identity')
    if type(module) is not ModuleType:raise ValueError('original matcher module required')
    ns=vars(module);klass=ns.get('FrozenFunction');code=matcher.__code__;glob=matcher.__globals__
    if (type(klass) is not type or vars(klass).get('matches') is not matcher or glob is not ns
            or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None or matcher.__closure__ is not None):
        raise ValueError('original matcher required')
    def checked(binding,target):
        if (sys.modules.get('trading.loaded_code_identity') is not module or vars(module) is not ns
                or ns.get('FrozenFunction') is not klass or vars(klass).get('matches') is not matcher
                or matcher.__code__ is not code or matcher.__globals__ is not glob
                or matcher.__defaults__ is not None or matcher.__kwdefaults__ is not None
                or matcher.__closure__ is not None or type(binding) is not klass):
            raise ValueError('held original matcher changed')
        return matcher(binding,target)
    functions={};bindings={};profiles={};compiled={}
    for key,(mod,path) in _ROLES.items():
        fn,binding=_origin(mod,path,compiled=compiled)
        if mod==__name__:
            if key=='token_new':current=_PIN_TOKEN.__new__
            elif key=='facts_init':current=vars(_PIN_FACTS).get('__init__')
            elif key=='facts_setattr':current=vars(_PIN_FACTS).get('__setattr__')
            elif key=='facts_native':current=vars(_PIN_FACTS).get('to_native')
            else:current=globals().get(path)
            if current is not fn:raise ValueError('original admin source alias changed')
        if key in ('canonical','digest') and globals().get(key) is not fn:raise ValueError('original admin codec alias changed')
        functions[key]=fn;bindings[key]=binding;profiles[key]=binding.sha256
    if (functions['budget'].__globals__.get('_durable_endpoint_policy') is not functions['budget_policy']
            or functions['must'].__globals__.get('try_set_leverage') is not functions['leverage']):
        raise ValueError('actual original admin budget or helper dispatch changed')
    config=functions['leverage'].__globals__
    if config.get('try_consume_api_call') is not functions['budget']:
        raise ValueError('actual original admin budget function alias changed')
    for key,name in (('admin_endpoint','_admin_budget_endpoint'),('admin_reservation','_reserve_admin_call'),
                     ('admin_pause','_admin_pause'),('admin_throttle_wait','_throttle_admin_bounded'),('admin_throttle','_throttle_admin')):
        if config.get(name) is not functions[key]:raise ValueError('actual admin budget dispatch changed')
    producer=functions['enqueue'].__globals__
    if (producer.get('_enqueue_spot_observation') is not functions['domain_enqueue']
            or producer.get('_admit_record') is not functions['admit']):
        raise ValueError('actual original admin admission dispatch changed')
    return functions,bindings,profiles,checked



def _class_fence(functions,bindings,checked):
    if (sys.modules.get('builtins') is not _PIN_BUILTINS
            or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
            or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT):
        raise ValueError('original admin object dispatch changed')
    for key in ('token_new','facts_init','facts_setattr','facts_native','json_loads'):
        if not checked(bindings[key],functions[key]):raise ValueError('original admin token/facts source changed')
    if (_Token is not _PIN_TOKEN or _Ticket is not _PIN_TICKET
            or OriginalFutrendAdminObservation is not _PIN_OBSERVATION or _Facts is not _PIN_FACTS
            or any(type(cls) is not type for cls in (_PIN_TOKEN,_PIN_TICKET,_PIN_OBSERVATION,_PIN_FACTS))
            or _PIN_TOKEN.__bases__!=(object,) or _PIN_TICKET.__bases__!=(_PIN_TOKEN,)
            or _PIN_OBSERVATION.__bases__!=(_PIN_TOKEN,) or _PIN_FACTS.__bases__!=(object,)
            or _PIN_TOKEN.__new__ is not functions['token_new']
            or _PIN_TICKET.__new__ is not functions['token_new']
            or _PIN_OBSERVATION.__new__ is not functions['token_new']
            or _PIN_TICKET.__init__ is not object.__init__ or _PIN_OBSERVATION.__init__ is not object.__init__
            or _PIN_TICKET.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_TICKET.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_OBSERVATION.__hash__ is not _PIN_OBJECT.__hash__ or _PIN_OBSERVATION.__eq__ is not _PIN_OBJECT.__eq__
            or _PIN_TICKET.__getattribute__ is not object.__getattribute__
            or _PIN_OBSERVATION.__getattribute__ is not object.__getattribute__
            or _PIN_TICKET.__setattr__ is not object.__setattr__ or _PIN_OBSERVATION.__setattr__ is not object.__setattr__
            or vars(_PIN_FACTS).get('__init__') is not functions['facts_init']
            or vars(_PIN_FACTS).get('__setattr__') is not functions['facts_setattr']
            or vars(_PIN_FACTS).get('to_native') is not functions['facts_native']
            or vars(_PIN_FACTS).get('raw') is not _PIN_FACTS_RAW_SLOT
            or _PIN_FACTS.__new__ is not object.__new__ or _PIN_FACTS.__getattribute__ is not object.__getattribute__
            or type(vars(_PIN_FACTS).get('__slots__')) is not tuple or vars(_PIN_FACTS)['__slots__']!=('raw',)
            or type(vars(_PIN_TOKEN).get('__slots__')) is not tuple or vars(_PIN_TOKEN)['__slots__']!=('__weakref__',)
            or sys.modules.get('json') is not json or vars(json).get('loads') is not functions['json_loads']):
        raise ValueError('original admin token/facts class changed')


def _frames(invocation,leaf,helper,role,functions,bindings,checked):
    if (leaf.f_code is not functions['leaf'].__code__ or leaf.f_globals is not functions['leaf'].__globals__
            or leaf.f_back is not helper or leaf.f_locals.get('role')!=role or leaf.f_locals.get('session') is not None):
        raise ValueError('original admin leaf frame required')
    leverage=role=='exchange.set_leverage';name='leverage' if leverage else 'margin';actual=functions[name]
    if helper.f_code is not actual.__code__ or helper.f_globals is not actual.__globals__:
        raise ValueError('original admin helper frame required')
    parent=helper.f_back
    if leverage:
        if parent.f_code is not functions['must'].__code__ or parent.f_globals is not functions['must'].__globals__:
            raise ValueError('original must-set caller required')
        entry=parent.f_back
        if (parent.f_locals.get('leverage')!=helper.f_locals.get('leverage')
                or parent.f_locals.get('symbol')!=helper.f_locals.get('symbol')
                or parent.f_locals.get('direction')!=helper.f_locals.get('direction')
                or parent.f_locals.get('margin_mode')!=helper.f_locals.get('margin_mode')):
            raise ValueError('actual must-set forwarding differs')
    else:entry=parent
    original=functions['entry'];local=entry.f_locals
    wrapper=entry.f_back;invoke=wrapper.f_back
    if (wrapper.f_code is not functions['wrapper'].__code__ or wrapper.f_globals is not functions['wrapper'].__globals__
            or invoke.f_code is not functions['invoke'].__code__ or invoke.f_globals is not functions['invoke'].__globals__
            or invoke.f_locals.get('invocation') is not invocation or invoke.f_locals.get('function') is not functions['wrapper']
            or invoke.f_locals.get('recorder') is not invocation.recorder
            or not checked(invocation.caller,functions['wrapper'])):
        raise ValueError('direct original FUTREND wrapper and invocation required')
    if (vars(type(invocation.recorder)).get('_owner_matches') is not functions['owner_matches']
            or functions['current'].__globals__.get('_RUNTIME') is not _RUNTIME):
        raise ValueError('actual original invocation owner dispatch changed')
    if (entry.f_code is not original.__code__ or entry.f_globals is not original.__globals__
            or local.get('host') is not invocation.recorder.owner or _RUNTIME.get() is not invocation
            or not functions['current'](invocation)):
        raise ValueError('original FUTREND entry invocation required')
    for key in ('entry_id','full','_cid'):
        if type(local.get(key)) is not str or not 0<len(local[key])<=128:raise ValueError('actual entry identity required')
    if local.get('entry_mode')!='LIVE':raise ValueError('actual LIVE entry required')
    return entry


def _request(entry,helper,role,args,kwargs):
    e=entry.f_locals;h=helper.f_locals
    if type(args) is not tuple or type(kwargs) is not dict:raise ValueError('actual admin argument shape required')
    lev=e.get('lev_cap');mode=e.get('margin_mode');symbol=e['full']
    if type(lev) is not int or lev<=0 or type(mode) is not str or mode not in ('isolated','cross'):
        raise ValueError('unsupported original admin leverage or mode')
    if (h.get('ex') is not e['host'].ex or h.get('symbol')!=symbol or h.get('direction')!='LONG'
            or type(h.get('leverage')) is not int or h['leverage']!=lev):
        raise ValueError('actual admin helper owner/symbol differs')
    if role=='exchange.set_leverage':
        params=h.get('params');expected={'openType':1 if mode=='isolated' else 2,'positionType':1}
        if (type(params) is not dict or params!=expected or any(type(v) is not int for v in params.values())
                or len(args)!=2 or type(args[0]) is not int or args[0]!=lev or args[1]!=symbol
                or set(kwargs)!={'params'} or kwargs['params'] is not params
                or type(h.get('_retry')) is not int or not 0<=h['_retry']<4):
            raise ValueError('actual original MEXC leverage attempt differs')
        retry=h['_retry'];reservation=h.get('leverage_reservation')
    elif role=='exchange.contractPrivatePostPositionChangeLeverage':
        params=h.get('native_request')
        if (type(params) is not dict or len(args)!=1 or args[0] is not params or kwargs
                or set(params)!={'symbol','leverage','openType','positionType'}
                or type(params['symbol']) is not str or type(params['leverage']) is not int
                or params['leverage']!=lev or type(params['openType']) is not int
                or params['openType']!=(1 if mode=='isolated' else 2)
                or type(params['positionType']) is not int or params['positionType']!=1):
            raise ValueError('actual original MEXC native margin attempt differs')
        market=h.get('market')
        if (type(market) is not dict or market.get('symbol')!=symbol or market.get('id')!=params['symbol']
                or market.get('contract') is not True or market.get('spot') is not False):
            raise ValueError('actual original MEXC market ID differs')
        retry=0;reservation=h.get('margin_reservation')
    else:raise ValueError('unsupported original admin role')
    reservation_type=helper.f_globals.get('ApiCallReservation')
    budget_module=sys.modules.get('bot_utils.api_budget')
    if (type(budget_module) is not ModuleType or vars(budget_module).get('ApiCallReservation') is not reservation_type):
        raise ValueError('original admin reservation class changed')
    if (type(reservation_type) is not type or type(reservation) is not reservation_type
            or h.get('request_issued') is not True or reservation.allowed is not True
            or reservation.ledger_endpoint!='mexc_contract_position_change_leverage'
            or type(reservation.row_id) is not int or reservation.row_id<=0):
        raise ValueError('actual issued shared MEXC SQL budget reservation required')
    return dict(symbol=symbol,direction='LONG',margin_mode=mode,leverage=lev,params=dict(params),retry=retry)


def _owner(invocation,entry,functions,bindings,checked):
    from contextvars import ContextVar
    for key in ('owner_guard','finance_state','owner_state','owner_observations','owner_inspect','journal','binding'):
        if not checked(bindings[key],functions[key]):raise ValueError('actual original owner callee changed')
    capture=invocation.recorder;owner=vars(capture).get('_entry_owner_recorder')
    owner_cls=functions['owner_guard'].__globals__.get('FutrendOwnerRecorder')
    if (type(owner_cls) is not type or type(owner) is not owner_cls
            or vars(owner_cls).get('_guard') is not functions['owner_guard']
            or not checked(bindings['owner_guard'],functions['owner_guard'])):
        raise ValueError('exact original FUTREND owner recorder required')
    functions['owner_guard'](owner)
    lease=owner.active;host=invocation.recorder.owner
    if (type(lease) is not dict or lease.get('invocation') is not invocation or owner.service.owner is not host
            or lease.get('entry_id')!=entry.f_locals['entry_id'] or lease.get('symbol')!=entry.f_locals['full']
            or lease.get('observation') is None or owner.connection.in_transaction):
        raise ValueError('active committed FUTREND owner lease required')
    fm=sys.modules.get('trading.native_finance_capture');om=sys.modules.get('trading.native_owner_write_capture')
    if type(fm) is not ModuleType or type(om) is not ModuleType:raise ValueError('original owner modules required')
    fa=vars(fm).get('_ACTIVE');oa=vars(om).get('_ACTIVE')
    if type(fa) is not ContextVar or type(oa) is not ContextVar or fa.get() is not lease['finance'] or oa.get() is not lease['session']:
        raise ValueError('actual owner and finance sessions required')
    if not checked(bindings['finance_state'],functions['finance_state']):raise ValueError('finance state checker changed before call')
    fs=functions['finance_state'](lease['finance'])
    if not checked(bindings['owner_state'],functions['owner_state']):raise ValueError('owner state checker changed before call')
    state=functions['owner_state'](lease['session'])
    if (fs['closed'] or state['closed'] or fs['overflow'] or state['overflow']
            or fs['host'] is not host or state['host'] is not host
            or fs['connection'] is not owner.connection or state['connection'] is not owner.connection
            or fs['capability'] is not owner.journal_capability or state['capability'] is not owner.owner_journal_capability
            or state['receipt_binding'] is not lease['binding']):
        raise ValueError('actual owner/finance scope and generation required')
    if not checked(bindings['binding'],functions['binding']):raise ValueError('receipt binding checker changed before call')
    bound=functions['binding'](lease['binding'])
    if (bound['context'] is not lease['context'] or bound['connection'] is not owner.connection
            or bound['capability'] is not owner.journal_capability or bound['active'] is not True):
        raise ValueError('actual original owner receipt binding required')
    expected=dict(owner.service.scope,entry_id=entry.f_locals['entry_id'],symbol=entry.f_locals['full'],direction='LONG')
    if canonical(state['native_scope'])!=canonical(expected):raise ValueError('actual owner subject differs')
    if not checked(bindings['owner_observations'],functions['owner_observations']):raise ValueError('owner observations checker changed before call')
    observations=functions['owner_observations'](lease['session'])
    if type(observations) is not tuple or len(observations)!=1 or observations[0] is not lease['observation']:
        raise ValueError('one genuine original claim observation required')
    if not checked(bindings['owner_inspect'],functions['owner_inspect']):raise ValueError('owner inspector changed before call')
    facts=functions['owner_inspect'](observations[0]).to_native()
    if facts['commit_ack_observation']['first_ack_verified'] is not True or canonical(facts['native_scope'])!=canonical(expected):
        raise ValueError('actual original first claim ACK required')
    if not checked(bindings['journal'],functions['journal']):raise ValueError('journal inspector changed before call')
    registration=functions['journal'](owner.journal_capability,connection=owner.connection).to_native()
    keys=('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity')
    stable={key:registration[key] for key in keys}
    if canonical({key:facts['generation_registration'][key] for key in keys})!=canonical(stable):
        raise ValueError('original owner finance generation differs')
    return dict(owner=owner,lease=lease,owner_observation=observations[0],owner_sha256=digest(facts),
        registration=stable,ack_ns=facts['commit_ack_observation']['monotonic_after_ns'])


def _receiver(invocation,native,role,functions,bindings,checked,entry,helper):
    for key in ('receiver','router','same_lease','descriptor','transport','https','https_role',
                'sdk_market','sdk_load_markets','sdk_safe_number','sdk_safe_string','sdk_parse_number','sdk_safe_integer','sdk_extend'):
        if not checked(bindings[key],functions[key]):raise ValueError('actual original MEXC callee changed')
    exchange=invocation.recorder.owner.ex
    if not checked(bindings['receiver'],functions['receiver']):raise ValueError('original receiver changed before call')
    receiver,local,generation,receiver_fn,receiver_sha=functions['receiver'](exchange)
    if not checked(bindings['router'],functions['router']):raise ValueError('original router changed before call')
    current,router,router_profiles=functions['router'](exchange)
    if current is not receiver:raise ValueError('actual current MEXC receiver differs')
    for name,key in (('market','sdk_market'),('load_markets','sdk_load_markets'),('safe_number','sdk_safe_number'),('parse_number','sdk_parse_number')):
        if inspect.getattr_static(receiver,name,None) is not functions[key]:
            raise ValueError('original MEXC setter dependency changed')
    for name,key in (('safe_integer','sdk_safe_integer'),('safe_string','sdk_safe_string'),('extend','sdk_extend')):
        descriptor=inspect.getattr_static(receiver,name,None)
        if type(descriptor) is not staticmethod or descriptor.__func__ is not functions[key]:
            raise ValueError('original MEXC static setter dependency changed')
    if inspect.getattr_static(receiver,'number',None) is not type(0.0):
        raise ValueError('original MEXC numeric parser dispatch required')
    symbol=entry.f_locals['full'];markets=inspect.getattr_static(receiver,'markets',None)
    if type(markets) is not dict:raise ValueError('actual MEXC markets required')
    market=markets.get(symbol)
    if (type(market) is not dict or market.get('symbol')!=symbol or type(market.get('id')) is not str
            or not 0<len(market['id'])<=80 or market.get('swap') is not True
            or market.get('contract') is not True or market.get('spot') is not False):
        raise ValueError('actual MEXC swap market required')
    if role=='exchange.contractPrivatePostPositionChangeLeverage' and helper.f_locals.get('market') is not market:
        raise ValueError('actual original native request market identity differs')
    routing=canonical(dict(symbol=symbol,native_symbol=market['id'],swap=True,contract=True,spot=False))
    if not checked(bindings['descriptor'],functions['descriptor']):raise ValueError('original descriptor checker changed before call')
    descriptor=functions['descriptor'](receiver,native,role)
    implicit=inspect.getattr_static(receiver,'contractPrivatePostPositionChangeLeverage',None)
    if not checked(bindings['transport'],functions['transport']):raise ValueError('original transport checker changed before call')
    transport=functions['transport'](receiver)
    if functions['https'].__globals__.get('_bitget_transport_role') is not functions['https_role']:
        raise ValueError('original HTTPS role alias changed')
    if not checked(bindings['https'],functions['https']):raise ValueError('original HTTPS checker changed before call')
    https=functions['https'](receiver)
    auth=tuple((name,inspect.getattr_static(receiver,name,None)) for name in ('apiKey','secret','password','uid'))
    if any(type(value) not in (str,type(None)) for _,value in auth):raise ValueError('native auth identities required')
    return dict(receiver=receiver,local=local,generation=generation,receiver_fn=receiver_fn,receiver_sha=receiver_sha,
        router=router,router_profiles=router_profiles,descriptor=descriptor,implicit=implicit,transport=transport,https=https,auth=auth,markets=markets,market=market,routing=routing)


def _post(row):
    functions=row['functions'];bindings=row['bindings'];checked=row['checked']
    pin=row['checked_pin']
    if (checked is not pin[0] or checked.__code__ is not pin[1] or checked.__globals__ is not pin[2]
            or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
            or checked.__closure__ is None or len(checked.__closure__)!=len(pin[3])
            or any(c.cell_contents is not original for c,original in zip(checked.__closure__,pin[3],strict=True))):
        raise ValueError('held admin matcher closure changed')
    for name,fn in functions.items():
        if not checked(bindings[name],fn):raise ValueError('held admin source changed')
    after,after_bindings,profiles,after_checked=functions['_group']()
    if profiles!=row['profiles'] or any(after[key] is not fn for key,fn in functions.items()):
        raise ValueError('current admin source changed')
    if 'scope_version' in row['invocation'].recorder.scope:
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
        capture = row['invocation'].recorder
        require_credential_capture_binding(capture.owner, capture.scope,
            capture._credential_exchange, receiver=row['receiver']['receiver'])
    return after,after_bindings,after_checked


def begin_original_futrend_admin_call(role,native,args,kwargs,helper):
    invocation=_RUNTIME.get()
    if invocation is None:return None
    capture=invocation.recorder
    if vars(capture).get('_entry_owner_recorder') is None:return None
    if role not in ('exchange.set_leverage','exchange.contractPrivatePostPositionChangeLeverage'):return None
    with _LOCK:
        if len(_TICKETS)>=64 or len(_OBSERVATIONS)>=128:raise ValueError('bounded admin capture capacity')
    functions,bindings,profiles,checked=_group()
    leaf=inspect.currentframe().f_back
    try:
        for key in ('_frames','_request','_owner','_receiver'):
            if not checked(bindings[key],functions[key]):raise ValueError('original admin PRE callee changed')
        entry=functions['_frames'](invocation,leaf,helper,role,functions,bindings,checked)
        request=functions['_request'](entry,helper,role,args,kwargs)
        owner=functions['_owner'](invocation,entry,functions,bindings,checked)
        receiver=functions['_receiver'](invocation,native,role,functions,bindings,checked,entry,helper)
        row=dict(invocation=invocation,functions=functions,bindings=bindings,profiles=profiles,checked=checked,
            role=role,native=native,args=args,kwargs=kwargs,request=canonical(request),owner=owner,receiver=receiver,
            checked_pin=(checked,checked.__code__,checked.__globals__,tuple(c.cell_contents for c in checked.__closure__)),
            pid=os.getpid(),thread=threading.get_ident(),entry_frame=id(entry),helper_frame=id(helper),leaf_frame=id(leaf),
            subject=(entry.f_locals['entry_id'],entry.f_locals['full'],entry.f_locals['_cid']))
        if not checked(bindings['_post'],functions['_post']):raise ValueError('original PRE checker changed')
        functions['_post'](row)
        start=time.monotonic_ns()
        if type(owner['ack_ns']) is not int or owner['ack_ns']>start:raise ValueError('claim FirstACK must precede setter')
        row['start']=start
        if not checked(bindings['_class_fence'],functions['_class_fence']):raise ValueError('admin class checker changed before ticket')
        functions['_class_fence'](functions,bindings,checked)
        ticket=_Ticket(_SEAL)
        with _LOCK:
            if len(_TICKETS)>=64:raise ValueError('bounded admin ticket capacity')
            if (sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
                    or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT or _Ticket is not _PIN_TICKET
                    or type(_PIN_TICKET) is not type or _PIN_TICKET.__hash__ is not _PIN_OBJECT.__hash__
                    or _PIN_TICKET.__eq__ is not _PIN_OBJECT.__eq__):
                raise ValueError('original ticket registry slots required')
            _TICKETS[ticket]=row
        return ticket
    finally:del leaf


def finish_original_futrend_admin_call(ticket,*,result=None,error=None):
    if ticket is None:return None
    if type(ticket) is not _Ticket:raise ValueError('original FUTREND admin ticket required')
    with _LOCK:
        if (sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
                or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT or _Ticket is not _PIN_TICKET
                or type(_PIN_TICKET) is not type or _PIN_TICKET.__hash__ is not _PIN_OBJECT.__hash__
                or _PIN_TICKET.__eq__ is not _PIN_OBJECT.__eq__):
            raise ValueError('original ticket registry slots required')
        row=_TICKETS.pop(ticket,None)
    if row is None:raise ValueError('fresh original FUTREND admin ticket required')
    leaf=inspect.currentframe().f_back
    try:
        functions=row['functions'];bindings=row['bindings'];checked=row['checked'];invocation=row['invocation']
        if (row['pid'],row['thread'])!=(os.getpid(),threading.get_ident()) or _RUNTIME.get() is not invocation:
            raise ValueError('original FUTREND admin actor differs')
        pin=row['checked_pin']
        if (checked is not pin[0] or checked.__code__ is not pin[1] or checked.__globals__ is not pin[2]
                or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
                or checked.__closure__ is None or len(checked.__closure__)!=len(pin[3])
                or any(c.cell_contents is not original for c,original in zip(checked.__closure__,pin[3],strict=True))):
            raise ValueError('held admin matcher closure changed before POST')
        if not checked(bindings['_post'],functions['_post']):raise ValueError('original POST checker changed')
        functions['_post'](row)
        for key in ('_frames','_request','_owner','_receiver'):
            if not checked(bindings[key],functions[key]):raise ValueError('original admin POST callee changed')
        helper=leaf.f_back;entry=functions['_frames'](invocation,leaf,helper,row['role'],functions,bindings,checked)
        if ((id(entry),id(helper),id(leaf))!=(row['entry_frame'],row['helper_frame'],row['leaf_frame'])
                or leaf.f_locals.get('native_function') is not row['native'] or leaf.f_locals.get('args') is not row['args']
                or leaf.f_locals.get('options') is not row['kwargs']
                or (entry.f_locals['entry_id'],entry.f_locals['full'],entry.f_locals['_cid'])!=row['subject']
                or canonical(functions['_request'](entry,helper,row['role'],row['args'],row['kwargs']))!=row['request']):
            raise ValueError('actual original admin frames or operands changed')
        owner=functions['_owner'](invocation,entry,functions,bindings,checked)
        for k in ('owner','lease','owner_observation'):
            if owner[k] is not row['owner'][k]:raise ValueError('actual original owner changed')
        if owner['owner_sha256']!=row['owner']['owner_sha256'] or canonical(owner['registration'])!=canonical(row['owner']['registration']):
            raise ValueError('actual original owner generation changed')
        receiver=functions['_receiver'](invocation,row['native'],row['role'],functions,bindings,checked,entry,helper);before=row['receiver']
        if not checked(bindings['same_lease'],functions['same_lease']):raise ValueError('original lease checker changed before call')
        if (receiver['receiver'] is not before['receiver'] or receiver['local'] is not before['local']
                or receiver['generation']!=before['generation'] or receiver['receiver_fn'] is not before['receiver_fn']
                or receiver['receiver_sha']!=before['receiver_sha'] or receiver['router_profiles']!=before['router_profiles']
                or not functions['same_lease'](receiver['router'],before['router'])
                or receiver['descriptor']!=before['descriptor'] or receiver['implicit'] is not before['implicit']
                or receiver['markets'] is not before['markets'] or receiver['market'] is not before['market']
                or receiver['routing']!=before['routing']
                or any(a[1] is not b[1] for a,b in zip(receiver['auth'],before['auth'],strict=True))):
            raise ValueError('actual MEXC receiver or descriptor changed')
        if not checked(bindings['transport'],functions['transport']):raise ValueError('POST transport checker changed')
        functions['transport'](receiver['receiver'],previous=before['transport'])
        if functions['https'].__globals__.get('_bitget_transport_role') is not functions['https_role']:
            raise ValueError('original HTTPS role alias changed')
        if not checked(bindings['https'],functions['https']):raise ValueError('POST HTTPS checker changed')
        functions['https'](receiver['receiver'],previous=before['https'])
        if error is not None and not isinstance(error,BaseException):raise ValueError('actual error object required')
        profiles=dict(row['profiles'])
        profiles.update({'transport.'+k:v for k,v in before['transport']['profiles'].items()})
        profiles.update({'https.'+k:v[1] for k,v in before['https']['roles'].items()})
        profiles.update({'descriptor.'+k:v for k,v in before['descriptor'].items() if k.endswith('_sha256') and v is not None})
        request=json.loads(row['request']);context=owner['lease']['context']
        credential = 'scope_version' in context.scope
        facts=dict(schema_version=2 if credential else 1,
            kind='original_futrend_entry_admin_observation_v2' if credential else 'original_futrend_entry_admin_observation_v1',observation_id=uuid4().hex,
            scope=dict(context.scope),entry_id=row['subject'][0],symbol=row['subject'][1],direction='LONG',
            invocation_id=invocation.identity,client_id_sha256=digest(row['subject'][2]),role=row['role'],
            request=request,request_sha256=digest(request),outcome='returned' if error is None else 'raised',
            error_kind=None if error is None else 'ordinary_exception' if isinstance(error,Exception) else 'control_exception',
            monotonic_start_ns=row['start'],monotonic_end_ns=time.monotonic_ns(),owner_observation_sha256=owner['owner_sha256'],
            source_profiles=profiles,verification_flags=dict(source_authority_verified=False,account_truth_verified=False,
                serving_authorized=False,setting_verified=False,fill_verified=False,cash_verified=False,finance_verified=False))
        functions['validate'](facts)
        source_targets=(before['receiver'],before['receiver_fn'],before['implicit'],row['native'].__func__,
            before['markets'],before['market'],before['https']['session'],before['https']['adapter'],
            *before['transport']['targets'],*(item[0] for item in before['https']['roles'].values()))
        origin=dict(functions=functions,bindings=bindings,profiles=row['profiles'],full_profiles=canonical(profiles),
            source_targets=source_targets,checked=checked,
            checked_pin=row['checked_pin'],owner_observation=owner['owner_observation'],owner_sha256=owner['owner_sha256'],
            registration=canonical(owner['registration']),facts_sha256=digest(facts),
            receiver_proof=dict(exchange=invocation.recorder.owner.ex,receiver=before['receiver'],local=before['local'],
                generation=before['generation'],receiver_fn=before['receiver_fn'],receiver_sha=before['receiver_sha'],
                router=before['router'],router_profiles=before['router_profiles'],native=row['native'],role=row['role'],
                implicit=before['implicit'],descriptor=before['descriptor'],transport=before['transport'],https=before['https'],
                markets=before['markets'],market=before['market'],routing=before['routing']))
        retained=owner['lease'].setdefault('admin_observations',[])
        if type(retained) is not list or len(retained)>=64:raise ValueError('bounded owner admin observations required')
        if not checked(bindings['_class_fence'],functions['_class_fence']):raise ValueError('admin class checker changed before observation')
        functions['_class_fence'](functions,bindings,checked)
        observation=OriginalFutrendAdminObservation(_SEAL)
        with _LOCK:
            if len(_OBSERVATIONS)>=128:raise ValueError('bounded admin observation capacity')
            if (sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
                    or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT or OriginalFutrendAdminObservation is not _PIN_OBSERVATION
                    or type(_PIN_OBSERVATION) is not type or _PIN_OBSERVATION.__hash__ is not _PIN_OBJECT.__hash__
                    or _PIN_OBSERVATION.__eq__ is not _PIN_OBJECT.__eq__):
                raise ValueError('original observation registry slots required')
            _OBSERVATIONS[observation]=(canonical(facts),origin)
        retained.append(observation)
        contract=sys.modules.get('trading.original_futrend_admin_receipt_contract')
        expected_specs={'original_futrend_entry_admin_receipt_v1':(__name__,
            'inspect_original_futrend_admin_observation','validate_original_futrend_admin_observation',
            'original_futrend_entry_admin_observation_v1'),
            'original_futrend_entry_admin_receipt_v2':(__name__,
            'inspect_original_futrend_admin_observation','validate_original_futrend_admin_observation',
            'original_futrend_entry_admin_observation_v2')}
        if (type(contract) is not ModuleType or vars(contract).get('validate_original_futrend_admin_receipt') is not functions['receipt_validate']
                or vars(contract).get('validate_original_futrend_admin_observation') is not functions['validate']
                or type(vars(contract).get('OBSERVATION_SPECS')) is not dict
                or vars(contract)['OBSERVATION_SPECS']!=expected_specs
                or not checked(bindings['receipt_validate'],functions['receipt_validate'])
                or not checked(bindings['enqueue'],functions['enqueue'])):
            raise ValueError('original admin admission contract changed')
        admission=functions['enqueue'](owner['lease']['binding'],observation).to_native()
        emissions=owner['lease'].setdefault('admin_emissions',[])
        if type(emissions) is not list or len(emissions)>=64:raise ValueError('bounded admin emissions required')
        emissions.append(admission)
        return observation
    finally:row.clear();del leaf


def inspect_original_futrend_admin_observation(observation):
    with _LOCK:
        if (sys.modules.get('builtins') is not _PIN_BUILTINS or globals().get('object',_PIN_OBJECT) is not _PIN_OBJECT
                or vars(_PIN_BUILTINS).get('object') is not _PIN_OBJECT or OriginalFutrendAdminObservation is not _PIN_OBSERVATION
                or type(_PIN_OBSERVATION) is not type or _PIN_OBSERVATION.__hash__ is not _PIN_OBJECT.__hash__
                or _PIN_OBSERVATION.__eq__ is not _PIN_OBJECT.__eq__):
            raise ValueError('original observation registry slots required')
        if type(observation) is not OriginalFutrendAdminObservation or observation not in _OBSERVATIONS:
            raise ValueError('genuine original FUTREND admin observation required')
        raw,origin=_OBSERVATIONS[observation]
    functions=origin['functions'];bindings=origin['bindings'];checked=origin['checked']
    pin=origin['checked_pin']
    if (checked is not pin[0] or checked.__code__ is not pin[1] or checked.__globals__ is not pin[2]
            or checked.__defaults__ is not None or checked.__kwdefaults__ is not None
            or checked.__closure__ is None or len(checked.__closure__)!=len(pin[3])
            or any(c.cell_contents is not original for c,original in zip(checked.__closure__,pin[3],strict=True))):
        raise ValueError('held admin inspector matcher changed')
    for key,fn in functions.items():
        if not checked(bindings[key],fn):raise ValueError('held admin inspector source changed')
    if not checked(bindings['owner_inspect'],functions['owner_inspect']):raise ValueError('held owner inspector changed')
    after,_,profiles,_=functions['_group']()
    if profiles!=origin['profiles'] or any(after[key] is not fn for key,fn in functions.items()):
        raise ValueError('current admin inspector source changed')
    proof=origin['receiver_proof']
    for key in ('receiver','router','same_lease','transport','https','https_role','descriptor'):
        if not checked(bindings[key],functions[key]):raise ValueError('held reader source callee changed')
    receiver,local,generation,receiver_fn,receiver_sha=functions['receiver'](proof['exchange'])
    if not checked(bindings['router'],functions['router']):raise ValueError('retained router changed before call')
    current,router,router_profiles=functions['router'](proof['exchange'])
    if not checked(bindings['same_lease'],functions['same_lease']):raise ValueError('retained lease checker changed before call')
    if (receiver is not proof['receiver'] or current is not receiver or local is not proof['local']
            or type(generation) is not type(proof['generation']) or generation!=proof['generation']
            or receiver_fn is not proof['receiver_fn'] or receiver_sha!=proof['receiver_sha']
            or not functions['same_lease'](router,proof['router']) or router_profiles!=proof['router_profiles']):
        raise ValueError('retained original receiver identity changed')
    for name,key in (('market','sdk_market'),('load_markets','sdk_load_markets'),
                     ('safe_number','sdk_safe_number'),('parse_number','sdk_parse_number')):
        if not checked(bindings[key],functions[key]) or inspect.getattr_static(receiver,name,None) is not functions[key]:
            raise ValueError('retained original SDK method changed')
    for name,key in (('safe_integer','sdk_safe_integer'),('safe_string','sdk_safe_string'),('extend','sdk_extend')):
        target=inspect.getattr_static(receiver,name,None)
        if not checked(bindings[key],functions[key]) or type(target) is not staticmethod or target.__func__ is not functions[key]:
            raise ValueError('retained original SDK static method changed')
    if inspect.getattr_static(receiver,'number',None) is not type(0.0):
        raise ValueError('retained original numeric dispatch changed')
    if not checked(bindings['descriptor'],functions['descriptor']):raise ValueError('retained descriptor checker changed before call')
    if (inspect.getattr_static(receiver,'contractPrivatePostPositionChangeLeverage',None) is not proof['implicit']
            or functions['descriptor'](receiver,proof['native'],proof['role'])!=proof['descriptor']):
        raise ValueError('retained original MEXC descriptor changed')
    if functions['https'].__globals__.get('_bitget_transport_role') is not functions['https_role']:
        raise ValueError('retained original HTTPS role alias changed')
    if not checked(bindings['transport'],functions['transport']):raise ValueError('retained transport checker changed before call')
    functions['transport'](receiver,previous=proof['transport'])
    if not checked(bindings['https'],functions['https']):raise ValueError('retained HTTPS checker changed before call')
    functions['https'](receiver,previous=proof['https'])
    if not checked(bindings['owner_inspect'],functions['owner_inspect']):raise ValueError('held owner inspector changed')
    owner=functions['owner_inspect'](origin['owner_observation']).to_native()
    facts=json.loads(raw);scope=dict(facts['scope'],entry_id=facts['entry_id'],symbol=facts['symbol'],direction=facts['direction'])
    keys=('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity')
    if (type(origin.get('source_targets')) is not tuple or len(origin['source_targets'])<8
            or digest(owner)!=origin['owner_sha256'] or digest(facts)!=origin['facts_sha256']
            or canonical(facts['source_profiles'])!=origin['full_profiles']
            or canonical(owner['native_scope'])!=canonical(scope)
            or canonical({key:owner['generation_registration'][key] for key in keys})!=origin['registration']
            or owner['commit_ack_observation']['first_ack_verified'] is not True
            or type(owner['commit_ack_observation']['monotonic_after_ns']) is not int
            or owner['commit_ack_observation']['monotonic_after_ns']>facts['monotonic_start_ns']):
        raise ValueError('held original owner/admin observation changed')
    if not checked(bindings['validate'],functions['validate']):raise ValueError('admin validator source changed')
    functions['validate'](json.loads(raw))
    if not checked(bindings['_class_fence'],functions['_class_fence']):raise ValueError('admin class checker changed before facts')
    functions['_class_fence'](functions,bindings,checked)
    return _Facts(raw)


def inspect_original_futrend_admin_facts(value):
    functions,bindings,_,checked=_group()
    if not checked(bindings['_class_fence'],functions['_class_fence']):raise ValueError('admin class checker changed before conversion')
    functions['_class_fence'](functions,bindings,checked)
    if type(value) is not _PIN_FACTS or not checked(bindings['facts_native'],functions['facts_native']):
        raise ValueError('original admin facts conversion required')
    return functions['facts_native'](value)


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
