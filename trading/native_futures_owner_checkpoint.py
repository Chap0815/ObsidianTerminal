"""Native FUTURES owner epoch and linear USDT contract/margin observations.

No order intent, price, funding or fee is manufactured. This opt-in DEV proof
borrows only the actual financial pre-INSERT transaction and reads TradeState
without invoking its registry-writing getters. Exported facts are not tokens.
"""
from dataclasses import dataclass
import hashlib
import json
import math
import os
import threading
import time
from weakref import WeakKeyDictionary

from trading.original_persistence_receipts import canonical, digest
from trading.native_spot_owner_checkpoint import _initial, _preinsert, _positive

_SEAL = object()
_CHECKPOINTS = WeakKeyDictionary()
_LOCK_TYPE = type(threading.Lock())
_SCOPE = ('bot', 'mode', 'venue', 'market_type', 'account_scope')
_FLAGS = dict(current_claim_read_verified=True, original_owner_write_verified=True,
    source_authority_verified=False, account_truth_verified=False,
    original_caller_link_verified=False, original_first_ack_verified=False,
    private_fill_verified=False, paid_fee_knownness_verified=False,
    cash_label_qualified=False, serving_authorized=False)
_TIME_ROLE = dict(module='core.database', qualname='upsert_open_position',
    semantics='original_registry_first_nonempty_provisional_time')
_MARGIN_ROLE = dict(module='bot_utils.futures_order', qualname='filled_margin_usdt',
    semantics='original_linear_contract_margin_then_round_6')


class NativeFuturesOwnerCheckpoint:
    __slots__ = ('__weakref__',)

    def __new__(cls, seal=None):
        if seal is not _SEAL:
            raise TypeError('registered native futures owner checkpoint required')
        return super().__new__(cls)

    @property
    def state(self):return 'observed'

    def __copy__(self):raise TypeError('native futures owner checkpoint cannot be copied')
    def __deepcopy__(self, memo):raise TypeError('native futures owner checkpoint cannot be copied')
    def __reduce_ex__(self, protocol):raise TypeError('native futures owner checkpoint cannot be serialized')


@dataclass(frozen=True, slots=True)
class NativeFuturesOwnerUnavailable:
    reason_code: str
    state: str = 'unavailable'

    def to_native(self):
        return dict(state=self.state, reason_code=self.reason_code,
            verification_flags={key:False for key in _FLAGS})


@dataclass(frozen=True, slots=True)
class NativeFuturesOwnerFacts:
    canonical_bytes: bytes

    def to_native(self):return json.loads(self.canonical_bytes)


def _number(value):
    try:valid = type(value) in (int, float) and math.isfinite(value)
    except OverflowError:valid = False
    if not valid:raise ValueError('finite native futures numeric operand required')
    return float(value)


def _entry(host, scope, entry_id, symbol, direction, deadline):
    from bot_utils.trade_state import TradeState
    from trading.native_finance_receipt_contract import _text
    state, exchange = getattr(host,'state',None), getattr(host,'ex',None)
    if (getattr(host,'BOT_NAME',None)!='FUTURES' or type(getattr(host,'simulation',None)) is not bool
            or host.simulation or type(state) is not TradeState or state._is_futures is not True
            or state._bot_name!='FUTURES' or getattr(exchange,'id',None)!=scope['venue']
            or type(getattr(state,'_lock',None)) is not _LOCK_TYPE):
        raise ValueError('native FUTURES state and host required')
    remaining = min(2., deadline-time.monotonic())
    if remaining<=0 or not state._lock.acquire(timeout=remaining):
        raise ValueError('native FUTURES state read deadline elapsed')
    try:
        row = state._trades.get(symbol)
        if type(row) is not dict:raise ValueError('native FUTURES entry absent')
        raw = canonical(row)
        if len(raw)>65536:raise ValueError('native FUTURES state byte budget')
        row=json.loads(raw);revision=state._rev
    finally:state._lock.release()
    if (row.get('entry_id')!=entry_id or row.get('position_type')!=direction
            or row.get('provisional') is not False or row.get('entry_price_unverified') is not False
            or row.get('adopted',False) is not False or type(revision) is not int or revision<0):
        raise ValueError('native FUTURES entry generation unready')
    _text(row.get('buy_time'),64)
    mode=row.get('margin_mode')
    if mode not in ('isolated','cross'):raise ValueError('original FUTURES margin mode absent')
    pin=dict(entry_id=entry_id,buy_time=row['buy_time'],buy_price=_positive(row.get('buy')),
        original_amount=_positive(row.get('original_amount')),
        entry_contract_size=_positive(row.get('entry_contract_size')),leverage=_positive(row.get('leverage')),
        margin_mode=mode,state_row_sha256=hashlib.sha256(raw).hexdigest(),state_revision=revision)
    if _number(row.get('amount'))<0 or _number(row.get('invested_usdt'))<0:
        raise ValueError('negative FUTURES remaining quantity or margin')
    return state,exchange,pin,row


def _units(exchange, symbol, pin, observation):
    from trading.native_training_qualification import _origin
    from trading.native_finance_receipt_contract import _text
    market_symbol=symbol+'/USDT:USDT'
    markets=getattr(exchange,'markets',None)
    market=markets.get(market_symbol) if type(markets) is dict else None
    if (type(market) is not dict or market.get('symbol')!=market_symbol or market.get('base')!=symbol
            or market.get('quote')!='USDT' or market.get('settle')!='USDT'
            or market.get('type')!='swap' or market.get('swap') is not True
            or market.get('contract') is not True or market.get('linear') is not True
            or market.get('inverse') is not False):
        raise ValueError('native linear USDT-settled swap metadata required')
    _text(market.get('id'),64)
    cs=_positive(market.get('contractSize'))
    original_extra=json.loads(observation['actual_claim_params'][4])
    if (_number(cs)!=_number(pin['entry_contract_size'])
            or _number(cs)!=_number(_positive(original_extra.get('entry_contract_size')))):
        raise ValueError('original claim/state/market contract multipliers differ')
    calculate,policy=_origin('bot_utils.futures_order','filled_margin_usdt')
    margin,from_fill=calculate(pin['original_amount'],cs,pin['buy_price'],pin['leverage'],0.)
    if from_fill is not True:raise ValueError('native actual filled contract margin unavailable')
    notional=_positive(_number(pin['original_amount'])*_number(cs)*_number(pin['buy_price']))
    rounded=_positive(round(float(margin),6))
    return dict(market_symbol=market_symbol,market_id=market['id'],quote_currency='USDT',
        settlement_currency='USDT',linear=True,quantity_unit='contracts',contract_size_unit='base_per_contract',
        invested_usdt_unit='initial_margin_usdt',contract_size=cs,
        original_filled_notional_usdt=notional,original_filled_margin_usdt=rounded,
        margin_policy_ref=dict(_MARGIN_ROLE,loaded_manifest_sha256=policy.sha256))


def _current(sql, scope, entry_id, symbol, direction, observation, pin, row):
    from core.database import _strict_claim_extra_object,_trade_timestamp_db
    from trading.native_training_qualification import _origin
    _,policy=_origin('core.database','upsert_open_position')
    rows=sql('SELECT bot_name,symbol,position_type,state,CASE WHEN length(extra_json)<=65536 '
        'THEN extra_json END,opened_at,buy_price,buy_time,leverage,amount,invested_usdt '
        'FROM main.bot_open_positions WHERE bot_name=? AND symbol=? LIMIT 2',('FUTURES',symbol)).fetchall()
    if len(rows)!=1:raise ValueError('current FUTURES owner missing or ambiguous')
    claim=rows[0];extra=_strict_claim_extra_object(claim[4])
    if (tuple(claim[:3])!=('FUTURES',symbol,direction) or claim[3] not in ('OPEN','CLAIMING')
            or type(extra) is not dict or extra.get('entry_id')!=entry_id
            or claim[5]!=observation['claim_effect']['opened_at']
            or _number(claim[6])!=_number(pin['buy_price']) or _number(claim[8])!=_number(pin['leverage'])
            or _number(extra.get('original_amount'))!=_number(pin['original_amount'])
            or _number(extra.get('entry_contract_size'))!=_number(pin['entry_contract_size'])
            or extra.get('margin_mode')!=pin['margin_mode']
            or _number(claim[9])!=_number(row['amount']) or _number(claim[10])!=_number(row['invested_usdt'])):
        raise ValueError('current FUTURES epoch, state, contract or margin differs')
    if _trade_timestamp_db(claim[7],'original registry provisional buy time')[0]!=claim[7]:
        raise ValueError('canonical original FUTURES registry buy time required')
    return dict(bot_name='FUTURES',symbol=symbol,position_type=direction,state=claim[3],entry_id=entry_id,
        extra_json_sha256=hashlib.sha256(claim[4].encode()).hexdigest(),opened_at=claim[5],buy_time=claim[7],
        buy_time_policy_ref=dict(_TIME_ROLE,loaded_manifest_sha256=policy.sha256))


def _observe(host,*,connection,journal_capability,owner_journal_capability,owner_observation,
        expected_scope,entry_id,symbol,direction,deadline,transaction_guard,actual_params):
    from trading import native_finance_journal as finance
    from trading.native_finance_receipt_contract import _scope,_text
    from trading.native_training_qualification import _origin
    from trading.original_feature_observation import _sample
    from core.database import _base_symbol
    if type(deadline) not in (int,float) or not time.monotonic()<deadline<float('inf'):
        raise ValueError('finite future FUTURES checkpoint deadline required')
    _scope(expected_scope);scope=json.loads(canonical(expected_scope));_text(entry_id,64);_text(symbol,64)
    if (scope['bot']!='FUTURES' or scope['mode']!='LIVE' or scope['market_type']!='swap'
            or direction not in ('LONG','SHORT') or _base_symbol(symbol)!=symbol):
        raise ValueError('exact original live FUTURES scope required')
    before=time.monotonic_ns();clock_before=_sample()[0]
    frame,values=_preinsert(transaction_guard,connection,journal_capability,actual_params)
    registration=finance.inspect_native_finance_journal(journal_capability,connection=connection).to_native()
    inspect_journal,_=_origin('trading.native_owner_write_journal','inspect_native_owner_write_journal')
    own=inspect_journal(owner_journal_capability,connection=connection).to_native()['generation_registration']
    inspect_observation,_=_origin('trading.native_owner_write_journal','inspect_native_owner_write_observation')
    observation=inspect_observation(owner_observation).to_native()
    for key in ('generation_id','registration_ref','registry_namespace_sha256','database_identity','registry_identity'):
        if canonical(own[key])!=canonical(registration[key]) or canonical(observation['generation_registration'][key])!=canonical(registration[key]):
            raise ValueError('original FUTURES owner physical generation differs')
    source_scope=observation['native_scope']
    if (any(canonical(source_scope[k])!=canonical(scope[k]) for k in _SCOPE)
            or source_scope['entry_id']!=entry_id or source_scope['symbol']!=symbol or source_scope['direction']!=direction):
        raise ValueError('original FUTURES owner has another subject')
    state,exchange,pin,row=_entry(host,scope,entry_id,symbol,direction,deadline)
    units=_units(exchange,symbol,pin,observation)
    def body():
        sql=lambda statement,parameters=():finance._sql(connection,deadline,statement,parameters)
        _initial(sql,observation)
        return _current(sql,scope,entry_id,symbol,direction,observation,pin,row)
    result=finance._operation(connection,deadline,body,borrow=True)
    if result['state']!='ok':raise ValueError('native FUTURES owner snapshot unavailable')
    again_state,again_exchange,again_pin,again_row=_entry(host,scope,entry_id,symbol,direction,deadline)
    if (again_state is not state or again_exchange is not exchange or canonical(again_pin)!=canonical(pin)
            or canonical(_units(exchange,symbol,again_pin,observation))!=canonical(units)):
        raise ValueError('native FUTURES unit or state basis changed during owner read')
    final_frame,_=_preinsert(transaction_guard,connection,journal_capability,actual_params)
    if canonical(final_frame)!=canonical(frame):raise ValueError('native FUTURES financial frame changed')
    clock_after=_sample()[0];after=time.monotonic_ns()
    if time.monotonic()>=deadline:raise ValueError('native FUTURES owner deadline elapsed')
    facts=dict(schema_version=1,kind='native_futures_owner_checkpoint_v1',scope=scope,
        entry_id=entry_id,symbol=symbol,direction=direction,generation_id=registration['generation_id'],
        journal_registration_ref=registration['registration_ref'],database_identity=registration['database_identity'],
        owner_write_observation=observation,claim=result['data'],state_entry_pin=pin,unit_basis=units,
        request_frame={k:frame[k] for k in ('request_frame_id','actual_params_sha256','frame_loaded_manifest_sha256')},
        observation=dict(monotonic_before_ns=before,monotonic_after_ns=after,clock_before=clock_before,
            clock_after=clock_after,first_ack_verified=False,snapshot_kind='original_save_trade_db_transaction'),
        verification_flags=dict(_FLAGS))
    facts['owner_checkpoint_sha256']=digest(facts)
    validate_native_futures_owner_checkpoint(facts,registration=registration,
        scope=dict(scope,entry_id=entry_id,symbol=symbol,direction=direction),values=values)
    return facts,state,exchange,pin,units


def observe_native_futures_owner_checkpoint(host,*,connection,journal_capability,owner_journal_capability,
        owner_observation,expected_scope,entry_id,symbol,direction,deadline,transaction_guard,actual_params):
    options=dict(connection=connection,journal_capability=journal_capability,owner_journal_capability=owner_journal_capability,
        owner_observation=owner_observation,expected_scope=expected_scope,entry_id=entry_id,symbol=symbol,
        direction=direction,deadline=deadline,transaction_guard=transaction_guard,actual_params=actual_params)
    try:facts,state,exchange,pin,units=_observe(host,**options)
    except (ValueError,TypeError):return NativeFuturesOwnerUnavailable('native_futures_owner_epoch_state_or_units_unavailable')
    if len(_CHECKPOINTS)>=256:return NativeFuturesOwnerUnavailable('native_futures_owner_checkpoint_budget')
    token=NativeFuturesOwnerCheckpoint(_SEAL)
    _CHECKPOINTS[token]=dict(pid=os.getpid(),thread=threading.get_ident(),host=host,state=state,exchange=exchange,
        pin=pin,units=units,options=options,raw=canonical(facts))
    return token


def inspect_native_futures_owner_checkpoint(checkpoint,*,connection=None,generation_id=None,transaction_guard=None):
    value=_CHECKPOINTS.get(checkpoint) if type(checkpoint) is NativeFuturesOwnerCheckpoint else None
    if value is None:raise ValueError('registered native FUTURES checkpoint required')
    options=value['options'];facts=json.loads(value['raw'])
    if (value['pid']!=os.getpid() or value['thread']!=threading.get_ident()
            or connection is not None and connection is not options['connection']
            or generation_id is not None and generation_id!=facts['generation_id']
            or transaction_guard is not options['transaction_guard']):
        raise ValueError('native FUTURES checkpoint binding changed')
    current,state,exchange,pin,units=_observe(value['host'],**options)
    if (state is not value['state'] or exchange is not value['exchange'] or canonical(pin)!=canonical(value['pin'])
            or canonical(units)!=canonical(value['units']) or canonical(current['claim'])!=canonical(facts['claim'])
            or canonical(current['owner_write_observation'])!=canonical(facts['owner_write_observation'])):
        raise ValueError('native FUTURES owner checkpoint current subject changed')
    return NativeFuturesOwnerFacts(value['raw'])


def release_native_futures_owner_checkpoint(checkpoint):
    if type(checkpoint) is not NativeFuturesOwnerCheckpoint:raise ValueError('native FUTURES checkpoint required')
    value=_CHECKPOINTS.get(checkpoint)
    if value is None:return False
    if (value['pid'],value['thread'])!=(os.getpid(),threading.get_ident()):raise ValueError('foreign FUTURES checkpoint actor')
    del _CHECKPOINTS[checkpoint]
    return True


def validate_native_futures_owner_checkpoint(value,*,registration,scope,values):
    """Closed historical data validation only; no native token is issued."""
    from trading.native_finance_receipt_contract import _shape,_equal,_scope,_hex,_text,_integer,_clock
    from trading.native_owner_write_receipt_contract import validate_native_owner_write_observation
    from trading.native_finance_journal import TRADE_COLUMNS
    from core.database import _trade_timestamp_db
    _shape(value,('schema_version','kind','scope','entry_id','symbol','direction','generation_id',
        'journal_registration_ref','database_identity','owner_write_observation','claim','state_entry_pin',
        'unit_basis','request_frame','observation','verification_flags','owner_checkpoint_sha256'))
    if type(value['schema_version']) is not int or value['schema_version']!=1 or value['kind']!='native_futures_owner_checkpoint_v1':
        raise ValueError('closed native FUTURES checkpoint required')
    _scope(value['scope']);_equal(value['scope'],{k:scope[k] for k in _SCOPE})
    if scope['bot']!='FUTURES' or scope['mode']!='LIVE' or scope['market_type']!='swap' or scope['direction'] not in ('LONG','SHORT'):
        raise ValueError('original live FUTURES owner subject required')
    for key in ('entry_id','symbol','direction'):_equal(value[key],scope[key])
    _equal(values['bot_name'],'FUTURES');_equal(values['is_sim'],0);_equal(values['is_futures'],1)
    _equal(value['entry_id'],values['entry_id']);_equal(value['symbol'],values['symbol']);_equal(value['direction'],values['position_type'])
    for key,regkey in (('generation_id','generation_id'),('journal_registration_ref','registration_ref'),('database_identity','database_identity')):_equal(value[key],registration[regkey])
    owner=validate_native_owner_write_observation(value['owner_write_observation'])
    for key,regkey in (('generation_id','generation_id'),('journal_registration_ref','registration_ref'),('database_identity','database_identity')):_equal(value[key],owner['generation_registration'][regkey])
    _equal(owner['native_scope'],{**value['scope'],**{k:value[k] for k in ('entry_id','symbol','direction')}})
    claim=value['claim'];_shape(claim,('bot_name','symbol','position_type','state','entry_id','extra_json_sha256','opened_at','buy_time','buy_time_policy_ref'))
    _equal(claim['bot_name'],'FUTURES');_equal(claim['symbol'],value['symbol']);_equal(claim['entry_id'],value['entry_id']);_equal(claim['position_type'],value['direction'])
    if claim['state'] not in ('OPEN','CLAIMING'):raise ValueError('current FUTURES owner epoch absent')
    _hex(claim['extra_json_sha256']);_equal(claim['opened_at'],owner['claim_effect']['opened_at'])
    _equal(_trade_timestamp_db(claim['buy_time'],'original FUTURES registry provisional buy time')[0],claim['buy_time'])
    policy=claim['buy_time_policy_ref'];_shape(policy,(*_TIME_ROLE,'loaded_manifest_sha256'))
    for key,expected in _TIME_ROLE.items():_equal(policy[key],expected)
    _hex(policy['loaded_manifest_sha256'])
    pin=value['state_entry_pin'];_shape(pin,('entry_id','buy_time','buy_price','original_amount','entry_contract_size','leverage','margin_mode','state_row_sha256','state_revision'))
    _equal(pin['entry_id'],value['entry_id']);_hex(pin['state_row_sha256']);_integer(pin['state_revision'])
    for key in ('buy_price','original_amount','entry_contract_size','leverage'):_positive(pin[key])
    if pin['margin_mode'] not in ('isolated','cross'):raise ValueError('original FUTURES margin mode absent')
    if _number(pin['buy_price'])!=_number(values['buy_price']) or _number(pin['leverage'])!=_number(values['leverage']):raise ValueError('FUTURES price or leverage differs from SQL')
    _equal(_trade_timestamp_db(pin['buy_time'],'priced FUTURES state buy time')[0],values['buy_time'])
    units=value['unit_basis'];_shape(units,('market_symbol','market_id','quote_currency','settlement_currency','linear',
        'quantity_unit','contract_size_unit','invested_usdt_unit','contract_size','original_filled_notional_usdt',
        'original_filled_margin_usdt','margin_policy_ref'))
    _equal(units['market_symbol'],value['symbol']+'/USDT:USDT');_text(units['market_id'],64)
    for key,expected in dict(quote_currency='USDT',settlement_currency='USDT',linear=True,quantity_unit='contracts',
            contract_size_unit='base_per_contract',invested_usdt_unit='initial_margin_usdt').items():_equal(units[key],expected)
    cs=_positive(units['contract_size'])
    if _number(cs)!=_number(pin['entry_contract_size']):raise ValueError('FUTURES contract units differ')
    extra=json.loads(owner['actual_claim_params'][4])
    if _number(_positive(extra.get('entry_contract_size')))!=_number(cs):raise ValueError('original claim contract multiplier differs')
    notional=_positive(_number(pin['original_amount'])*_number(cs)*_number(pin['buy_price']))
    if _number(units['original_filled_notional_usdt'])!=_number(notional):raise ValueError('FUTURES filled notional differs')
    margin=_positive(round(notional/_number(pin['leverage']),6))
    if _number(units['original_filled_margin_usdt'])!=_number(margin):raise ValueError('FUTURES filled margin differs')
    paid_basis=_number(values['invested_usdt'])
    if paid_basis<=0 or paid_basis>margin and not math.isclose(paid_basis,margin,rel_tol=1e-12,abs_tol=0):
        raise ValueError('closed FUTURES margin exceeds actual original filled margin')
    policy=units['margin_policy_ref'];_shape(policy,(*_MARGIN_ROLE,'loaded_manifest_sha256'))
    for key,expected in _MARGIN_ROLE.items():_equal(policy[key],expected)
    _hex(policy['loaded_manifest_sha256'])
    frame=value['request_frame'];_shape(frame,('request_frame_id','actual_params_sha256','frame_loaded_manifest_sha256'))
    _hex(frame['request_frame_id'],32);_hex(frame['frame_loaded_manifest_sha256']);_equal(frame['actual_params_sha256'],digest(tuple(values[k] for k in TRADE_COLUMNS)))
    span=value['observation'];_shape(span,('monotonic_before_ns','monotonic_after_ns','clock_before','clock_after','first_ack_verified','snapshot_kind'))
    _integer(span['monotonic_before_ns']);_integer(span['monotonic_after_ns'])
    if (span['monotonic_before_ns']>span['monotonic_after_ns'] or span['first_ack_verified'] is not False
            or span['snapshot_kind']!='original_save_trade_db_transaction'
            or owner['commit_ack_observation']['monotonic_sampled_ns']>span['monotonic_before_ns']
            or owner['read_observation']['monotonic_after_ns']>span['monotonic_before_ns']):raise ValueError('original FUTURES owner/read order invalid')
    for clock in (span['clock_before'],span['clock_after']):
        _clock(clock)
        if clock['status']=='known' and not span['monotonic_before_ns']<=clock['monotonic_before_ns']<=clock['monotonic_after_ns']<=span['monotonic_after_ns']:
            raise ValueError('FUTURES clock sample outside original observation')
    _equal(value['verification_flags'],_FLAGS)
    _equal(value['owner_checkpoint_sha256'],digest({k:v for k,v in value.items() if k!='owner_checkpoint_sha256'}))
    return value
