"""Bounded original terminal-order consumption DATA for FUTREND recovery.

Order IDs and deal IDs remain distinct. Missing or ambiguous evidence is not a
fill, private-fee, account or issuer grant. Existing deal ledgers are untouched.
"""
import hashlib
import json
import math
from datetime import datetime, timezone
from copy import deepcopy

from trading.futures_reduce_fill_ledger import FIELD as DEAL_FIELD, runtime_scope, validate_ledger

FIELD='futrend_original_order_coverage_v1'

def _raw(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode('utf8')

def _text(value):
    if type(value) is not str or not value or value!=value.strip() or len(value)>256 or any(ord(c)<32 or ord(c)==127 for c in value):
        raise ValueError('bounded original order identity required')
    return value

def _amount(value):
    if type(value) not in (int,float) or not math.isfinite(value) or value<=0:
        raise ValueError('positive finite original order contracts required')
    return value

def _equal(left,right):
    return math.isclose(left,right,rel_tol=1e-9,abs_tol=1e-12)

def _validate(value, *, bot=None, symbol=None, row=None):
    if type(value) is not dict or set(value)!={'schema','entry_id','symbol','position_type','buy_time','scope','original_contracts','orders'}:
        raise ValueError('closed original order coverage required')
    if type(value['schema']) is not int or value['schema']!=1:
        raise ValueError('original order coverage schema required')
    skeleton=dict(schema=1,entry_id=value['entry_id'],symbol=value['symbol'],position_type=value['position_type'],
        buy_time=value['buy_time'],scope=value['scope'],unit='contracts',original_contracts=value['original_contracts'],fills=[])
    validate_ledger(skeleton,row=row,symbol=symbol,scope=None if bot is None else runtime_scope(bot))
    entries=value['orders']
    if type(entries) is not list or not 1<=len(entries)<=128 or len(_raw(value))>32768:
        raise ValueError('bounded original order reservations required')
    identities=set(); clients=set(); consumers=set(); total=0
    earliest=int(datetime.strptime(value['buy_time'],'%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc).timestamp()*1000)+1000
    for entry in entries:
        if type(entry) is not dict or set(entry)!={'order_id','client_id','status','quantity','timestamp_ms','order_sha256','consumer_id'}:
            raise ValueError('closed order reservation required')
        identity=_text(entry['order_id']);client=_text(entry['client_id']);consumer=_text(entry['consumer_id'])
        if identity in identities or client in clients or consumer in consumers or entry['status']!='closed':
            raise ValueError('distinct terminal original orders required')
        identities.add(identity);clients.add(client);consumers.add(consumer);quantity=_amount(entry['quantity']);total+=quantity
        if type(entry['timestamp_ms']) is not int or not earliest<=entry['timestamp_ms']<2**63:
            raise ValueError('original order timestamp required')
        digest=entry['order_sha256']
        if type(digest) is not str or len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest):
            raise ValueError('original order digest required')
        snapshot=dict(order_id=identity,client_id=client,status='closed',quantity=quantity,
            timestamp_ms=entry['timestamp_ms'],symbol=value['symbol'],
            side='sell' if value['position_type']=='LONG' else 'buy',position_type=value['position_type'])
        if digest!=hashlib.sha256(_raw(snapshot)).hexdigest():
            raise ValueError('original order snapshot changed')
        allowed=('original-partial:'+client,'offline-final:'+value['entry_id']+':'+format(quantity,'.12g'))
        if consumer not in allowed:raise ValueError('original order consumer differs')
    if not math.isfinite(total) or total>value['original_contracts'] and not _equal(total,value['original_contracts']):
        raise ValueError('original position overallocated')
    return deepcopy(value)

def append_order(bot, symbol, row, order, *, quantity, client_id, consumer_id):
    """Accept only the actual matching fully terminal cumulative order object."""
    from bot_utils.futures_order import (_order_request_conflicts, order_id_text_or_none,
        _explicit_order_ids, _explicit_client_order_ids)
    if bot.BOT_NAME!='FUTREND' or getattr(bot,'simulation',None) is not False or getattr(bot.ex,'id',None)!='mexc':
        raise ValueError('FUTREND LIVE original order required')
    if type(row) is not dict or type(order) is not dict or any(row.get(k) not in (None,False) for k in ('claim_registry_pending','claim_conflict','unpriced_external_partials')):
        raise ValueError('original order generation is unresolved')
    quantity=_amount(quantity);_text(client_id);_text(consumer_id)
    oid=order_id_text_or_none(order.get('id'));_text(oid)
    if _explicit_order_ids(order)!={oid} or _explicit_client_order_ids(order)!={client_id}:
        raise ValueError('original order and client identities required')
    filled=_amount(order.get('filled'));requested=_amount(order.get('amount'))
    if order.get('status')!='closed' or not _equal(filled,quantity) or not _equal(requested,quantity):
        raise ValueError('complete original terminal cumulative order required')
    info=order.get('info')
    if type(info) is not dict or type(info.get('state')) not in (int,str) or info.get('state') not in (3,'3'):
        raise ValueError('original MEXC terminal state required')
    if info.get('symbol')!=symbol.replace('/USDT:USDT','_USDT'):
        raise ValueError('original MEXC order symbol differs')
    if type(info.get('side')) not in (int,str) or info.get('side') not in ((4,'4') if row.get('position_type')=='LONG' else (2,'2')):
        raise ValueError('original MEXC close direction differs')
    expected_position=1 if row.get('position_type')=='LONG' else 2
    if type(info.get('positionType')) not in (int,str) or info.get('positionType') not in (expected_position,str(expected_position)):
        raise ValueError('original MEXC position side differs')
    for key in ('vol','dealVol'):
        value=info.get(key)
        if type(value) not in (str,int,float) or type(value) is str and (not value.isascii() or len(value)>64):
            raise ValueError('bounded original MEXC cumulative amounts required')
    try:
        raw_requested=float(info['vol']);raw_filled=float(info['dealVol'])
    except (KeyError,TypeError,ValueError,OverflowError):
        raise ValueError('original MEXC cumulative amounts required') from None
    if not _equal(_amount(raw_requested),quantity) or not _equal(_amount(raw_filled),quantity):
        raise ValueError('original MEXC cumulative amounts differ')
    side='sell' if row.get('position_type')=='LONG' else 'buy'
    if _order_request_conflicts(order,symbol,side,row.get('position_type'),getattr(bot.ex,'id',None),
            expected_reduce_only=True,allow_one_way_position_side=True,expected_client_id=client_id,expected_amount=quantity):
        raise ValueError('terminal order conflicts with original intent')
    raw_time=info.get('createTime')
    if type(raw_time) not in (int,str) or not str(raw_time).isascii() or not str(raw_time).isdigit() or len(str(raw_time))>19 or int(raw_time)<=0:
        raise ValueError('original MEXC order timestamp differs')
    if 'timestamp' not in order and set(order)=={'id','clientOrderId','symbol','side','status','filled','amount','average','info','_bot_recovery_conflict'} and order['_bot_recovery_conflict'] is False:
        timestamp=int(raw_time)  # Exact MEXC externalOid retry snapshot carries venue time only in info.
    else:
        timestamp=order.get('timestamp')
    if type(timestamp) is not int or timestamp<=0:raise ValueError('original order timestamp required')
    if int(raw_time)!=timestamp:raise ValueError('original MEXC order timestamp differs')
    snapshot=dict(order_id=oid,client_id=client_id,status='closed',quantity=filled,
        timestamp_ms=timestamp,symbol=symbol,side=side,position_type=row.get('position_type'))
    entry=dict(order_id=oid,client_id=client_id,status='closed',quantity=filled,timestamp_ms=timestamp,
        order_sha256=hashlib.sha256(_raw(snapshot)).hexdigest(),consumer_id=consumer_id)
    if FIELD in row:
        value=_validate(row[FIELD],bot=bot,symbol=symbol,row=row)
    else:
        if (row.get('partial_sold') is True or row.get('accounting_pending_partials') or DEAL_FIELD in row
                or not _equal(_amount(row.get('original_amount')),_amount(row.get('amount')))):
            raise ValueError('unknown prior consumption cannot be backfilled')
        value=dict(schema=1,entry_id=row.get('entry_id'),symbol=symbol,position_type=row.get('position_type'),
            buy_time=row.get('buy_time'),scope=runtime_scope(bot),original_contracts=row.get('original_amount'),orders=[])
    if any(x['order_id']==oid or x['consumer_id']==consumer_id for x in value['orders']):
        raise ValueError('original order already reserved')
    value['orders'].append(entry)
    return _validate(value,bot=bot,symbol=symbol,row=row)

def final_reserved(bot,symbol,row,quantity):
    value=_validate(row.get(FIELD),bot=bot,symbol=symbol,row=row)
    target='offline-final:'+_text(row.get('entry_id'))+':'+format(_amount(quantity),'.12g')
    matches=[entry for entry in value['orders'] if entry['consumer_id']==target]
    partial=[entry for entry in value['orders'] if entry['consumer_id']=='original-partial:'+entry['client_id']]
    return (row.get('partial_sold') is True and row.get('accounting_pending') is True
        and not row.get('accounting_pending_partials') and not row.get('unpriced_external_partials')
        and len(value['orders'])==2 and len(partial)==1 and len(matches)==1
        and matches[0]['order_id']==row.get('accounting_pending_exchange_order_id')
        and _equal(matches[0]['quantity'],quantity) and _equal(_amount(row.get('amount')),quantity)
        and _equal(partial[0]['quantity'],value['original_contracts']-quantity)
        and _equal(sum(entry['quantity'] for entry in value['orders']),value['original_contracts']))

def history_order_is_reserved(bot,symbol,row,trade):
    """Only explicit matching unified/native order IDs can exclude a deal."""
    from bot_utils.futures_order import order_id_text_or_none
    value=_validate(row.get(FIELD),bot=bot,symbol=symbol,row=row)
    if type(trade) is not dict or type(trade.get('info')) is not dict:
        raise ValueError('actual private deal order association required')
    unified=order_id_text_or_none(trade.get('order'));native=order_id_text_or_none(trade['info'].get('orderId'))
    if unified is None or native is None or unified!=native:
        raise ValueError('actual private deal order identity unavailable')
    return any(entry['order_id']==unified for entry in value['orders'])



def validate_reserved_history_prepass(bot,symbol,row,close_trades):
    """Check every eligible close deal before any history allocation occurs."""
    from bot_utils.futures_order import order_id_text_or_none
    value=_validate(row.get(FIELD),bot=bot,symbol=symbol,row=row)
    if type(close_trades) is not list or len(close_trades)>50:
        raise ValueError('bounded original close history required')
    reservations={entry['order_id']:entry for entry in value['orders']}
    totals={}
    for timestamp,trade,is_close in close_trades:
        if type(trade) is not dict or type(trade.get('info')) is not dict:
            raise ValueError('original private deal required')
        info=trade['info'];unified=order_id_text_or_none(trade.get('order'))
        native=order_id_text_or_none(info.get('orderId'))
        if type(is_close) is not bool:
            raise ValueError('original close classification required')
        if unified is None or native is None or unified!=native:
            if is_close or unified in reservations or native in reservations:
                raise ValueError('actual private deal order identity unavailable')
            continue
        entry=reservations.get(unified)
        if entry is None:
            continue
        if not is_close:
            raise ValueError('reserved order has conflicting deal side')
        deal_id=order_id_text_or_none(trade.get('id'));raw_id=order_id_text_or_none(info.get('id'))
        if not deal_id or deal_id!=raw_id or trade.get('symbol')!=symbol:
            raise ValueError('reserved deal identity or symbol differs')
        side=4 if value['position_type']=='LONG' else 2
        if type(info.get('side')) not in (int,str) or info.get('side') not in (side,str(side)):
            raise ValueError('reserved deal position side differs')
        if info.get('symbol')!=symbol.replace('/USDT:USDT','_USDT'):
            raise ValueError('reserved native deal symbol differs')
        raw_time=info.get('timestamp')
        if (type(raw_time) not in (int,str) or not str(raw_time).isascii() or len(str(raw_time))>19
                or not str(raw_time).isdigit() or type(timestamp) not in (int,float)
                or not math.isfinite(timestamp) or timestamp!=int(raw_time)
                or trade.get('timestamp')!=timestamp or timestamp<entry['timestamp_ms']):
            raise ValueError('reserved deal time differs')
        raw_qty=info.get('vol');raw_price=info.get('price')
        for field in (raw_qty,raw_price):
            if type(field) not in (int,float,str) or type(field) is str and (not field.isascii() or len(field)>64):
                raise ValueError('bounded reserved deal fields required')
        try:raw_qty=float(raw_qty);raw_price=float(raw_price)
        except (ValueError,TypeError,OverflowError):raise ValueError('reserved native deal fields invalid') from None
        quantity=_amount(trade.get('amount'));price=_amount(trade.get('price'))
        if not _equal(_amount(raw_qty),quantity) or not _equal(_amount(raw_price),price):
            raise ValueError('reserved deal amounts or price differ')
        total=totals.get(unified,0.)+quantity
        if not math.isfinite(total) or total>entry['quantity'] and not _equal(total,entry['quantity']):
            raise ValueError('reserved order deal quantity exceeds original terminal order')
        totals[unified]=total
    return frozenset(totals)


def validate_order_coverage(value, *, row=None, symbol=None):
    """Validate stored DATA without adopting a runtime/account capability."""
    return _validate(value,row=row,symbol=symbol)


def assert_order_coverage_transition(before,after):
    if type(before) is not dict or FIELD not in before:return
    if type(after) is not dict or FIELD not in after or before.get('entry_id')!=after.get('entry_id'):
        raise ValueError('active generation cannot discard order coverage')
    previous=_validate(before[FIELD]);current=_validate(after[FIELD])
    if _raw({k:v for k,v in previous.items() if k!='orders'})!=_raw({k:v for k,v in current.items() if k!='orders'}):
        raise ValueError('original order generation changed')
    if any(not any(_raw(old)==_raw(new) for new in current['orders']) for old in previous['orders']):
        raise ValueError('original order reservation disappeared or changed')
