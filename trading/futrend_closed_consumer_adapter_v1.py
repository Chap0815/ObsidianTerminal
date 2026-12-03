"""Adapters for witnessed FUTREND DAY and individual late-settlement DATA.

The actual DAY and price/event owners retain all source and SQL authority.
One event is not an inventory and cannot by itself qualify a training label.
"""


def read_actual_futrend_ui_day_v1(connection, *, runtime_scope, day, as_of_ms=None):
    """Project a real DAY snapshot into UI fields on the caller's read TX."""
    import math
    from core import futrend_cash_day_v4 as day_owner
    from trading.native_training_qualification import _origin
    reader,proof=_origin(day_owner.__name__,'read_actual_futrend_day_v4')
    scope_reader,scope_proof=_origin(day_owner.__name__,'_scope_data')
    if (reader is not day_owner.read_actual_futrend_day_v4 or not proof.matches(reader)
            or scope_reader is not day_owner._scope_data or not scope_proof.matches(scope_reader)):
        raise ValueError('actual FUTREND DAY reader required')
    scope_selector=scope_reader(runtime_scope)
    data=reader(runtime_scope,day,connection=connection,as_of_ms=as_of_ms,
        require_current=as_of_ms is None)
    fields={'schema','kind','scope','day','qualified','profit_exact','profit_usdt',
        'trade_count','position_count','positions_qualified','position_pending_reasons',
        'available_by_ms','snapshot','pending_reasons','source_refs'}
    if (type(data) is not dict or set(data)!=fields or type(data['schema']) is not int or data['schema']!=4
            or data['kind']!='actual_futrend_day_v4' or data['scope']!=runtime_scope or data['day']!=day
            or type(data['qualified']) is not bool or type(data['pending_reasons']) is not list
            or type(data['source_refs']) is not list or type(data['positions_qualified']) is not bool
            or type(data['position_pending_reasons']) is not list or not proof.matches(reader)
            or day_owner.read_actual_futrend_day_v4 is not reader or day_owner._scope_data is not scope_reader
            or not scope_proof.matches(scope_reader)):
        raise ValueError('actual FUTREND DAY projection differs')
    if data['qualified']:
        if (type(data['profit_usdt']) is not float or not math.isfinite(data['profit_usdt'])
                or type(data['trade_count']) is not int or data['trade_count']<0
                or type(data['available_by_ms']) is not int or data['available_by_ms']<=0
                or type(data['snapshot']['source_epoch']) is not int or data['snapshot']['source_epoch']<0
                or as_of_ms is not None and data['available_by_ms']>as_of_ms):
            raise ValueError('actual witnessed FUTREND DAY values differ')
    elif any(data[name] is not None for name in ('profit_exact','profit_usdt','trade_count')):
        raise ValueError('unqualified FUTREND DAY cannot publish numeric values')
    if data['positions_qualified']:
        if (type(data['position_count']) is not int or data['position_count']<0
                or data['position_pending_reasons'] or type(data['available_by_ms']) is not int
                or data['available_by_ms']<=0 or type(data['snapshot']['source_epoch']) is not int
                or data['snapshot']['source_epoch']<0
                or as_of_ms is not None and data['available_by_ms']>as_of_ms):
            raise ValueError('actual witnessed FUTREND position count differs')
    elif data['position_count'] is not None or not data['position_pending_reasons']:
        raise ValueError('unqualified FUTREND positions cannot publish a numeric count')
    return dict(schema=1,kind='actual_futrend_ui_day_v1',day=day,scope_sha256=scope_selector,
        today_pnl=data['profit_usdt'],today_cnt=data['position_count'],day_trade_count=data['trade_count'],
        available_by_ms=data['available_by_ms'],source_epoch=data['snapshot']['source_epoch'],
        qualified=data['qualified'],positions_qualified=data['positions_qualified'],
        pending_reasons=list(data['pending_reasons']),
        position_pending_reasons=list(data['position_pending_reasons']),
        source_refs=list(data['source_refs']))


def read_selected_futrend_ui_day_v1(connection, *, scope_selector, day):
    """Resolve an opaque live-process selector against actual persisted scope DATA.

    The selector picks a subject only. The actual DAY reader independently
    qualifies the witnessed value. Neither scope nor account hash is returned.
    """
    import sqlite3
    from core import futrend_cash_day_v4 as day_owner, futrend_day_inventory_sql_v1 as inventory
    from trading.native_training_qualification import _origin
    if (type(connection) is not sqlite3.Connection or not connection.in_transaction
            or type(scope_selector) is not str or len(scope_selector)!=64
            or any(ch not in '0123456789abcdef' for ch in scope_selector)):
        raise ValueError('actual selected UI scope snapshot required')
    specs=((day_owner,'verify_day_coverage_schema_db'),(day_owner,'_scope_data'),(inventory,'_unpack'))
    owners=[]
    for module,name in specs:
        fn,proof=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not proof.matches(fn):
            raise ValueError('actual selected UI scope owner differs')
        owners.append((module,name,fn,proof))
    scope=None
    # A real persisted DAY snapshot carries the exact scope. Its separate
    # committed witness and coverage remain mandatory in the reader below.
    day_owner.verify_day_coverage_schema_db(connection)
    row=connection.execute('SELECT snapshot_id,typeof(snapshot_body),length(snapshot_body),snapshot_sha256 '
        'FROM main.futrend_day_coverage_snapshots_v1 INDEXED BY idx_futrend_day_snapshot_scope_v1 '
        'WHERE scope_sha256=? AND economic_day=? ORDER BY snapshot_id DESC LIMIT 1',
        (scope_selector,day)).fetchone()
    if row is not None:
        if row[1]!='blob' or type(row[2]) is not int or not 0<row[2]<=262144:
            raise ValueError('actual selected DAY scope size differs')
        body=connection.execute('SELECT snapshot_body FROM main.futrend_day_coverage_snapshots_v1 '
            'WHERE snapshot_id=? AND scope_sha256=? AND economic_day=?',(row[0],scope_selector,day)).fetchone()
        if body is None or type(body[0]) is not bytes or len(body[0])!=row[2]:
            raise ValueError('actual selected DAY scope changed')
        value=inventory._unpack(body[0],row[3],262144)
        scope=value.get('scope') if type(value) is dict else None
        if day_owner._scope_data(scope)!=scope_selector:
            raise ValueError('actual selected DAY scope provenance differs')
    if any(getattr(module,name) is not fn or not proof.matches(fn) for module,name,fn,proof in owners):
        raise ValueError('actual selected UI scope owners changed')
    if scope is None:
        return dict(today_pnl=None,today_cnt=None,qualified=False,positions_qualified=False,available_by_ms=None,source_epoch=None)
    result=read_actual_futrend_ui_day_v1(connection,runtime_scope=scope,day=day)
    return {name:result[name] for name in ('today_pnl','today_cnt','qualified','positions_qualified','available_by_ms','source_epoch')}


def validate_futrend_observed_ui_day_v1(value, *, day=None):
    """Pure closed DTO checks, never a source, whole-DAY or risk grant."""
    import math
    from datetime import datetime
    from trading.funding_allocation_v3_r1 import rational,pack
    from trading.futrend_cash_batch_plan import hash_text
    fields={'schema','kind','status','day','known_total_exact','known_total_usdt','known_price_count',
        'known_native_event_count','debt_counts','worker_observed_interval_ms','source_epoch',
        'snapshot_id','snapshot_sha256','read_witness_sha256','pending_reasons'}
    if (type(value) is not dict or set(value)!=fields or type(value['schema']) is not int or value['schema']!=1
            or value['kind']!='actual_futrend_ui_observed_day_v1'
            or value['status'] not in ('observed_subset','no_observed_components','unavailable_legacy')
            or type(value['day']) is not str or len(value['day'])!=10
            or datetime.fromisoformat(value['day']).strftime('%Y-%m-%d')!=value['day']
            or day is not None and value['day']!=day):
        raise ValueError('closed actual observed DAY UI data required')
    for name,minimum in (('source_epoch',0),('snapshot_id',1)):
        if type(value[name]) is not int or not minimum<=value[name]<2**63:
            raise ValueError('actual observed DAY UI identity differs')
    hash_text(value['snapshot_sha256']);hash_text(value['read_witness_sha256'])
    interval=value['worker_observed_interval_ms']
    if (type(interval) is not list or len(interval)!=2
            or any(type(item) is not int or not 0<item<2**63 for item in interval) or interval[1]<interval[0]):
        raise ValueError('actual observed DAY Worker interval required')
    reasons=value['pending_reasons']
    if (type(reasons) is not list or len(reasons)>128
            or any(type(item) is not str or not 0<len(item.encode('utf8'))<=256 for item in reasons)):
        raise ValueError('bounded actual observed DAY UI reasons required')
    if value['status']=='unavailable_legacy':
        if any(value[name] is not None for name in ('known_total_exact','known_total_usdt',
                'known_price_count','known_native_event_count','debt_counts')):
            raise ValueError('legacy DAY lacks observed component data')
        return value
    for name in ('known_price_count','known_native_event_count'):
        if type(value[name]) is not int or not 0<=value[name]<2**63:
            raise ValueError('actual observed DAY component count required')
    counts=value['known_price_count']+value['known_native_event_count']
    debts=value['debt_counts']
    if (counts>=2**63 or type(debts) is not dict or set(debts)!={'price','native_event','position','pid','undated'}
            or any(type(item) is not int or not 0<=item<2**63 for item in debts.values())):
        raise ValueError('actual observed DAY debt profile differs')
    if value['known_price_count']+debts['price']>=2**63 or value['known_native_event_count']+debts['native_event']>=2**63:
        raise ValueError('actual observed DAY component population exceeds bounds')
    if value['status']=='no_observed_components':
        if counts or value['known_total_exact'] is not None or value['known_total_usdt'] is not None:
            raise ValueError('empty observed DAY cannot display an estimated zero')
    elif (not counts or value['known_total_exact'] is None
            or pack(rational(value['known_total_exact']))!=value['known_total_exact']
            or type(value['known_total_usdt']) is not float or not math.isfinite(value['known_total_usdt'])
            or float(rational(value['known_total_exact'])).hex()!=value['known_total_usdt'].hex()):
        raise ValueError('actual observed DAY UI amount differs')
    return value


def read_actual_futrend_ui_observed_day_v1(connection, *, runtime_scope, day):
    """Map the actual committed observed read, with no historical cutoff."""
    from core import futrend_cash_day_v4 as owner
    from trading.native_training_qualification import _origin
    from trading.funding_allocation_v3_r1 import rational
    names=('read_actual_futrend_observed_day_v1','_read_retained_day_snapshot_db',
        '_validate_day_snapshot_body_data','_validate_measured_day_components_data','_scope_data')
    holds=[]
    for name in names:
        function,proof=_origin(owner.__name__,name)
        if getattr(owner,name) is not function or not proof.matches(function):
            raise ValueError('actual observed DAY owner differs')
        holds.append((name,function,proof))
    data=holds[0][1](runtime_scope,day,connection=connection)
    if any(getattr(owner,name) is not function or not proof.matches(function) for name,function,proof in holds):
        raise ValueError('actual observed DAY owner changed')
    if data is None:return None
    expected={'schema','kind','status','scope','day','source_epoch','snapshot_id','snapshot_sha256',
        'read_witness_sha256','worker_observed_interval_ms','measured_components','pending_reasons'}
    if (type(data) is not dict or set(data)!=expected or type(data['schema']) is not int or data['schema']!=1
            or data['kind']!='actual_futrend_observed_day_read_v1' or data['scope']!=runtime_scope or data['day']!=day):
        raise ValueError('actual observed DAY result differs')
    measured=data['measured_components']
    if measured is None:
        amount=counts=events=debts=None
    else:
        holds[3][1](measured)
        amount=measured['known_total_exact'];counts=measured['known_price_count'];events=measured['known_native_event_count']
        debts=dict(price=measured['price_debt_count'],native_event=measured['native_event_debt_count'],
            position=measured['position_debt_count'],pid=measured['pid_debt_count'],undated=measured['undated_financial_debt_count'])
    value=dict(schema=1,kind='actual_futrend_ui_observed_day_v1',status=data['status'],day=day,
        known_total_exact=amount,known_total_usdt=None if amount is None else float(rational(amount)),
        known_price_count=counts,known_native_event_count=events,debt_counts=debts,
        worker_observed_interval_ms=list(data['worker_observed_interval_ms']),source_epoch=data['source_epoch'],
        snapshot_id=data['snapshot_id'],snapshot_sha256=data['snapshot_sha256'],read_witness_sha256=data['read_witness_sha256'],
        pending_reasons=list(data['pending_reasons']))
    validate_futrend_observed_ui_day_v1(value,day=day)
    if any(getattr(owner,name) is not function or not proof.matches(function) for name,function,proof in holds):
        raise ValueError('actual observed DAY owner changed during projection')
    return value


def read_selected_futrend_ui_day_v2(connection, *, scope_selector, day):
    """Add a separately versioned observation DTO without changing V1."""
    import sqlite3,sys
    from datetime import datetime
    from core import futrend_cash_day_v4 as day_owner
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_batch_plan import hash_text
    hash_text(scope_selector)
    if (type(connection) is not sqlite3.Connection or not connection.in_transaction
            or type(day) is not str or len(day)!=10 or datetime.fromisoformat(day).strftime('%Y-%m-%d')!=day):
        raise ValueError('actual selected observed UI snapshot/calendar required')
    own=sys.modules[__name__]
    specs=(('whole',own,'read_actual_futrend_ui_day_v1'),
        ('observed',own,'read_actual_futrend_ui_observed_day_v1'),
        ('codec',own,'validate_futrend_observed_ui_day_v1'),
        ('scope',day_owner,'_scope_data'),('retained',day_owner,'_read_retained_day_snapshot_db'),
        ('schema',day_owner,'verify_day_coverage_schema_db'))
    holds=[];bound={}
    for role,module,name in specs:
        function,proof=_origin(module.__name__,name)
        if getattr(module,name) is not function or not proof.matches(function):
            raise ValueError('actual selected observed UI owner differs')
        holds.append((module,name,function,proof));bound[role]=function
    bound['schema'](connection)
    # The subject comes from an acknowledged row too. A newer unACKed T2
    # must not displace T1 through a snapshot-first scope lookup.
    retained=bound['retained'](connection,scope_selector,day)
    if retained is None:
        legacy=dict(today_pnl=None,today_cnt=None,qualified=False,positions_qualified=False,
            available_by_ms=None,source_epoch=None)
        observed=None
    else:
        value=retained[-1]
        scope=value.get('scope') if type(value) is dict else None
        if bound['scope'](scope)!=scope_selector:
            raise ValueError('actual acknowledged UI scope provenance differs')
        whole=bound['whole'](connection,runtime_scope=scope,day=day)
        legacy={name:whole[name] for name in ('today_pnl','today_cnt','qualified','positions_qualified',
            'available_by_ms','source_epoch')}
        observed=bound['observed'](connection,runtime_scope=scope,day=day)
    if any(getattr(module,name) is not function or not proof.matches(function) for module,name,function,proof in holds):
        raise ValueError('actual selected observed UI owner changed')
    return dict(schema=2,kind='actual_selected_futrend_ui_day_v2',**legacy,observed_day=observed)



def read_actual_futrend_trade_closed_event_v1(host, *, trade_id, operation_id, event_id,
        as_of_ms, after_closed_generation=0):
    """Expose one genuine price/event relation without claiming event coverage.

    Both underlying source reads enforce the actual reconcile DAY actor. The
    caller must preserve the source epoch, page all required generations and
    prove entry/as-of inventory before producing any campaign label or total.
    """
    from core import futrend_cash_day_v4 as day_owner
    from trading.funding_allocation_v3_r1 import OPEN,rational
    from trading.native_training_qualification import _origin
    if (type(trade_id) is not int or trade_id<=0 or type(as_of_ms) is not int or as_of_ms<=0
            or type(after_closed_generation) is not int or after_closed_generation<0):
        raise ValueError('actual trade, PIT cutoff and closed generation required')
    price_reader,price_proof=_origin(day_owner.__name__,'read_actual_day_price_data')
    event_reader,event_proof=_origin(day_owner.__name__,'read_actual_day_native_event_data')
    scope_reader,scope_proof=_origin(day_owner.__name__,'_scope_data')
    if (price_reader is not day_owner.read_actual_day_price_data or event_reader is not day_owner.read_actual_day_native_event_data
            or scope_reader is not day_owner._scope_data or not scope_proof.matches(scope_reader)
            or not price_proof.matches(price_reader) or not event_proof.matches(event_reader)):
        raise ValueError('actual FUTREND price and settlement owners required')
    price=price_reader(host,trade_id=trade_id,as_of_ms=as_of_ms)
    event=event_reader(host,operation_id=operation_id,event_id=event_id,as_of_ms=as_of_ms,
        after_closed_generation=after_closed_generation)
    if (not price_proof.matches(price_reader) or not event_proof.matches(event_reader)
            or day_owner.read_actual_day_price_data is not price_reader
            or day_owner.read_actual_day_native_event_data is not event_reader
            or day_owner._scope_data is not scope_reader or not scope_proof.matches(scope_reader)):
        raise ValueError('actual FUTREND price or settlement owner changed')
    if type(price) is not dict or type(event) is not dict:
        raise ValueError('actual price and settlement DATA required')
    if (price.get('kind')!='actual_original_price_day_readback_v1'
            or event.get('kind')!='actual_full_closed_r1_day_event_readback_v1'):
        return dict(schema=1,kind='actual_futrend_trade_closed_event_v1',status='pending',
            trade_id=trade_id,event_id=event_id,as_of_ms=as_of_ms,
            price_status=price.get('status'),event_status=event.get('status'),
            event_inventory_complete=False,training_label_eligible=False)
    if (price['trade_id']!=trade_id or price['scope']!=event['scope'] or price['entry_id']!=event['entry_id']
            or price['position_id']!=event['position_id'] or price['source_epoch']!=event['source_epoch']
            or event['native_event_id']!=event_id or event['closed_generation']!=after_closed_generation+1
            or type(price['available_by_ms']) is not int or type(event['available_by_ms']) is not int
            or max(price['available_by_ms'],event['available_by_ms'])>as_of_ms):
        raise ValueError('actual PIT trade and native closed event do not share a subject')
    if (type(price['economic_time_ms']) is not int or price['economic_time_ms']<=0
            or type(event['economic_time_ms']) is not int or event['economic_time_ms']<=0):
        raise ValueError('actual economic timestamps required')
    if max(price['economic_time_ms'],event['economic_time_ms'])>as_of_ms:
        return dict(schema=1,kind='actual_futrend_trade_closed_event_v1',status='pending',
            trade_id=trade_id,event_id=event_id,as_of_ms=as_of_ms,
            price_status='economic_time_after_cutoff' if price['economic_time_ms']>as_of_ms else 'observed',
            event_status='economic_time_after_cutoff' if event['economic_time_ms']>as_of_ms else 'observed',
            event_inventory_complete=False,training_label_eligible=False)
    components=event['components']
    if type(components) is not list or not 1<=len(components)<=129:
        raise ValueError('actual bounded R1 components required')
    selected=[item for item in components if type(item) is dict and item.get('consumer_id')==price['consumer_id']]
    opened=[item for item in components if type(item) is dict and item.get('consumer_id')==OPEN]
    if (len(selected)!=1 or selected[0].get('kind')!='trade'
            or len(opened)!=1 or opened[0].get('kind')!='open'):
        raise ValueError('actual native price consumer absent or ambiguous in R1')
    cost=selected[0].get('exact_cost')
    if cost is not None:rational(cost)
    open_cost=opened[0].get('exact_cost')
    if open_cost is not None:rational(open_cost)
    return dict(schema=1,kind='actual_futrend_trade_closed_event_v1',
        status='observed_component' if cost is not None else 'component_unknown',
        trade_id=trade_id,event_id=event_id,entry_id=price['entry_id'],position_id=price['position_id'],
        consumer_id=price['consumer_id'],scope_sha256=scope_reader(price['scope']),
        price_p_plus_b_exact=price['pnl_exact'],actual_subtracted_b_exact=price['actual_subtracted_B_exact'],
        allocated_cost_exact=cost,price_economic_time_ms=price['economic_time_ms'],
        settlement_economic_time_ms=event['economic_time_ms'],price_available_by_ms=price['available_by_ms'],
        settlement_available_by_ms=event['available_by_ms'],available_by_ms=max(price['available_by_ms'],event['available_by_ms']),
        as_of_ms=as_of_ms,closed_generation=event['closed_generation'],
        open_exact_cost=open_cost,unresolved=event['unresolved'],exhaustive=event['exhaustive'],
        pending_reasons=list(event['pending_reasons']),price_source_refs=list(price['source_refs']),
        settlement_source_refs=list(event['source_refs']),event_inventory_complete=False,
        training_label_eligible=False,financial_authority=False)
