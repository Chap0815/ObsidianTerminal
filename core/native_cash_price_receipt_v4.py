"""Original Publication23 trade receipt DATA; never account or DAY authority.

The financial commit, separate receipt fact commit, and readback availability
are independent boundaries. No original ACK is inferred from a later read.
"""
from collections import deque
from copy import deepcopy
import hashlib
import json
import sqlite3
import sys
import threading

from trading.futrend_cash_batch_plan import canonical, digest

FACTS = 'futrend_native_price_receipt_facts_v4'
WITNESSES = 'futrend_native_price_receipt_witnesses_v4'
SOURCE_BINDINGS = 'futrend_cash_publication_trade_bindings_v4'
SOURCE_SCOPE_INDEX = 'idx_futrend_cash_publication_trade_scope_v4'
MAX_PENDING = 128
MAX_RECEIPT_BYTES = 65536
_FACT_DDL = ('CREATE TABLE '+FACTS+' (trade_id INTEGER PRIMARY KEY '
    'REFERENCES futrend_cash_publication_trade_bindings_v4(trade_id), '
    "scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64), "
    "kind TEXT NOT NULL CHECK(kind IN ('original_commit_ack','existing_read_ack')), "
    "receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body)<=65536), "
    "receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64), "
    "observed_upper_ms INTEGER NOT NULL CHECK(typeof(observed_upper_ms)='integer' AND observed_upper_ms>0))")
_WITNESS_DDL = ('CREATE TABLE '+WITNESSES+' (trade_id INTEGER PRIMARY KEY REFERENCES '+FACTS+'(trade_id), '
    "receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64), "
    "available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>0))")
_lock = threading.Lock()
_pending = deque()
_bindings = {}
_cursors = {}
_recovering = {}


def _validate_constants():
    fact = ('CREATE TABLE futrend_native_price_receipt_facts_v4 (trade_id INTEGER PRIMARY KEY '
        'REFERENCES futrend_cash_publication_trade_bindings_v4(trade_id), '
        "scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64), "
        "kind TEXT NOT NULL CHECK(kind IN ('original_commit_ack','existing_read_ack')), "
        "receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body)<=65536), "
        "receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64), "
        "observed_upper_ms INTEGER NOT NULL CHECK(typeof(observed_upper_ms)='integer' AND observed_upper_ms>0))")
    witness = ('CREATE TABLE futrend_native_price_receipt_witnesses_v4 (trade_id INTEGER PRIMARY KEY '
        'REFERENCES futrend_native_price_receipt_facts_v4(trade_id), '
        "receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64), "
        "available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>0))")
    if (type(FACTS) is not str or FACTS != 'futrend_native_price_receipt_facts_v4'
            or type(WITNESSES) is not str or WITNESSES != 'futrend_native_price_receipt_witnesses_v4'
            or type(SOURCE_BINDINGS) is not str or SOURCE_BINDINGS != 'futrend_cash_publication_trade_bindings_v4'
            or type(SOURCE_SCOPE_INDEX) is not str or SOURCE_SCOPE_INDEX != 'idx_futrend_cash_publication_trade_scope_v4'
            or type(MAX_PENDING) is not int or MAX_PENDING != 128
            or type(MAX_RECEIPT_BYTES) is not int or MAX_RECEIPT_BYTES != 65536
            or type(_FACT_DDL) is not str or _FACT_DDL != fact
            or type(_WITNESS_DDL) is not str or _WITNESS_DDL != witness):
        raise ValueError('closed original native price receipt constants required')


def schema_statements_v4():
    """Exact additive objects for the original schema23 administrative owner."""
    _validate_constants()
    statements = [_FACT_DDL, _WITNESS_DDL]
    for table in (FACTS, WITNESSES):
        for operation in ('UPDATE', 'DELETE'):
            statements.append('CREATE TRIGGER '+table+'_no_'+operation.lower()+' BEFORE '+operation+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable native price receipt'); END")
        statements.append('CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' WHERE trade_id=NEW.trade_id) '+
            "BEGIN SELECT RAISE(ABORT,'immutable native price receipt identity'); END")
    return tuple(statements)


def bind_actual_v4_receipt_worker(host):
    """Pin actual owners before the worker enters the finance/state path."""
    thread = threading.current_thread()
    _bindings.pop(thread, None)
    from core.futures_bot_reconcile import FuturesReconcileMixin
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.native_training_qualification import _origin
    frame = sys._getframe(1)
    loop, loop_held = _origin('core.futures_bot_reconcile', 'FuturesReconcileMixin._reconcile_loop')
    if (FuturesReconcileMixin._reconcile_loop is not loop or not loop_held.matches(loop)
            or frame.f_code is not loop.__code__ or frame.f_globals is not loop.__globals__
            or frame.f_locals.get('self') is not host or getattr(host, '_reconcile_thread', None) is not thread):
        raise ValueError('actual original reconciliation worker required')
    wrapper, wrapper_held = _origin('trading.futrend_cash_worker', '_worker_wrapper')
    scope_fn, scope_held = _origin('trading.futures_reduce_fill_ledger', 'runtime_scope')
    if wrapper is not _worker_wrapper or scope_fn is not runtime_scope:
        raise ValueError('original worker scope owners required')
    exchange = wrapper(host); scope = scope_fn(host); shutdown = getattr(host, '_shutdown_event', None)
    write, write_held = _origin('core.futrend_cash_publication_sql_v1', 'commit_native_cash_trade_db')
    read, read_held = _origin('core.futrend_cash_publication_sql_v1', 'read_native_cash_trade_record_db')
    retained, retained_held = _origin('core.futrend_cash_publication_sql_v1', 'read_retained_native_price_binding_db')
    schema, schema_held = _origin('core.futrend_cash_publication_sql_v1', 'verify_schema23')
    clock, clock_held = _origin('trading.original_persistence_receipts', 'runtime_clock_sample')
    if not wrapper_held.matches(wrapper) or not scope_held.matches(scope_fn):
        raise ValueError('original worker scope changed during binding')
    _bindings[thread] = dict(host=host, scope=scope, exchange=exchange, shutdown=shutdown,
        wrapper=wrapper, wrapper_held=wrapper_held, scope_fn=scope_fn, scope_held=scope_held,
        loop=loop, loop_held=loop_held, write=write, write_held=write_held,
        read=read, read_held=read_held, retained=retained, retained_held=retained_held,
        schema=schema, schema_held=schema_held, clock=clock, clock_held=clock_held)


def _binding():
    _validate_constants()
    thread = threading.current_thread()
    bound = _bindings.get(thread)
    if bound is None:
        raise ValueError('actual publication receipt worker is not bound')
    host = bound['host']; shutdown = bound['shutdown']
    if (getattr(host, '_reconcile_thread', None) is not thread
            or getattr(host, '_shutdown_event', None) is not shutdown or shutdown is None
            or shutdown.is_set() is not False
            or not bound['wrapper_held'].matches(bound['wrapper'])
            or not bound['scope_held'].matches(bound['scope_fn'])
            or not bound['loop_held'].matches(bound['loop'])
            or bound['wrapper'](host) is not bound['exchange']
            or bound['scope_fn'](host) != bound['scope']
            or not bound['wrapper_held'].matches(bound['wrapper'])
            or not bound['scope_held'].matches(bound['scope_fn'])):
        _bindings.pop(thread, None)
        raise ValueError('actual publication receipt worker lifecycle changed')
    return bound


def release_actual_v4_receipt_worker(host):
    thread = threading.current_thread(); bound = _bindings.get(thread)
    if bound is not None and bound['host'] is host:
        _bindings.pop(thread, None)


def _owner_frame(frame, role):
    from core import futrend_cash_publication_sql_v1 as publication
    bound = _binding(); fn = bound[role]; proof = bound[role+'_held']
    name = 'commit_native_cash_trade_db' if role == 'write' else 'read_native_cash_trade_record_db'
    if (getattr(publication, name, None) is not fn or not proof.matches(fn)
            or frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__):
        raise ValueError('actual publication finance owner frame required')
    return frame.f_locals, bound


def _clock_upper():
    from trading.original_persistence_receipts import ClockSample, runtime_clock_sample
    bound = _binding(); fn = bound['clock']; proof = bound['clock_held']
    if runtime_clock_sample is not fn or not proof.matches(fn):
        raise ValueError('original availability clock changed')
    sample = fn()
    if not proof.matches(fn):
        raise ValueError('original availability clock changed during sample')
    return sample.upper_ms if type(sample) is ClockSample else None


_BINDING_FIELDS = frozenset(('schema','kind','scope','scope_sha256','entry_id','position_id',
    'consumer_id','publication_sha256','batch_sha256','payload_sha256','wal_sha256',
    'producer_semantics','allocation_exact','actual_subtracted_B','operand_remainder','source_available_by_ms'))
_BINDING_COLUMNS = ('publication_sha256','consumer_id','entry_id','scope_sha256','position_id',
    'producer_semantics','allocation_num','allocation_den','actual_B_hex','actual_B_num','actual_B_den',
    'payload_sha256','binding_sha256','binding_body')


def _read_bound_trade(conn, trade_id, scope):
    """One exact original SQL row pair in the caller's active snapshot."""
    _validate_constants()
    if (_BINDING_FIELDS != frozenset(('schema','kind','scope','scope_sha256','entry_id','position_id',
            'consumer_id','publication_sha256','batch_sha256','payload_sha256','wal_sha256',
            'producer_semantics','allocation_exact','actual_subtracted_B','operand_remainder','source_available_by_ms'))
            or _BINDING_COLUMNS != ('publication_sha256','consumer_id','entry_id','scope_sha256','position_id',
                'producer_semantics','allocation_num','allocation_den','actual_B_hex','actual_B_num','actual_B_den',
                'payload_sha256','binding_sha256','binding_body')):
        raise ValueError('closed original publication binding schema required')
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    from trading.funding_allocation_v3_r1 import rational
    from trading.funding_money_bridge_v3 import TRADE_FIELDS as PAYLOAD_FIELDS
    from fractions import Fraction
    from trading.native_cash_price_evidence_v4 import validate_operand_data
    from trading.funding_evidence import decode_funding_evidence
    if type(conn) is not sqlite3.Connection or not conn.in_transaction or type(trade_id) is not int or trade_id <= 0:
        raise ValueError('actual publication SQL snapshot and trade required')
    lengths = '+'.join('COALESCE(length(CAST('+name+' AS BLOB)),0)' for name in TRADE_FIELDS)
    trade_projection = ','.join('CASE WHEN ('+lengths+')<=65536 THEN '+name+' END' for name in TRADE_FIELDS)
    trade_sql = conn.execute('SELECT '+trade_projection+' FROM main.trades WHERE id=? LIMIT 2', (trade_id,)).fetchall()
    binding_projection = ','.join(
        "CASE WHEN typeof("+name+")='blob' AND length("+name+")<=32768 THEN "+name+' END'
        if name == 'binding_body' else
        "CASE WHEN typeof("+name+")='text' AND length(CAST("+name+" AS BLOB))<=4096 THEN "+name+' END'
        for name in _BINDING_COLUMNS)
    bound_sql = conn.execute('SELECT '+binding_projection+
        ' FROM main.futrend_cash_publication_trade_bindings_v4 WHERE trade_id=? LIMIT 2', (trade_id,)).fetchall()
    if len(trade_sql) != 1 or len(bound_sql) != 1:
        raise ValueError('actual publication binding/trade pair missing or ambiguous')
    trade = dict(zip(TRADE_FIELDS, tuple(trade_sql[0])))
    columns = dict(zip(_BINDING_COLUMNS, tuple(bound_sql[0])))
    raw = columns['binding_body']
    if type(raw) is not bytes or len(raw) > 32768 or hashlib.sha256(raw).hexdigest() != columns['binding_sha256']:
        raise ValueError('bounded original publication binding bytes required')
    binding = json.loads(raw)
    if (type(scope) is not dict or set(scope) != {'bot','mode','venue','account_scope'}
            or (scope['bot'],scope['mode'],scope['venue']) != ('FUTREND','LIVE','mexc')
            or type(binding) is not dict or set(binding) != _BINDING_FIELDS
            or canonical(binding, 32768) != raw or type(binding['schema']) is not int or binding['schema'] != 4
            or binding['kind'] != 'actual_native_cash_price_binding_v4_id_free_v1' or binding['scope'] != scope
            or binding['scope_sha256'] != digest(scope)
            or trade['id'] != trade_id or trade['entry_id'] != binding['entry_id']
            or binding['producer_semantics'] != 'original_net_minus_actual_B_v1'
            or type(binding['source_available_by_ms']) is not int or not 0 < binding['source_available_by_ms'] < 2**63):
        raise ValueError('actual publication binding subject differs')
    for key in ('publication_sha256','consumer_id','entry_id','scope_sha256','position_id','producer_semantics','payload_sha256'):
        if columns[key] != binding[key]:
            raise ValueError('actual publication binding index differs from body')
    allocation = binding['allocation_exact']; operand = binding['actual_subtracted_B']
    if (columns['allocation_num'] != allocation['num'] or columns['allocation_den'] != allocation['den']
            or columns['actual_B_hex'] != operand['hex'] or columns['actual_B_num'] != operand['exact']['num']
            or columns['actual_B_den'] != operand['exact']['den']):
        raise ValueError('actual publication indexed rational operands differ')
    value = validate_operand_data(binding)
    payload = {key: trade[key] for key in PAYLOAD_FIELDS}
    if (type(trade['funding_paid']) is not float or trade['funding_paid'].hex() != value.hex()
            or Fraction(*value.as_integer_ratio()) != rational(operand['exact'])
            or digest(payload) != binding['payload_sha256']):
        raise ValueError('actual price payload or subtracted B differs')
    evidence = decode_funding_evidence(trade['funding_evidence_json'])
    if (type(evidence) is not dict or evidence.get('schema_version') != 4
            or any(evidence[key] != binding[key] for key in ('scope','entry_id','position_id','consumer_id',
                'publication_sha256','batch_sha256','producer_semantics','allocation_exact',
                'actual_subtracted_B','operand_remainder'))):
        raise ValueError('original Evidence4 differs from actual financial binding')
    return trade, binding


def _receipt_identity_pin(module, name, function):
    actual=sys.modules.get(module)
    if actual is None or vars(actual).get(name) is not function:
        raise ValueError('actual receipt source namespace differs')
    defaults,kw,closure=function.__defaults__,function.__kwdefaults__,function.__closure__
    if (defaults is not None and (type(defaults) is not tuple or len(defaults)>8)
            or kw is not None and (type(kw) is not dict or len(kw)>8
                or any(type(key) is not str or len(key)>64 for key in kw))
            or closure is not None):
        raise ValueError('unsupported receipt function default/closure profile')
    def scalar(value):
        if type(value) not in (type(None),bool,int,float,str) or type(value) is str and len(value)>256:
            raise ValueError('unsupported receipt default value')
        return type(value),value
    return (module,name,actual,function,function.__code__,function.__globals__,defaults,kw,
        () if defaults is None else tuple(scalar(v) for v in defaults),
        () if kw is None else tuple((k,scalar(v)) for k,v in kw.items()))


def _receipt_identity_matches(item):
    module,name,actual,fn,code,namespace,defaults,kw,positional,keywords=item
    if (sys.modules.get(module) is not actual or vars(actual).get(name) is not fn or fn.__code__ is not code
            or fn.__globals__ is not namespace or fn.__defaults__ is not defaults
            or fn.__kwdefaults__ is not kw or fn.__closure__ is not None):return False
    return ((defaults is None or len(defaults)==len(positional) and all(type(v) is t and v==x for v,(t,x) in zip(defaults,positional)))
        and (kw is None or len(kw)==len(keywords) and all(k in kw and type(kw[k]) is t and kw[k]==x for k,(t,x) in keywords)))


class _ActualObservation:    __slots__ = ('thread','role','frame','function','code','namespace','bound','host','exchange',
        'wrapper_namespace','base','base_namespace','venue_ref','key_ref','scope','context','payload',
        'payload_row','fields','binding','binding_raw','binding_sql','binding_columns','source_table',
        'owner_module','owner_name','identities','intent_type','exchange_type','base_type')


class _ActualReceiptIntent:
    __slots__ = ('observation','trade_id')


def prepare_actual_v4_observation(context, runtime_scope, *, role):
    """Pin original validated preimages before any State or writer reservation."""
    from trading.funding_money_bridge_v3 import TRADE_FIELDS
    from trading.native_cash_price_evidence_v4 import validate_operand_data
    from trading.native_training_qualification import _origin
    frame=sys._getframe(1)
    if role not in ('write','read'): raise ValueError('actual receipt source role required')
    locals_,bound=_owner_frame(frame,role)
    if (locals_.get('context') is not context or locals_.get('scope') is not runtime_scope
            or runtime_scope != bound['scope'] or type(context) is not dict
            or type(context.get('binding')) is not dict or type(context.get('payload')) is not dict
            or type(context.get('ready')) is not dict or type(context.get('descriptor')) is not dict):
        raise ValueError('actual original publication preflight frame required')
    binding=context['binding'];payload=context['payload'];raw=context['binding_raw'];ready=context['ready']
    if (set(binding)!=_BINDING_FIELDS or binding['kind']!='actual_native_cash_price_binding_v4_id_free_v1'
            or binding['scope']!=runtime_scope or binding['scope_sha256']!=digest(runtime_scope)
            or type(raw) is not bytes or canonical(binding,32768)!=raw
            or hashlib.sha256(raw).hexdigest()!=context['binding_sha256']
            or tuple(payload[name] for name in TRADE_FIELDS)!=context['payload_row']
            or digest(payload)!=binding['payload_sha256'] or digest(ready)!=binding['wal_sha256']
            or binding['wal_sha256']!=context['wal_sha256']
            or ready['payload_sha256']!=binding['payload_sha256']
            or ready['consumer_id']!=binding['consumer_id']
            or context['descriptor']['batch_sha256']!=binding['batch_sha256']):
        raise ValueError('actual original ID-free binding/prepared WAL differs')
    value=validate_operand_data(binding)
    if type(payload['funding_paid']) is not float or payload['funding_paid'].hex()!=value.hex():
        raise ValueError('actual original subtracted funding operand differs')
    alloc=binding['allocation_exact'];operand=binding['actual_subtracted_B']
    binding_sql=(binding['publication_sha256'],binding['consumer_id'],binding['entry_id'],binding['scope_sha256'],
        binding['position_id'],binding['producer_semantics'],alloc['num'],alloc['den'],operand['hex'],
        operand['exact']['num'],operand['exact']['den'],binding['payload_sha256'],context['binding_sha256'],raw)
    if locals_.get('binding_sql')!=binding_sql:
        raise ValueError('actual publication writer binding preimage differs')
    exchange=bound['exchange'];wrapper_namespace=vars(exchange);base=wrapper_namespace.get('_base')
    if base is None:raise ValueError('actual original exchange base absent')
    base_namespace=vars(base);venue=base_namespace.get('id');key=base_namespace.get('apiKey')
    if (type(venue) is not str or venue!=runtime_scope['venue'] or type(key) is not str or not key
            or bound['scope_fn'](bound['host']) != runtime_scope
            or vars(exchange) is not wrapper_namespace or wrapper_namespace.get('_base') is not base
            or vars(base) is not base_namespace or base_namespace.get('id') is not venue
            or base_namespace.get('apiKey') is not key):
        raise ValueError('actual original exchange scope operands absent or changed')
    names=('prepare_actual_v4_observation','_prepare_actual_v4','prepare_actual_v4_commit',
        'prepare_actual_v4_read','acknowledge_actual_v4_commit','acknowledge_actual_v4_read',
        '_acknowledge_actual_v4','release_actual_v4_observation','_receipt_identity_pin','_receipt_identity_matches')
    owners=tuple((name,*_origin('core.native_cash_price_receipt_v4',name)) for name in names)
    if any(not proof.matches(fn) for _name,fn,proof in owners):
        raise ValueError('actual receipt source owners changed before reservation')
    identities=tuple(_receipt_identity_pin('core.native_cash_price_receipt_v4',name,fn)
        for name,fn,_proof in owners) + (_receipt_identity_pin('core.futrend_cash_publication_sql_v1',
        'commit_native_cash_trade_db' if role=='write' else 'read_native_cash_trade_record_db',bound[role]),)
    prepared=_ActualObservation()
    for name,value in dict(thread=threading.current_thread(),role=role,frame=frame,function=bound[role],
            code=bound[role].__code__,namespace=bound[role].__globals__,bound=bound,host=bound['host'],
            exchange=exchange,wrapper_namespace=wrapper_namespace,base=base,base_namespace=base_namespace,
            venue_ref=venue,key_ref=key,scope=deepcopy(runtime_scope),context=context,payload=deepcopy(payload),
            payload_row=tuple(context['payload_row']),fields=tuple(TRADE_FIELDS),binding=deepcopy(binding),
            binding_raw=raw,binding_sql=binding_sql,binding_columns=_BINDING_COLUMNS,source_table=SOURCE_BINDINGS,
            owner_module=sys.modules.get('core.futrend_cash_publication_sql_v1'),
            owner_name='commit_native_cash_trade_db' if role=='write' else 'read_native_cash_trade_record_db',
            identities=identities,intent_type=_ActualReceiptIntent,exchange_type=type(exchange),base_type=type(base)).items():
        setattr(prepared,name,value)
    return prepared


def release_actual_v4_observation(prepared):
    if type(prepared) is not _ActualObservation or prepared.thread is not threading.current_thread():
        raise ValueError('actual receipt observation owner required')
    for name in ('frame','bound','host','exchange','wrapper_namespace','base','base_namespace','venue_ref',
                 'key_ref','scope','context','payload','payload_row','binding','binding_raw','binding_sql'):
        setattr(prepared,name,None)


def _prepare_actual_v4(conn, trade_id, scope, role):
    """Only scalar/byte SQL readback and original identity checks in the TX."""
    frame=sys._getframe(2); prepared=frame.f_locals.get('receipt_prepared')
    thread=threading.current_thread()
    if (type(prepared) is not _ActualObservation or prepared.thread is not thread or prepared.role!=role
            or prepared.frame is not frame or frame.f_code is not prepared.code or frame.f_globals is not prepared.namespace
            or prepared.function.__code__ is not prepared.code or prepared.function.__globals__ is not prepared.namespace
            or sys.modules.get('core.futrend_cash_publication_sql_v1') is not prepared.owner_module
            or vars(prepared.owner_module).get(prepared.owner_name) is not prepared.function
            or _ActualReceiptIntent is not prepared.intent_type
            or any(not _receipt_identity_matches(item) for item in prepared.identities)
            or frame.f_locals.get('context') is not prepared.context or frame.f_locals.get('scope') is not scope
            or scope!=prepared.scope or frame.f_locals.get('conn') is not conn
            or frame.f_locals.get('trade_id')!=trade_id or frame.f_locals.get('started') is not True
            or type(trade_id) is not int or trade_id<=0 or type(conn) is not sqlite3.Connection or not conn.in_transaction
            or _bindings.get(thread) is not prepared.bound or getattr(prepared.host,'_reconcile_thread',None) is not thread
            or getattr(prepared.host,'ex',None) is not prepared.exchange or getattr(prepared.host,'_shutdown_event',None) is not prepared.bound['shutdown']
            or prepared.bound['shutdown'].is_set() is not False
            or type(prepared.exchange) is not prepared.exchange_type or type(prepared.base) is not prepared.base_type
            or vars(prepared.exchange) is not prepared.wrapper_namespace or prepared.wrapper_namespace.get('_base') is not prepared.base
            or vars(prepared.base) is not prepared.base_namespace or prepared.base_namespace.get('id') is not prepared.venue_ref
            or prepared.base_namespace.get('apiKey') is not prepared.key_ref
            or SOURCE_BINDINGS!=prepared.source_table or _BINDING_COLUMNS!=prepared.binding_columns
            or frame.f_locals.get('binding_sql')!=prepared.binding_sql):
        raise ValueError('actual original active publication receipt transaction required')
    columns=prepared.fields
    lengths='+'.join('COALESCE(length(CAST('+name+' AS BLOB)),0)' for name in columns)
    projection=','.join('CASE WHEN ('+lengths+')<=65536 THEN '+name+' END' for name in columns)
    rows=conn.execute('SELECT '+projection+' FROM main.trades WHERE id=? LIMIT 2',(trade_id,)).fetchall()
    binding_projection=','.join("CASE WHEN typeof("+name+")='blob' AND length("+name+")<=32768 THEN "+name+' END'
        if name=='binding_body' else "CASE WHEN typeof("+name+")='text' AND length(CAST("+name+" AS BLOB))<=4096 THEN "+name+' END'
        for name in prepared.binding_columns)
    bindings=conn.execute('SELECT '+binding_projection+' FROM main.'+prepared.source_table+' WHERE trade_id=? LIMIT 2',(trade_id,)).fetchall()
    if len(rows)!=1 or tuple(rows[0])!=prepared.payload_row or len(bindings)!=1 or tuple(bindings[0])!=prepared.binding_sql:
        raise ValueError('actual SQLite trade and ID-free binding differ from prepared originals')
    result=_ActualReceiptIntent();result.observation=prepared;result.trade_id=trade_id
    return result


def prepare_actual_v4_commit(conn, trade_id, runtime_scope):
    return _prepare_actual_v4(conn, trade_id, runtime_scope, 'write')


def prepare_actual_v4_read(conn, trade_id, runtime_scope):
    return _prepare_actual_v4(conn, trade_id, runtime_scope, 'read')


def _acknowledge_actual_v4(intent, role):
    caller,bound=_owner_frame(sys._getframe(2),role)
    name='receipt_intent' if role=='write' else 'read_receipt_intent'
    if type(intent) is not _ActualReceiptIntent:raise ValueError('actual typed receipt intent required')
    prepared=intent.observation;conn=caller.get('conn')
    if (type(prepared) is not _ActualObservation or caller.get(name) is not intent
            or caller.get('receipt_prepared') is not prepared or prepared.role!=role or prepared.bound is not bound
            or type(conn) is not sqlite3.Connection or conn.in_transaction or caller.get('started') is not False
            or caller.get('trade_id')!=intent.trade_id or role=='write' and caller.get('guard') is not None):
        raise ValueError('actual completed original publication transaction required')
    upper=_clock_upper()
    if upper is None:return False
    trade=dict(id=intent.trade_id,**prepared.payload)
    body=dict(schema=4,kind='original_commit_ack' if role=='write' else 'existing_read_ack',
        scope=deepcopy(prepared.scope),trade=trade,binding=deepcopy(prepared.binding))
    raw=canonical(body,MAX_RECEIPT_BYTES)
    with _lock:
        if len(_pending)>=MAX_PENDING:return False
        _pending.append((raw,upper))
    return True


def acknowledge_actual_v4_commit(intent):
    return _acknowledge_actual_v4(intent, 'write')


def acknowledge_actual_v4_read(intent):
    return _acknowledge_actual_v4(intent, 'read')


def _worker_frame(frame, host):
    from core.futures_bot_reconcile import FuturesReconcileMixin
    bound = _binding(); fn = bound['loop']; proof = bound['loop_held']
    if (bound['host'] is not host or FuturesReconcileMixin._reconcile_loop is not fn
            or not proof.matches(fn) or frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__
            or frame.f_locals.get('self') is not host):
        raise ValueError('actual cash worker continuation required')
    return bound


def _qualify_schema(conn, bound):
    from core import futrend_cash_publication_sql_v1 as publication
    fn = bound['schema']; proof = bound['schema_held']
    if publication.verify_schema23 is not fn or not proof.matches(fn) or fn(conn) is not True or not proof.matches(fn):
        raise ValueError('actual complete schema23 owner differs')


def _receipt_rollback_or_retire(conn, primary, rollback, retire):
    try:
        rollback_ok = not conn.in_transaction or rollback(conn, primary, 'actual native receipt') is True
    except BaseException as cleanup:
        rollback_ok = False
        try: BaseException.add_note(primary, 'Actual receipt rollback cleanup: '+type(cleanup).__name__)
        except BaseException: pass
    if rollback_ok:
        return True
    try:
        if retire(conn, primary) is True:
            return True
    except BaseException as cleanup:
        try: BaseException.add_note(primary, 'Actual receipt handle retirement: '+type(cleanup).__name__)
        except BaseException: pass
    try: BaseException.add_note(primary, 'Actual receipt rollback and handle close remain unconfirmed')
    except BaseException: pass
    return False


def drain_one_actual_v4_receipt(host):
    """Actual postcommit receipt retention with read-PRE and finite SQL CAS."""
    from core import database
    from trading.native_training_qualification import _origin
    from trading import sim_trade_fragment_availability as trade_fields_owner
    bound=_worker_frame(sys._getframe(1),host);scope=bound['scope']
    with _lock:
        index=next((i for i,(raw,_) in enumerate(_pending) if json.loads(raw)['scope']==scope),None)
        if index is None:return False
        raw,observed=_pending[index];del _pending[index]
    if type(raw) is not bytes or len(raw)>MAX_RECEIPT_BYTES or type(observed) is not int or not 0<observed<2**63:
        raise ValueError('bounded actual receipt queue item required')
    body=json.loads(raw)
    if (type(body) is not dict or set(body)!={'schema','kind','scope','trade','binding'}
            or type(body['schema']) is not int or body['schema']!=4
            or body['kind'] not in ('original_commit_ack','existing_read_ack') or body['scope']!=scope
            or canonical(body,MAX_RECEIPT_BYTES)!=raw or type(body['trade']) is not dict):
        raise ValueError('actual original queued receipt body differs')
    trade_id=body['trade'].get('id')
    if type(trade_id) is not int or trade_id<=0:raise ValueError('actual queued SQLite trade identity required')
    source_names=('drain_one_actual_v4_receipt','_read_bound_trade','_qualify_schema','_clock_upper',
        '_receipt_identity_pin','_receipt_identity_matches','_validate_constants','_worker_frame','_binding',
        '_receipt_rollback_or_retire')
    source_owners=tuple((name,*_origin('core.native_cash_price_receipt_v4',name)) for name in source_names)
    if any(not proof.matches(fn) for _name,fn,proof in source_owners):
        raise ValueError('actual receipt drain source owners differ')
    identities=tuple(_receipt_identity_pin('core.native_cash_price_receipt_v4',name,fn)
        for name,fn,_proof in source_owners)
    matcher=_receipt_identity_matches;matcher_code=matcher.__code__
    db_get,db_get_proof=_origin('core.database','get_connection')
    db_rollback,db_rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    db_close,db_close_proof=_origin('core.database','_close_failed_connection_init')
    db_retire,db_retire_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    db_local=database._conn_local;db_retired=database._retired_conn_local
    if (db_get is not database.get_connection or db_rollback is not database._rollback_transaction_preserving
            or db_close is not database._close_failed_connection_init
            or db_retire is not database._retire_failed_native_publication_connection_db or db_local is db_retired
            or not db_get_proof.matches(db_get) or not db_rollback_proof.matches(db_rollback)
            or not db_close_proof.matches(db_close) or not db_retire_proof.matches(db_retire)):
        raise ValueError('actual original database owners differ')
    fields=trade_fields_owner.TRADE_FIELDS;binding_fields=_BINDING_COLUMNS
    if fields != ('id','bot_name','symbol','buy_price','sell_price','buy_time','sell_time',
            'profit_pct','profit_usdt','invested_usdt','reason','rsi_15m','rsi_1h','rsi_4h',
            'change_pct','hour_of_day','day_of_week','is_win','is_partial','btc_trend','fear_greed',
            'is_futures','position_type','leverage','liquidation_price','funding_paid','funding_evidence_json',
            'fees_usdt','mfe_pct','mae_pct','giveback_pct','is_sim','mode_source','entry_quality_score',
            'entry_quality_label','entry_quality_reasons','entry_id','exchange_order_id'):
        raise ValueError('actual original trade SQL projection differs')
    if (type(fields) is not tuple or type(binding_fields) is not tuple or len(fields)!=38
            or any(type(x) is not str or not x.isidentifier() for x in fields+binding_fields)):
        raise ValueError('actual closed receipt SQL column profile required')
    lengths='+'.join('COALESCE(length(CAST("'+name+'" AS BLOB)),0)' for name in fields)
    trade_sql='SELECT '+','.join('typeof("'+name+'"),CASE WHEN ('+lengths+')<=65536 THEN "'+name+'" END'
        for name in fields)+' FROM main.trades WHERE id=?'
    def binding_expr(name):
        if name=='binding_body':
            guard=f"""typeof("{name}")='blob' AND length("{name}")<=32768"""
        else:
            guard=f"""typeof("{name}")='text' AND length(CAST("{name}" AS BLOB))<=4096"""
        return f"""typeof("{name}"),CASE WHEN {guard} THEN "{name}" END"""
    binding_sql='SELECT '+','.join(binding_expr(name) for name in binding_fields)+' FROM main.futrend_cash_publication_trade_bindings_v4 WHERE trade_id=?'
    fact_sql=('SELECT typeof(scope_sha256),scope_sha256,typeof(kind),kind,typeof(receipt_body),'
        "CASE WHEN typeof(receipt_body)='blob' AND length(receipt_body)<=65536 THEN receipt_body END,"
        'typeof(receipt_sha256),receipt_sha256,typeof(observed_upper_ms),observed_upper_ms '
        'FROM main.futrend_native_price_receipt_facts_v4 WHERE trade_id=?')
    witness_sql=('SELECT typeof(receipt_sha256),receipt_sha256,typeof(available_by_ms),available_by_ms '
        'FROM main.futrend_native_price_receipt_witnesses_v4 WHERE trade_id=?')
    exchange=bound['exchange'];wrapper_namespace=vars(exchange);base=wrapper_namespace.get('_base')
    if base is None:raise ValueError('actual receipt worker base absent')
    base_namespace=vars(base);venue=base_namespace.get('id');key=base_namespace.get('apiKey')
    if (type(venue) is not str or venue!=scope['venue'] or type(key) is not str or not key
            or bound['scope_fn'](host)!=scope or vars(exchange) is not wrapper_namespace
            or wrapper_namespace.get('_base') is not base or vars(base) is not base_namespace
            or base_namespace.get('id') is not venue or base_namespace.get('apiKey') is not key):
        raise ValueError('actual receipt worker scope changed before PRE')
    thread=threading.current_thread();exchange_type=type(exchange);base_type=type(base)
    def source_identity_cas():
        if (matcher.__code__ is not matcher_code or any(not matcher(item) for item in identities)
                or _bindings.get(thread) is not bound or getattr(host,'_reconcile_thread',None) is not thread
                or getattr(host,'ex',None) is not exchange or getattr(host,'_shutdown_event',None) is not bound['shutdown']
                or bound['shutdown'].is_set() is not False or type(exchange) is not exchange_type or type(base) is not base_type
                or vars(exchange) is not wrapper_namespace or wrapper_namespace.get('_base') is not base
                or vars(base) is not base_namespace or base_namespace.get('id') is not venue or base_namespace.get('apiKey') is not key
                or _BINDING_COLUMNS is not binding_fields or trade_fields_owner.TRADE_FIELDS is not fields
                or database.get_connection is not db_get or database._rollback_transaction_preserving is not db_rollback
                or database._close_failed_connection_init is not db_close
                or database._retire_failed_native_publication_connection_db is not db_retire or database._conn_local is not db_local
                or database._retired_conn_local is not db_retired or getattr(db_local,'conn',None) is not conn
                or getattr(db_retired,'conn',None) is not None):
            raise ValueError('actual receipt worker/source identity changed')
    def selected(sql):
        row=conn.execute(sql,(trade_id,)).fetchone()
        if row is None:return None
        values=list(row)
        # SQLite REAL identity must retain signed zero; Python numeric equality
        # alone would conflate +0.0 and -0.0. This is bounded scalar work only.
        for index in range(0,len(values),2):
            if values[index]=='real' and type(values[index+1]) is float:
                values[index+1]=float.hex(values[index+1])
        return tuple(values)
    conn=db_get()
    if (conn.in_transaction or getattr(db_local,'conn',None) is not conn
            or getattr(db_retired,'conn',None) is not None):
        raise ValueError('actual receipt drain requires idle original connection')
    primary=None;cleanup_confirmed=True
    try:
        scope_sha=digest(scope);candidate_sha=hashlib.sha256(raw).hexdigest()
        candidate=(scope_sha,body['kind'],raw,candidate_sha,observed)
        conn.execute('BEGIN')
        _qualify_schema(conn,bound)
        cookie=conn.execute('PRAGMA main.schema_version').fetchone()[0]
        temp_cookie=conn.execute('PRAGMA temp.schema_version').fetchone()[0]
        actual_trade,actual_binding=_read_bound_trade(conn,trade_id,scope)
        if canonical(actual_trade)!=canonical(body['trade']) or canonical(actual_binding)!=canonical(body['binding']):
            raise ValueError('actual original receipt trade/binding differs')
        trade_pre=selected(trade_sql);binding_pre=selected(binding_sql);fact_pre=selected(fact_sql)
        if trade_pre is None or binding_pre is None:raise ValueError('actual original receipt preimage missing')
        chosen=candidate
        if fact_pre is not None:
            if tuple(fact_pre[::2])!=('text','text','blob','text','integer'):
                raise ValueError('actual stored receipt SQLite types differ')
            previous=tuple(fact_pre[1::2]);old_raw=previous[2]
            if type(old_raw) is not bytes or len(old_raw)>MAX_RECEIPT_BYTES:
                raise ValueError('actual stored receipt body unavailable')
            prior=json.loads(old_raw)
            if (type(prior) is not dict or set(prior)!={'schema','kind','scope','trade','binding'}
                    or type(prior['schema']) is not int or prior['schema']!=4 or prior['kind'] not in ('original_commit_ack','existing_read_ack')
                    or prior['kind']!=previous[1] or previous[0]!=scope_sha or prior['scope']!=scope
                    or type(previous[4]) is not int or previous[4]<=0
                    or hashlib.sha256(old_raw).hexdigest()!=previous[3] or canonical(prior,MAX_RECEIPT_BYTES)!=old_raw
                    or canonical(prior['trade'])!=canonical(actual_trade) or canonical(prior['binding'])!=canonical(actual_binding)):
                raise ValueError('actual previous receipt provenance differs')
            chosen=previous
        conn.commit()
        source_identity_cas()
        conn.execute('BEGIN IMMEDIATE')
        if (conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
                or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie or selected(trade_sql)!=trade_pre
                or selected(binding_sql)!=binding_pre or selected(fact_sql)!=fact_pre):
            raise ValueError('actual receipt source/preimage CAS changed')
        source_identity_cas()
        if fact_pre is None:
            conn.execute('INSERT INTO main.futrend_native_price_receipt_facts_v4 VALUES (?,?,?,?,?,?)',(trade_id,)+chosen)
        if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie:
            raise ValueError('actual receipt TEMP schema changed before fact commit')
        conn.commit()
        # Read the actual committed fact first. No fabricated availability is
        # implied by an INSERT attempt or by the following clock sample.
        conn.execute('BEGIN')
        if (conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
                or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie):
            raise ValueError('actual receipt schema changed before committed readback')
        fact_after=selected(fact_sql);witness_before=selected(witness_sql)
        if (selected(trade_sql)!=trade_pre or selected(binding_sql)!=binding_pre
                or fact_after is None or tuple(fact_after[::2])!=('text','text','blob','text','integer')
                or tuple(fact_after[1::2])!=chosen):
            raise ValueError('actual committed receipt readback differs')
        if witness_before is not None:
            if (tuple(witness_before[::2])!=('text','integer') or witness_before[1]!=chosen[3]
                    or type(witness_before[3]) is not int or witness_before[3]<chosen[4]):
                raise ValueError('actual retained receipt witness differs')
        conn.commit()
        if witness_before is not None:return True
        available=_clock_upper()
        if available is None or available<chosen[4]:return False
        source_identity_cas()
        conn.execute('BEGIN IMMEDIATE')
        if (conn.execute('PRAGMA main.schema_version').fetchone()[0]!=cookie
                or conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie
                or selected(trade_sql)!=trade_pre or selected(binding_sql)!=binding_pre
                or selected(fact_sql)!=fact_after or selected(witness_sql)!=witness_before):
            raise ValueError('actual committed receipt witness preimage changed')
        source_identity_cas()
        conn.execute('INSERT INTO main.futrend_native_price_receipt_witnesses_v4 VALUES (?,?,?)',
            (trade_id,chosen[3],available))
        if conn.execute('PRAGMA temp.schema_version').fetchone()[0]!=temp_cookie:
            raise ValueError('actual receipt TEMP schema changed before witness commit')
        conn.commit()
        return True
    except BaseException as error:
        primary=error
        cleanup_confirmed=_receipt_rollback_or_retire(conn,error,db_rollback,db_retire)
        raise
    finally:
        try:
            if cleanup_confirmed:
                if (any(not proof.matches(fn) for _name,fn,proof in source_owners)
                        or not db_get_proof.matches(db_get) or not db_rollback_proof.matches(db_rollback)
                        or not db_close_proof.matches(db_close) or not db_retire_proof.matches(db_retire)):
                    raise ValueError('actual receipt drain source changed during work')
                _binding()
        except BaseException as post_error:
            if primary is None:raise
            BaseException.add_note(primary,'Actual receipt source POST also failed: '+type(post_error).__name__)


def has_pending_actual_v4_receipts(host):
    bound = _worker_frame(sys._getframe(1), host)
    with _lock:
        return any(json.loads(raw)['scope'] == bound['scope'] for raw,_ in _pending)


def recover_one_actual_v4_receipt(host):
    """Finite indexed scope pass; a real fresh read can create only read ACK."""
    from core import database
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.funding_money_bridge_v3 import TRADE_FIELDS as PAYLOAD_FIELDS
    bound = _worker_frame(sys._getframe(1), host)
    scope = bound['scope']; scope_sha = digest(scope)
    from trading.native_training_qualification import _origin
    db_get,db_get_proof=_origin('core.database','get_connection')
    db_rollback,db_rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    db_close,db_close_proof=_origin('core.database','_close_failed_connection_init')
    db_retire,db_retire_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    helper,helper_proof=_origin('core.native_cash_price_receipt_v4','_receipt_rollback_or_retire')
    db_local=database._conn_local;db_retired=database._retired_conn_local
    proofs=((db_get,db_get_proof),(db_rollback,db_rollback_proof),(db_close,db_close_proof),
        (db_retire,db_retire_proof),(helper,helper_proof))
    if (db_get is not database.get_connection or db_rollback is not database._rollback_transaction_preserving
            or db_close is not database._close_failed_connection_init
            or db_retire is not database._retire_failed_native_publication_connection_db
            or helper is not _receipt_rollback_or_retire or db_local is db_retired
            or any(not proof.matches(fn) for fn,proof in proofs)):
        raise ValueError('actual receipt recovery database owners differ')
    conn = db_get()
    if (conn.in_transaction or getattr(db_local,'conn',None) is not conn
            or getattr(db_retired,'conn',None) is not None):
        raise ValueError('publication receipt recovery needs an idle connection')
    owner = object();primary = None;cleanup_confirmed = True
    try:
        with _lock:
            if scope_sha not in _cursors and len(_cursors) >= MAX_PENDING:
                raise ValueError('bounded native receipt recovery scope capacity reached')
            if scope_sha in _recovering:
                return False
            _recovering[scope_sha] = owner
            cursor, highwater = _cursors.get(scope_sha, (0, None))
        conn.execute('BEGIN')
        _qualify_schema(conn, bound)
        if highwater is None:
            newest = conn.execute('SELECT trade_id FROM main.'+SOURCE_BINDINGS+' INDEXED BY '+SOURCE_SCOPE_INDEX+
                ' WHERE scope_sha256=? ORDER BY trade_id DESC LIMIT 1', (scope_sha,)).fetchone()
            if newest is None:
                conn.commit()
                with _lock:
                    _cursors[scope_sha] = (0, None)
                return False
            highwater = newest[0]
            if type(highwater) is not int or highwater <= 0:
                raise ValueError('actual publication trade highwater differs')
            with _lock:
                _cursors[scope_sha] = (0, highwater)
        rows = conn.execute('SELECT trade_id FROM main.'+SOURCE_BINDINGS+' INDEXED BY '+SOURCE_SCOPE_INDEX+
            ' WHERE scope_sha256=? AND trade_id>? AND trade_id<=? ORDER BY trade_id LIMIT 2',
            (scope_sha, cursor, highwater)).fetchall()
        if not rows:
            conn.commit()
            with _lock:
                _cursors[scope_sha] = (0, None)
            return False
        trade_id = rows[0][0]; more = len(rows) == 2
        if type(trade_id) is not int or not cursor < trade_id <= highwater:
            raise ValueError('actual publication recovery cursor differs')
        # Failed rows are revisited after this finite pass, so one damaged row
        # cannot starve later source-bound records.
        with _lock:
            _cursors[scope_sha] = (trade_id, highwater) if more else (0, None)
        complete = conn.execute('SELECT 1 FROM main.'+FACTS+' f JOIN main.'+WITNESSES+
            ' w ON w.trade_id=f.trade_id AND w.receipt_sha256=f.receipt_sha256 WHERE f.trade_id=?',
            (trade_id,)).fetchone() is not None
        if complete:
            conn.commit()
            return more
        # Candidate ID came from the real indexed snapshot. Close that read
        # before the original idle publication-root PRE; start a fresh read
        # for actual trade/binding readback and any existing receipt witness.
        conn.commit()
        preparer,preparer_proof=_origin('core.futrend_cash_publication_sql_v1','prepare_retained_native_price_binding_db')
        fn = bound['retained']; proof = bound['retained_held']
        if (publication.read_retained_native_price_binding_db is not fn or not proof.matches(fn)
                or publication.prepare_retained_native_price_binding_db is not preparer or not preparer_proof.matches(preparer)):
            raise ValueError('actual retained publication PRE/reader changed')
        publication_prepared=preparer(conn,trade_id,scope)
        if not preparer_proof.matches(preparer):raise ValueError('actual retained publication PRE changed')
        conn.execute('BEGIN')
        _qualify_schema(conn,bound)
        complete=conn.execute('SELECT 1 FROM main.'+FACTS+' f JOIN main.'+WITNESSES+
            ' w ON w.trade_id=f.trade_id AND w.receipt_sha256=f.receipt_sha256 WHERE f.trade_id=?',
            (trade_id,)).fetchone() is not None
        if complete:
            conn.commit()
            return more
        source = fn(conn, trade_id, scope, publication_prepared=publication_prepared)
        if not proof.matches(fn) or type(source) is not dict or set(source) != {'payload','binding','publication','descriptor','trade_id'} or source['trade_id'] != trade_id:
            raise ValueError('actual retained publication source read differs')
        trade, binding = _read_bound_trade(conn, trade_id, scope)
        payload = {key:trade[key] for key in PAYLOAD_FIELDS}
        if canonical(source['payload']) != canonical(payload) or canonical(source['binding']) != canonical(binding):
            raise ValueError('fresh actual publication and trade reads differ')
        conn.commit()
        if not preparer_proof.matches(preparer):raise ValueError('actual retained publication PRE changed after read')
        observed = _clock_upper()
        if observed is None:
            return more
        body = dict(schema=4, kind='existing_read_ack', scope=deepcopy(scope), trade=trade, binding=binding)
        raw = canonical(body, MAX_RECEIPT_BYTES)
        with _lock:
            already = any(json.loads(item)['scope'] == scope and json.loads(item)['trade']['id'] == trade_id
                          for item,_ in _pending)
            if not already and len(_pending) < MAX_PENDING:
                _pending.append((raw, observed))
        return more
    except BaseException as error:
        primary=error
        cleanup_confirmed=helper(conn,error,db_rollback,db_retire)
        raise
    finally:
        try:
            with _lock:
                if _recovering.get(scope_sha) is owner:
                    del _recovering[scope_sha]
            if cleanup_confirmed:
                if (database._conn_local is not db_local or database._retired_conn_local is not db_retired
                        or any(not proof.matches(fn) for fn,proof in proofs)):
                    raise ValueError('actual receipt recovery database source changed during work')
        except BaseException as cleanup:
            if primary is None: raise
            try: BaseException.add_note(primary,'Actual receipt recovery cleanup: '+type(cleanup).__name__)
            except BaseException: pass


def read_actual_native_v4_receipt(conn, *, runtime_scope, trade_id, publication_prepared, as_of_ms=None,
                                  include_trade37_readback_v1=False):
    """Read one qualified original price receipt on one caller SQL snapshot.

    Native funding cash remains a separate source; P+B is not an allocation
    or a second funding payment. No account or financial grant is returned.
    """
    from datetime import datetime, timezone
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.funding_money_bridge_v3 import TRADE_FIELDS as PAYLOAD_FIELDS
    from trading.funding_settlement_projection_v2 import project_original_price_operands_data
    from trading.native_training_qualification import _origin
    _validate_constants()
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual publication reader snapshot required')
    if type(trade_id) is not int or trade_id <= 0:
        raise ValueError('actual publication trade ID required')
    if as_of_ms is not None and (type(as_of_ms) is not int or as_of_ms <= 0):
        raise ValueError('actual availability cutoff required')
    if type(include_trade37_readback_v1) is not bool:
        raise ValueError('exact bool trade37 readback v1 opt-in required')
    # This source-bound owner independently recomputes the complete cumulative
    # source/UID/cash/allocation availability, without an N-history rescan.
    schema, schema_proof = _origin('core.futrend_cash_publication_sql_v1', 'verify_schema23')
    reader, reader_proof = _origin('core.futrend_cash_publication_sql_v1', 'read_retained_native_price_binding_db')
    if (publication.verify_schema23 is not schema or not schema_proof.matches(schema) or schema(conn) is not True
            or not schema_proof.matches(schema) or publication.read_retained_native_price_binding_db is not reader
            or not reader_proof.matches(reader)):
        raise ValueError('actual publication reader/schema owner differs')
    source = reader(conn, trade_id, runtime_scope, publication_prepared=publication_prepared)
    if (not reader_proof.matches(reader) or type(source) is not dict
            or set(source) != {'payload','binding','publication','descriptor','trade_id'} or source['trade_id'] != trade_id):
        raise ValueError('actual retained publication reader result differs')
    trade, binding = _read_bound_trade(conn, trade_id, runtime_scope)
    payload = {key:trade[key] for key in PAYLOAD_FIELDS}
    if canonical(source['payload']) != canonical(payload) or canonical(source['binding']) != canonical(binding):
        raise ValueError('source-qualified publication trade read differs')
    rows = conn.execute('SELECT f.scope_sha256,f.kind,f.receipt_body,f.receipt_sha256,f.observed_upper_ms,'
        'w.receipt_sha256,w.available_by_ms FROM main.'+FACTS+' f LEFT JOIN main.'+WITNESSES+
        ' w ON w.trade_id=f.trade_id WHERE f.trade_id=? LIMIT 2', (trade_id,)).fetchall()
    if not rows:
        return None
    if len(rows) != 1:
        raise ValueError('ambiguous original price receipt')
    scope_sha, kind, raw, sha, observed, witness_sha, witness_upper = tuple(rows[0])
    if (scope_sha != digest(runtime_scope) or type(raw) is not bytes or len(raw) > MAX_RECEIPT_BYTES
            or hashlib.sha256(raw).hexdigest() != sha):
        raise ValueError('original price receipt bytes or scope differ')
    body = json.loads(raw)
    if (type(body) is not dict or set(body) != {'schema','kind','scope','trade','binding'}
            or type(body['schema']) is not int or body['schema'] != 4
            or kind not in ('original_commit_ack','existing_read_ack') or body['kind'] != kind
            or body['scope'] != runtime_scope or canonical(body, MAX_RECEIPT_BYTES) != raw
            or canonical(body['trade']) != canonical(trade) or canonical(body['binding']) != canonical(binding)):
        raise ValueError('original price receipt full readback differs')
    if witness_sha is None or witness_upper is None:
        return None
    if (witness_sha != sha or type(observed) is not int or observed <= 0
            or type(witness_upper) is not int or witness_upper < observed):
        raise ValueError('actual receipt readback witness differs')
    available = max(observed, witness_upper, binding['source_available_by_ms'])
    if as_of_ms is not None and available > as_of_ms:
        return None
    stamp = datetime.fromisoformat(trade['sell_time'])
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    price = project_original_price_operands_data(original_payload=payload, actual_sql_readback=payload,
        actual_price_time_ms=int(stamp.timestamp()*1000), actual_trade_id=str(trade_id),
        released_margin_operand=None, source_record_refs=[sha], receipt_payload_projection=payload)
    result = dict(schema=4, kind='actual_native_price_receipt_read_v4', receipt_kind=kind,
        entry_id=binding['entry_id'], consumer_id=binding['consumer_id'], scope_sha256=binding['scope_sha256'],
        source_available_by_ms=binding['source_available_by_ms'], receipt_available_by_ms=observed,
        retained_available_by_ms=witness_upper, available_by_ms=available, price_projection=price,
        source_refs=dict(publication_sha256=binding['publication_sha256'],
            batch_sha256=binding['batch_sha256'], payload_sha256=binding['payload_sha256'],
            receipt_sha256=sha), account_truth_verified=False, financial_authority=False)
    if include_trade37_readback_v1:
        # Only DATA already validated by this original read on this SQL snapshot.
        # No new SQL, source grant, commit ACK or native-cash authority is inferred.
        result['trade37_readback_v1'] = dict(schema_version=1,
            kind='actual_native_v4_trade37_readback_v1', trade_id=trade_id,
            payload=deepcopy(payload), binding=deepcopy(binding), receipt_sha256=sha,
            account_truth_verified=False, financial_authority=False)
    return result
