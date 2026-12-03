"""Prepared source candidate: held-WAL trade availability, not day coverage.

The financial COMMIT, receipt COMMIT and its readback are separate events.
Only the actual cash writer may enqueue its own post-COMMIT observation; a
crash, missing clock or exhausted bounded queue leaves availability unknown.
"""
from collections import deque
from copy import deepcopy
import hashlib
import json
import sqlite3
import sys
import threading

from trading.futrend_cash_batch_plan import canonical, digest

FACTS = 'futrend_trade_receipt_facts_v1'
WITNESSES = 'futrend_trade_receipt_witnesses_v1'
INTENTS = 'futrend_trade_receipt_intents_v1'
INTENT_INDEX = 'idx_futrend_trade_receipt_intents_scope_v1'
TRADE_ENTRY_INDEX = 'idx_futrend_trade_receipt_entry_v1'
MAX_PENDING = 128
_INTENT_DDL = ('CREATE TABLE '+INTENTS+' (trade_id INTEGER PRIMARY KEY REFERENCES trades(id), '
    'batch_sha256 TEXT NOT NULL REFERENCES futrend_cash_batch_descriptors_v1(batch_sha256), '
    "scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64), "
    "payload BLOB NOT NULL CHECK(typeof(payload)='blob' AND length(payload)<=65536), "
    "payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64))")
_INDEX_DDL = 'CREATE INDEX '+INTENT_INDEX+' ON '+INTENTS+'(scope_sha256,trade_id)'
_TRADE_INDEX_DDL = 'CREATE INDEX '+TRADE_ENTRY_INDEX+' ON trades(entry_id,id)'
_FACT_DDL = ('CREATE TABLE '+FACTS+' (trade_id INTEGER PRIMARY KEY REFERENCES trades(id), '
    "scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64), "
    "payload BLOB NOT NULL CHECK(typeof(payload)='blob' AND length(payload)<=65536), "
    "payload_sha256 TEXT NOT NULL CHECK(length(payload_sha256)=64), "
    "original_ack_upper_ms INTEGER NOT NULL CHECK(typeof(original_ack_upper_ms)='integer' AND original_ack_upper_ms>0))")
_WITNESS_DDL = ('CREATE TABLE '+WITNESSES+' (trade_id INTEGER PRIMARY KEY REFERENCES '+FACTS+'(trade_id), '
    "fact_sha256 TEXT NOT NULL CHECK(length(fact_sha256)=64), "
    "available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>0))")
_lock = threading.Lock()
_pending = deque()
_worker_bindings = {}
_worker_lifecycle = {}
_recovery_cursors = {}
_recovery_active = {}
_closed_anchor_cursors = {}


class _ActualDaySchemaPreparation:
    __slots__=('connection','thread','cookies','records','identities')

    def __init__(self,connection,cookies,records,identities):
        frame=sys._getframe(1)
        try:
            if (frame.f_code is not _prepare_worker_day_schema.__code__ or frame.f_globals is not globals()
                    or frame.f_locals.get('conn') is not connection):
                raise ValueError('actual original worker DAY schema preparation required')
        finally:del frame
        for key,value in (('connection',connection),('thread',threading.current_thread()),
                ('cookies',cookies),('records',records),('identities',identities)):
            object.__setattr__(self,key,value)

    def __setattr__(self,key,value):
        raise AttributeError('actual worker DAY schema preparation is immutable')


def _read_day_schema_extensions(conn):
    """Full original DAY26 qualification, outside financial writer locks."""
    from core import futrend_cash_day_v4 as day
    from trading.native_training_qualification import _origin
    functions=tuple((name,*_origin('core.futrend_cash_day_v4',name)) for name in
        ('verified_day_schema_extensions_db','day_coverage_schema_records_v1'))
    if any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in functions):
        raise ValueError('actual legacy receipt DAY source differs')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    first=functions[0][1](conn,FACTS)
    records=() if not first else tuple(row for row in functions[1][1]() if row[2] in (FACTS,WITNESSES))
    expected={('trigger','futrend_day_dirty_'+table+'_'+operation+'_v1',table)
        for table in (FACTS,WITNESSES) for operation in ('insert','update','delete')}
    if (type(first) is not tuple or records and
            (len(records)!=6 or any(type(row) is not tuple or len(row)!=4 or type(row[3]) is not str for row in records)
             or {row[:3] for row in records}!=expected or tuple(row for row in records if row[2]==FACTS)!=first)):
        raise ValueError('actual exact legacy receipt DAY extensions differ')
    if (cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
            or any(getattr(day,name,None) is not fn or not proof.matches(fn) for name,fn,proof in functions)):
        raise ValueError('actual legacy receipt DAY schema/source changed')
    return cookies,records


def _prepare_worker_day_schema(conn):
    """A real short read before the existing worker enters any cash writer."""
    from core import database
    from trading.native_training_qualification import _origin
    frame=sys._getframe(1)
    try:
        if (frame.f_code is not bind_actual_worker.__code__ or frame.f_globals is not globals()
                or type(conn) is not sqlite3.Connection or conn.in_transaction
                or database.get_connection() is not conn):
            raise ValueError('actual idle legacy worker DAY schema PRE required')
    finally:del frame
    names=('_read_day_schema_extensions','_prepare_worker_day_schema','_ActualDaySchemaPreparation.__init__',
        '_ActualDaySchemaPreparation.__setattr__','_require_schema')
    bound=tuple((name,*_origin(__name__,name)) for name in names)
    rollback,rollback_proof=_origin('core.database','_rollback_transaction_preserving')
    retire,retire_proof=_origin('core.database','_retire_failed_native_publication_connection_db')
    if (rollback is not database._rollback_transaction_preserving or not rollback_proof.matches(rollback)
            or retire is not database._retire_failed_native_publication_connection_db or not retire_proof.matches(retire)
            or any(not proof.matches(fn) for name,fn,proof in bound)):
        raise ValueError('actual original legacy DAY PRE/cleanup source differs')
    try:
        conn.execute('BEGIN');cookies,records=_read_day_schema_extensions(conn);conn.commit()
    except BaseException as primary:
        try:clear=rollback(conn,primary,'legacy DAY extension PRE') is True
        except BaseException as cleanup:
            clear=False
            try:BaseException.add_note(primary,'Legacy DAY rollback failure: '+type(cleanup).__name__)
            except BaseException:pass
        if not clear:
            try:
                if retire(conn,primary) is not True:
                    try:BaseException.add_note(primary,'Legacy DAY connection cleanup unconfirmed')
                    except BaseException:pass
            except BaseException as cleanup:
                try:BaseException.add_note(primary,'Legacy DAY retirement failure: '+type(cleanup).__name__)
                except BaseException:pass
        raise
    if (any(not proof.matches(fn) for name,fn,proof in bound)
            or not rollback_proof.matches(rollback) or not retire_proof.matches(retire)):
        raise ValueError('actual legacy DAY PRE source changed')
    identities=tuple((name,fn,fn.__code__,fn.__globals__) for name,fn,proof in bound)
    if any(fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
            for name,fn,code,namespace in identities):
        raise ValueError('actual closed legacy DAY PRE callable profile differs')
    return _ActualDaySchemaPreparation(conn,cookies,records,identities)


def bind_actual_worker(host):
    """Pin both actual SQL owners before the worker enters maintenance locks."""
    thread = threading.current_thread()
    _worker_bindings.pop(thread, None)
    _worker_lifecycle.pop(thread, None)
    from core.futures_bot_reconcile import FuturesReconcileMixin
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.native_training_qualification import _origin
    frame = sys._getframe(1)
    loop, loop_held = _origin('core.futures_bot_reconcile', 'FuturesReconcileMixin._reconcile_loop')
    if (FuturesReconcileMixin._reconcile_loop is not loop or not loop_held.matches(loop)
            or frame.f_code is not loop.__code__ or frame.f_globals is not loop.__globals__
            or frame.f_locals.get('self') is not host
            or threading.current_thread() is not getattr(host, '_reconcile_thread', None)):
        raise ValueError('actual original cash worker required')
    wrapper_fn, wrapper_held = _origin('trading.futrend_cash_worker', '_worker_wrapper')
    scope_fn, scope_held = _origin('trading.futures_reduce_fill_ledger', 'runtime_scope')
    if wrapper_fn is not _worker_wrapper or scope_fn is not runtime_scope:
        raise ValueError('actual worker lifecycle owners required')
    wrapper = wrapper_fn(host)
    shutdown = getattr(host, '_shutdown_event', None)
    write, write_held = _origin('core.database', 'commit_futrend_cash_record_db')
    read, read_held = _origin('core.database', 'read_futrend_committed_cash_record_db')
    planread, planread_held = _origin('core.database', '_read_futrend_cash_descriptor_plan_db')
    anchorread, anchorread_held = _origin('core.database', '_read_futrend_closed_cash_anchor_row_db')
    prefixdata, prefixdata_held = _origin('core.database', '_validate_futrend_batch_prefix_pages_data')
    clock, clock_held = _origin('trading.original_persistence_receipts', 'runtime_clock_sample')
    scope = scope_fn(host)
    if not wrapper_held.matches(wrapper_fn) or not scope_held.matches(scope_fn):
        raise ValueError('actual worker lifecycle owner changed')
    from core import database
    day_prepared=_prepare_worker_day_schema(database.get_connection())
    _worker_lifecycle[thread] = (host, shutdown, wrapper, wrapper_fn, wrapper_held, scope_fn, scope_held,
                                 anchorread, anchorread_held, prefixdata, prefixdata_held,
                                 planread, planread_held, loop, loop_held)
    _worker_bindings[thread] = (host, scope, write, write_held, read, read_held, clock, clock_held, day_prepared)


def _binding():
    thread = threading.current_thread()
    binding = _worker_bindings.get(thread)
    lifecycle = _worker_lifecycle.get(thread)
    if binding is None or lifecycle is None:
        raise ValueError('original cash worker has no current turn binding')
    (host, shutdown, wrapper, wrapper_fn, wrapper_held, scope_fn, scope_held,
     anchorread, anchorread_held, prefixdata, prefixdata_held, planread, planread_held, loop, loop_held) = lifecycle
    if (binding[0] is not host or getattr(host, '_reconcile_thread', None) is not thread
            or getattr(host, '_shutdown_event', None) is not shutdown or shutdown is None
            or shutdown.is_set() is not False or not wrapper_held.matches(wrapper_fn)
            or not scope_held.matches(scope_fn) or not anchorread_held.matches(anchorread)
            or not prefixdata_held.matches(prefixdata) or not planread_held.matches(planread) or not loop_held.matches(loop)
            or wrapper_fn(host) is not wrapper or scope_fn(host) != binding[1]
            or not wrapper_held.matches(wrapper_fn) or not scope_held.matches(scope_fn)):
        _worker_bindings.pop(thread, None)
        _worker_lifecycle.pop(thread, None)
        raise ValueError('actual worker host, thread or lifecycle changed')
    return binding[:8]


def release_actual_worker(host):
    thread = threading.current_thread()
    binding = _worker_bindings.get(thread)
    if binding is not None and binding[0] is host:
        _worker_bindings.pop(thread, None)
        _worker_lifecycle.pop(thread, None)


def _actual_writer(frame):
    from core import database
    fn = database.commit_futrend_cash_record_db
    _, _, original, held, _, _, _, _ = _binding()
    if (fn is not original or not held.matches(fn)
            or frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__):
        raise ValueError('actual cash writer frame required')
    return frame.f_locals


def _upper():
    from trading.original_persistence_receipts import ClockSample, runtime_clock_sample
    _, _, _, _, _, _, original, held = _binding()
    if runtime_clock_sample is not original or not held.matches(original):
        raise ValueError('original availability clock changed')
    sample = runtime_clock_sample()
    if not held.matches(original):
        raise ValueError('original availability clock changed during sample')
    return sample.upper_ms if type(sample) is ClockSample else None


def prepare_actual_trade_intent(conn, trade_id, scope):
    """Freeze the real inserted row inside the genuine held-WAL transaction."""
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    caller = _actual_writer(sys._getframe(1))
    _, bound_scope, _, _, _, _, _, _ = _binding()
    if (caller.get('conn') is not conn or not conn.in_transaction
            or caller.get('trade_id') != trade_id or caller.get('runtime_scope') is not scope
            or scope != bound_scope
            or caller.get('ready', {}).get('kind') != 'trade'):
        raise ValueError('original active held-WAL trade writer required')
    if (type(scope) is not dict or set(scope) != {'bot', 'mode', 'venue', 'account_scope'}
            or scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE'
            or scope['venue'] != 'mexc' or type(scope['account_scope']) is not str):
        raise ValueError('actual scoped FUTREND LIVE owner required')
    row = conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM trades WHERE id=? LIMIT 2',
                       (trade_id,)).fetchall()
    if len(row) != 1:
        raise ValueError('actual inserted trade required')
    trade = dict(zip(TRADE_FIELDS, row[0]))
    payload = caller['ready']['payload']
    if (trade['entry_id'] != caller['plan']['header']['entry_id']
            or any(canonical(trade[k]) != canonical(value) for k, value in payload.items())):
        raise ValueError('actual trade differs from held WAL generation')
    data = dict(schema=1, kind='actual_futrend_cash_trade_v1', receipt_kind='original_commit_ack', scope=deepcopy(scope),
                trade=trade, wal_sha256=digest(caller['ready']), batch_sha256=caller['descriptor']['batch_sha256'],
                consumer_id=caller['ready']['consumer_id'])
    return canonical(data, 65536)


def acknowledge_actual_trade_commit(intent):
    """Called only immediately after the writer's real COMMIT returned."""
    caller = _actual_writer(sys._getframe(1))
    conn = caller.get('conn')
    if (caller.get('trade_intent') is not intent or type(intent) is not bytes
            or not isinstance(conn, sqlite3.Connection) or conn.in_transaction):
        raise ValueError('actual postcommit trade intent required')
    data = json.loads(intent)
    if canonical(data) != intent or data['trade']['id'] != caller.get('trade_id'):
        raise ValueError('actual postcommit intent changed')
    upper = _upper()
    if upper is None:
        return False
    item = (intent, upper)
    with _lock:
        if len(_pending) >= MAX_PENDING:
            return False
        _pending.append(item)
    return True


def retain_actual_trade_intent(conn, intent):
    """Insert DATA only in the original trade transaction; this is no ACK."""
    caller = _actual_writer(sys._getframe(1))
    binding = _binding()
    if (caller.get('conn') is not conn or not conn.in_transaction
            or caller.get('trade_intent') is not intent or type(intent) is not bytes):
        raise ValueError('actual precommit intent owner required')
    data = json.loads(intent)
    if (canonical(data, 65536) != intent or data['receipt_kind'] != 'original_commit_ack'
            or data['scope'] != binding[1] or data['trade']['id'] != caller.get('trade_id')):
        raise ValueError('actual trade intent changed')
    data['receipt_kind'] = 'commit_intent'
    raw = canonical(data, 65536)
    _require_schema(conn)
    conn.execute('INSERT INTO '+INTENTS+'(trade_id,batch_sha256,scope_sha256,payload,payload_sha256) VALUES (?,?,?,?,?)',
        (data['trade']['id'], data['batch_sha256'], digest(binding[1]), raw, hashlib.sha256(raw).hexdigest()))


def prepare_actual_trade_recovery(conn, scope):
    """Freeze the genuine held-WAL recovery read in its original snapshot."""
    from core import database
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    frame = sys._getframe(1)
    fn = database.read_futrend_committed_cash_record_db
    _, bound_scope, _, _, original, held, _, _ = _binding()
    caller = frame.f_locals
    if (fn is not original or not held.matches(fn) or frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__
            or caller.get('conn') is not conn or caller.get('runtime_scope') is not scope or scope != bound_scope
            or not conn.in_transaction or caller.get('ready', {}).get('kind') != 'trade'):
        raise ValueError('actual held-WAL recovery frame required')
    recovered = caller.get('trade')
    if type(recovered) is not dict or type(recovered.get('id')) is not int:
        raise ValueError('actual held-WAL trade read required')
    row = conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM trades WHERE id=? LIMIT 2',
                       (recovered['id'],)).fetchall()
    if len(row) != 1:
        raise ValueError('original recovery trade missing')
    trade = dict(zip(TRADE_FIELDS, row[0]))
    if any(canonical(trade[k]) != canonical(v) for k,v in caller['ready']['payload'].items()):
        raise ValueError('recovery trade differs from held WAL')
    return canonical(dict(schema=1, kind='actual_futrend_cash_trade_v1',
        receipt_kind='existing_read_ack', scope=deepcopy(scope), trade=trade,
        wal_sha256=digest(caller['ready']), batch_sha256=caller['context']['descriptor']['batch_sha256'],
        consumer_id=caller['ready']['consumer_id']), 65536)


def acknowledge_actual_trade_recovery(intent):
    from core import database
    frame = sys._getframe(1); caller = frame.f_locals
    fn = database.read_futrend_committed_cash_record_db
    _, _, _, _, original, held, _, _ = _binding()
    if (fn is not original or not held.matches(fn) or frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__
            or caller.get('recovery_trade_intent') is not intent or type(intent) is not bytes
            or caller['conn'].in_transaction):
        raise ValueError('actual completed recovery read required')
    data = json.loads(intent)
    if canonical(data) != intent or data['receipt_kind'] != 'existing_read_ack':
        raise ValueError('original recovery observation differs')
    upper = _upper()
    if upper is None:
        return False
    with _lock:
        if len(_pending) >= MAX_PENDING:
            return False
        _pending.append((intent, upper))
    return True


def migrate_schema22(conn):
    """Administrative transaction only; never silently alter schema21."""
    from core import database
    frame = sys._getframe(1)
    if (frame.f_code is not database._run_migrations.__code__
            or frame.f_globals is not database._run_migrations.__globals__
            or frame.f_locals.get('conn') is not conn or not conn.in_transaction):
        raise ValueError('schema22 administrative transaction required')
    if conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=21').fetchone()[0] != 1:
        raise ValueError('original schema21 prerequisite required')
    conn.execute(_INTENT_DDL)
    conn.execute(_INDEX_DDL)
    conn.execute(_TRADE_INDEX_DDL)
    conn.execute(_FACT_DDL)
    conn.execute(_WITNESS_DDL)
    for table in (INTENTS, FACTS, WITNESSES):
        for op in ('UPDATE', 'DELETE'):
            conn.execute('CREATE TRIGGER '+table+'_no_'+op.lower()+' BEFORE '+op+' ON '+table+
                         " BEGIN SELECT RAISE(ABORT,'immutable trade receipt'); END")
    conn.execute('INSERT INTO schema_versions(version,applied_at) VALUES (22,datetime(\'now\'))')


def _require_schema(conn):
    caller=sys._getframe(1)
    try:
        writer=any(caller.f_code is fn.__code__ and caller.f_globals is fn.__globals__
            for fn in (retain_actual_trade_intent,drain_one_actual_trade_receipt))
    finally:del caller
    if type(conn) is not sqlite3.Connection:
        raise ValueError('actual legacy receipt SQLite connection required')
    owns_snapshot = not conn.in_transaction
    if writer and owns_snapshot:
        raise ValueError('actual legacy receipt writer transaction required')
    if owns_snapshot:
        # Startup's existing-version check is idle. Bind cleanup before opening
        # our read, and keep the DAY extension and all schema22 checks together.
        from core import database
        from trading.native_training_qualification import _origin
        bound = tuple((name, *_origin(__name__, name)) for name in
                      ('_require_schema', '_read_day_schema_extensions'))
        rollback, rollback_proof = _origin('core.database', '_rollback_transaction_preserving')
        retire, retire_proof = _origin('core.database', '_retire_failed_native_publication_connection_db')
        close, close_proof = _origin('core.database', '_close_failed_connection_init')
        if (rollback is not database._rollback_transaction_preserving or not rollback_proof.matches(rollback)
                or retire is not database._retire_failed_native_publication_connection_db or not retire_proof.matches(retire)
                or close is not database._close_failed_connection_init or not close_proof.matches(close)
                or any(globals().get(name) is not owner or not proof.matches(owner)
                       for name, owner, proof in bound)):
            raise ValueError('actual legacy schema read/cleanup source differs')
        cleanup_identities = tuple((name, fn, fn.__code__, fn.__globals__) for name, fn in (
            ('_rollback_transaction_preserving', rollback),
            ('_retire_failed_native_publication_connection_db', retire),
            ('_close_failed_connection_init', close)))
        if (sys.modules.get('core.database') is not database
                or any(getattr(database, name, None) is not fn or fn.__globals__ is not vars(database)
                       or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                       for name, fn, code, namespace in cleanup_identities)):
            raise ValueError('actual legacy cleanup callable profile differs')
    try:
        if owns_snapshot:
            conn.execute('BEGIN')
        if writer:
            binding=_worker_bindings.get(threading.current_thread())
            prepared=None if binding is None or len(binding)!=9 else binding[8]
            if (type(prepared) is not _ActualDaySchemaPreparation or prepared.connection is not conn
                    or prepared.thread is not threading.current_thread()
                    or prepared.cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
                        conn.execute('PRAGMA temp.schema_version').fetchone()[0])):
                raise ValueError('actual legacy DAY writer schema PRE/cookie differs')
            for name,fn,code,namespace in prepared.identities:
                actual=sys.modules[__name__]
                for part in name.split('.'):actual=getattr(actual,part,None)
                if (actual is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                        or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None):
                    raise ValueError('actual legacy DAY writer source identity changed')
            day_cookies=prepared.cookies;day_extensions=prepared.records
        else:day_cookies,day_extensions=_read_day_schema_extensions(conn)
        subjects=('schema_versions','trades',INTENTS,FACTS,WITNESSES)
        if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
                ','.join('lower(?)' for name in subjects)+") OR (type='trigger' AND lower(tbl_name) IN ("+
                ','.join('lower(?)' for name in subjects)+')) LIMIT 1',subjects+subjects).fetchone() is not None:
            raise ValueError('actual legacy receipt rejects TEMP shadows and triggers')
        if conn.execute('PRAGMA foreign_keys').fetchone()[0] != 1:
            raise ValueError('schema22 requires enforced foreign keys')
        if conn.execute('SELECT COUNT(*) FROM schema_versions WHERE version=22').fetchone()[0] != 1:
            raise ValueError('explicit schema22 unavailable')
        trade_index = conn.execute("SELECT type,tbl_name,sql FROM sqlite_master WHERE name=? LIMIT 2",
                                   (TRADE_ENTRY_INDEX,)).fetchall()
        if len(trade_index) != 1 or tuple(trade_index[0]) != ('index', 'trades', _TRADE_INDEX_DDL):
            raise ValueError('schema22 trade entry seek index differs')
        expected = {
            INTENTS: [('trade_id','INTEGER',0,1), ('batch_sha256','TEXT',1,0), ('scope_sha256','TEXT',1,0),
                      ('payload','BLOB',1,0), ('payload_sha256','TEXT',1,0)],
            FACTS: [('trade_id','INTEGER',0,1), ('scope_sha256','TEXT',1,0),
                    ('payload','BLOB',1,0), ('payload_sha256','TEXT',1,0),
                    ('original_ack_upper_ms','INTEGER',1,0)],
            WITNESSES: [('trade_id','INTEGER',0,1), ('fact_sha256','TEXT',1,0),
                        ('available_by_ms','INTEGER',1,0)],
        }
        for table, fields in expected.items():
            expected_sql = _INTENT_DDL if table == INTENTS else _FACT_DDL if table == FACTS else _WITNESS_DDL
            master = conn.execute("SELECT type,sql FROM sqlite_master WHERE name=?", (table,)).fetchall()
            if len(master) != 1 or tuple(master[0]) != ('table', expected_sql):
                raise ValueError('schema22 table definition differs')
            actual = [tuple(row)[1:3] + tuple(row)[3:4] + tuple(row)[5:6]
                      for row in conn.execute('PRAGMA table_info('+table+')')]
            if actual != fields:
                raise ValueError('schema22 table contract differs')
            triggers = {row[0]:row[1] for row in conn.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND tbl_name=?", (table,))}
            expected_triggers = {table+'_no_'+op.lower(): 'CREATE TRIGGER '+table+'_no_'+op.lower()+
                ' BEFORE '+op+' ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable trade receipt'); END"
                for op in ('UPDATE', 'DELETE')}
            expected_triggers.update({row[1]:row[3] for row in day_extensions if row[2]==table})
            if triggers != expected_triggers:
                raise ValueError('schema22 immutable triggers differ')
            indexes = [tuple(row) for row in conn.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='index' AND tbl_name=? ORDER BY name", (table,))]
            expected_indexes = [(INTENT_INDEX, _INDEX_DDL)] if table == INTENTS else []
            if indexes != expected_indexes:
                raise ValueError('schema22 index definition differs')
        for table, target in ((FACTS, 'trades'), (WITNESSES, FACTS)):
            fks = [tuple(row) for row in conn.execute('PRAGMA foreign_key_list('+table+')')]
            if len(fks) != 1 or fks[0][2:5] != (target, 'trade_id', 'trade_id' if table == WITNESSES else 'id'):
                raise ValueError('schema22 foreign key differs')
        intent_fks = {tuple(row)[2:5] for row in conn.execute('PRAGMA foreign_key_list('+INTENTS+')')}
        if intent_fks != {('trades','trade_id','id'), ('futrend_cash_batch_descriptors_v1','batch_sha256','batch_sha256')}:
            raise ValueError('schema22 original trade and batch foreign keys differ')
        if day_cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
                conn.execute('PRAGMA temp.schema_version').fetchone()[0]):
            raise ValueError('actual legacy receipt DAY schema cookie changed')
        if owns_snapshot:
            conn.commit()
            if conn.in_transaction:
                raise ValueError('actual legacy schema read did not close its transaction')
    except BaseException as primary:
        # Caller-owned read/admin/writer transactions remain their owner's job.
        if owns_snapshot:
            try:
                if (sys.modules.get('core.database') is not database
                        or any(getattr(database, name, None) is not fn or fn.__code__ is not code
                               or fn.__globals__ is not namespace or fn.__defaults__ is not None
                               or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                               for name, fn, code, namespace in cleanup_identities[:1])):
                    raise ValueError('actual legacy rollback owner changed')
                clear = rollback(conn, primary, 'legacy receipt schema read') is True
                clear = clear and conn.in_transaction is False
            except BaseException as cleanup:
                clear = False
                try: BaseException.add_note(primary, 'Legacy schema rollback failure: ' + type(cleanup).__name__)
                except BaseException: pass
            if not clear:
                try:
                    # Retirement dispatches Close through database's live globals.
                    # Recheck both actual owners after any failed rollback callback.
                    if (sys.modules.get('core.database') is not database
                            or any(getattr(database, name, None) is not fn or fn.__code__ is not code
                                   or fn.__globals__ is not namespace or fn.__defaults__ is not None
                                   or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                                   for name, fn, code, namespace in cleanup_identities[1:])):
                        raise ValueError('actual legacy retirement/close owner changed')
                    clear = retire(conn, primary) is True
                except BaseException as cleanup:
                    clear = False
                    try: BaseException.add_note(primary, 'Legacy schema retirement failure: ' + type(cleanup).__name__)
                    except BaseException: pass
                if not clear:
                    try: BaseException.add_note(primary, 'Legacy schema connection cleanup unconfirmed; source POST skipped')
                    except BaseException: pass
        # Never replace the original failure or inspect full source on an
        # unconfirmed handle. The original get_connection drains retired state.
        raise
    if owns_snapshot:
        if (conn.in_transaction or rollback is not database._rollback_transaction_preserving
                or retire is not database._retire_failed_native_publication_connection_db
                or close is not database._close_failed_connection_init
                or not rollback_proof.matches(rollback) or not retire_proof.matches(retire) or not close_proof.matches(close)
                or any(globals().get(name) is not owner or not proof.matches(owner)
                       for name, owner, proof in bound)):
            raise ValueError('actual legacy schema read/cleanup source changed')


def drain_one_actual_trade_receipt(host):
    """Existing worker drains one postcommit intent, outside State/close locks."""
    from core import database
    from core.futures_bot_reconcile import FuturesReconcileMixin
    caller = sys._getframe(1)
    binding = _binding()
    lifecycle = _worker_lifecycle[threading.current_thread()]
    fn, held = lifecycle[-2:]
    if (FuturesReconcileMixin._reconcile_loop is not fn or not held.matches(fn)
            or caller.f_code is not fn.__code__ or caller.f_globals is not fn.__globals__
            or caller.f_locals.get('self') is not host or binding[0] is not host
            or threading.current_thread() is not getattr(host, '_reconcile_thread', None)):
        raise ValueError('actual cash worker thread required')
    scope = binding[1]
    with _lock:
        index = next((i for i, (raw, _) in enumerate(_pending)
                      if json.loads(raw)['scope'] == scope), None)
        if index is None:
            return False
        item = _pending[index]
        del _pending[index]
    raw, upper = item
    data = json.loads(raw); trade = data['trade']; trade_id = trade['id']
    conn = database.get_connection()
    if conn.in_transaction:
        raise ValueError('receipt drain requires idle worker connection')
    try:
        from trading.sim_trade_fragment_availability import TRADE_FIELDS
        conn.execute('BEGIN IMMEDIATE')
        _require_schema(conn)
        actual = conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM trades WHERE id=?', (trade_id,)).fetchone()
        if actual is None or canonical(dict(zip(TRADE_FIELDS, actual))) != canonical(trade):
            raise ValueError('postcommit trade readback differs')
        sha = hashlib.sha256(raw).hexdigest()
        old = conn.execute('SELECT scope_sha256,payload,payload_sha256,original_ack_upper_ms FROM '+FACTS+
                           ' WHERE trade_id=?', (trade_id,)).fetchone()
        values = (digest(scope), raw, sha, upper)
        if old is None:
            conn.execute('INSERT INTO '+FACTS+' VALUES (?,?,?,?,?)', (trade_id, *values))
        elif tuple(old) != values:
            prior = json.loads(old[1])
            if (old[0] != digest(scope) or hashlib.sha256(old[1]).hexdigest() != old[2]
                    or canonical(prior) != old[1] or prior.get('scope') != scope
                    or canonical(prior['trade']) != canonical(trade)
                    or (prior.get('kind') == data['kind'] and
                        any(prior.get(k) != data.get(k) for k in
                            ('batch_sha256','consumer_id','wal_sha256','anchor_id','anchor_payload_sha256')))):
                raise ValueError('conflicting original trade receipt')
            # Preserve the first genuine observation, including its own clock.
            raw, sha, upper = old[1], old[2], old[3]
            values = tuple(old)
        conn.commit()
        conn.execute('BEGIN IMMEDIATE')
        _require_schema(conn)
        readback = conn.execute('SELECT scope_sha256,payload,payload_sha256,original_ack_upper_ms FROM '+FACTS+
                                ' WHERE trade_id=?', (trade_id,)).fetchone()
        if readback is None or tuple(readback) != values:
            raise ValueError('committed original receipt readback differs')
        available = _upper()
        if available is None or available < upper:
            conn.rollback()
            return False
        witness = conn.execute('SELECT fact_sha256,available_by_ms FROM '+WITNESSES+
                               ' WHERE trade_id=?', (trade_id,)).fetchone()
        if witness is None:
            conn.execute('INSERT INTO '+WITNESSES+' VALUES (?,?,?)',
                         (trade_id, sha, available))
        elif witness[0] != sha:
            raise ValueError('trade receipt witness differs')
        conn.commit()
        return True
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise


def has_pending_actual_trade_receipts(host):
    """Check only this bound worker's scope under the queue owner lock."""
    binding = _binding()
    if binding[0] is not host:
        raise ValueError('actual cash worker host required')
    with _lock:
        return any(json.loads(raw)['scope'] == binding[1] for raw, _ in _pending)


def recover_one_actual_trade_intent(host):
    """One indexed durable intent; a fresh SQL read can only mint read ACK.

    Each pass freezes its scope's actual indexed highwater. New inserts wait
    for the next pass, so an old failed row cannot be starved by a growing
    stream. Losing this volatile cursor only causes conservative rereading.
    """
    from core import database
    from core.futures_bot_reconcile import FuturesReconcileMixin
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    caller = sys._getframe(1)
    binding = _binding()
    fn, held = _worker_lifecycle[threading.current_thread()][-2:]
    if (FuturesReconcileMixin._reconcile_loop is not fn or not held.matches(fn)
            or caller.f_code is not fn.__code__ or caller.f_globals is not fn.__globals__
            or caller.f_locals.get('self') is not host or binding[0] is not host):
        raise ValueError('actual cash worker recovery caller required')
    scope = binding[1]; scope_sha = digest(scope)
    conn = database.get_connection()
    if conn.in_transaction:
        raise ValueError('intent recovery needs idle original worker connection')
    registration_owner = object()
    try:
        with _lock:
            if scope_sha not in _recovery_cursors and len(_recovery_cursors) >= MAX_PENDING:
                raise ValueError('bounded receipt recovery scope capacity reached')
            if scope_sha in _recovery_active:
                return False
            _recovery_active[scope_sha] = registration_owner
            cursor, highwater = _recovery_cursors.get(scope_sha, (0, None))
        conn.execute('BEGIN')
        _require_schema(conn)
        if highwater is None:
            newest = conn.execute('SELECT trade_id FROM '+INTENTS+' INDEXED BY '+INTENT_INDEX+
                ' WHERE scope_sha256=? ORDER BY trade_id DESC LIMIT 1', (scope_sha,)).fetchone()
            if newest is None:
                conn.commit()
                with _lock:
                    _recovery_cursors[scope_sha] = (0, None)
                return False
            highwater = newest[0]
            if type(highwater) is not int or highwater <= 0:
                raise ValueError('actual scope intent highwater differs')
            with _lock:
                _recovery_cursors[scope_sha] = (0, highwater)
        rows = conn.execute('SELECT trade_id,batch_sha256,scope_sha256,payload,payload_sha256 FROM '+INTENTS+
            ' INDEXED BY '+INTENT_INDEX+' WHERE scope_sha256=? AND trade_id>? AND trade_id<=? '
            'ORDER BY trade_id LIMIT 2', (scope_sha, cursor, highwater)).fetchall()
        if not rows:
            conn.commit()
            with _lock:
                _recovery_cursors[scope_sha] = (0, None)
            return False
        trade_id, batch_sha, actual_scope, raw, fingerprint = tuple(rows[0])
        if type(trade_id) is not int or not cursor < trade_id <= highwater:
            raise ValueError('durable intent cursor differs')
        more = len(rows) == 2
        # Advance even past a corrupt intent; later wraps retry it without
        # starving all newer trade identities in the same scope.
        with _lock:
            _recovery_cursors[scope_sha] = (trade_id, highwater) if more else (0, None)
        if (actual_scope != scope_sha or type(raw) is not bytes or len(raw) > 65536
                or hashlib.sha256(raw).hexdigest() != fingerprint):
            raise ValueError('durable intent bytes or scope differ')
        data = json.loads(raw)
        if (type(data) is not dict or set(data) != {'schema','kind','receipt_kind','scope','trade','wal_sha256','batch_sha256','consumer_id'}
                or data['schema'] != 1 or data['kind'] != 'actual_futrend_cash_trade_v1'
                or data['receipt_kind'] != 'commit_intent' or data['scope'] != scope
                or data['batch_sha256'] != batch_sha
                or canonical(data, 65536) != raw or data['trade']['id'] != trade_id):
            raise ValueError('actual durable intent preimage differs')
        row = conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM trades WHERE id=?', (trade_id,)).fetchone()
        if row is None or canonical(dict(zip(TRADE_FIELDS, row))) != canonical(data['trade']):
            raise ValueError('fresh durable intent trade read differs')
        planread, planread_held = _worker_lifecycle[threading.current_thread()][-4:-2]
        if database._read_futrend_cash_descriptor_plan_db is not planread or not planread_held.matches(planread):
            raise ValueError('original durable plan reader changed')
        descriptor, plan = planread(conn, batch_sha)
        if (not planread_held.matches(planread) or descriptor['batch_sha256'] != batch_sha
                or plan['header']['scope'] != scope or plan['header']['entry_id'] != data['trade']['entry_id']):
            raise ValueError('durable original plan generation or scope differs')
        fragments = [item for item in plan['fragments'] if item['consumer_id'] == data['consumer_id']]
        if (len(fragments) != 1 or fragments[0]['committed_at_plan_start'] is not False
                or any(canonical(data['trade'][k]) != canonical(v)
                       for k,v in fragments[0]['trade_operands'].items())):
            raise ValueError('durable original planned trade operands differ')
        complete = conn.execute('SELECT 1 FROM '+FACTS+' f JOIN '+WITNESSES+
            ' w ON w.trade_id=f.trade_id AND w.fact_sha256=f.payload_sha256 WHERE f.trade_id=?',
            (trade_id,)).fetchone() is not None
        conn.commit()
        if complete:
            return more
        # This clock is sampled after the actual read snapshot completed.
        upper = _upper()
        if upper is None:
            return more
        data['receipt_kind'] = 'existing_read_ack'
        recovered = canonical(data, 65536)
        with _lock:
            already_pending = any(json.loads(item)['scope'] == scope and
                json.loads(item)['trade']['id'] == trade_id for item, _ in _pending)
            if not already_pending and len(_pending) < MAX_PENDING:
                _pending.append((recovered, upper))
        return more
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        with _lock:
            if _recovery_active.get(scope_sha) is registration_owner:
                del _recovery_active[scope_sha]


def recover_one_closed_anchor_trade(host):
    """Bounded original closed-anchor read; never invent an old commit ACK.

    One primary-key anchor slot and at most one of its 128 trade fragments are
    advanced per turn. The pass highwater is fixed, including foreign-scope
    slots; no account data from those slots is materialized or attributed.
    """
    from core import database
    from core.futures_bot_reconcile import FuturesReconcileMixin
    from trading.futrend_cash_batch_plan import TRADE_FIELDS
    caller = sys._getframe(1); binding = _binding()
    life = _worker_lifecycle[threading.current_thread()]
    fn, held = life[-2:]
    if (FuturesReconcileMixin._reconcile_loop is not fn or not held.matches(fn)
            or caller.f_code is not fn.__code__ or caller.f_globals is not fn.__globals__
            or caller.f_locals.get('self') is not host or binding[0] is not host):
        raise ValueError('actual cash worker closed-anchor recovery caller required')
    scope = binding[1]; scope_sha = digest(scope)
    conn = database.get_connection()
    if conn.in_transaction:
        raise ValueError('closed-anchor recovery needs idle original worker connection')
    owner = object()
    try:
        with _lock:
            if scope_sha not in _closed_anchor_cursors and len(_closed_anchor_cursors) >= MAX_PENDING:
                raise ValueError('bounded closed-anchor recovery scope capacity reached')
            if scope_sha in _recovery_active:
                return False
            _recovery_active[scope_sha] = owner
            cursor, highwater, fragment_index = _closed_anchor_cursors.get(scope_sha, (0, None, 0))
        conn.execute('BEGIN')
        _require_schema(conn)
        if highwater is None:
            newest = conn.execute('SELECT anchor_id FROM futrend_closed_cash_anchors_v1 '
                                  'ORDER BY anchor_id DESC LIMIT 1').fetchone()
            if newest is None:
                conn.commit()
                with _lock:
                    _closed_anchor_cursors[scope_sha] = (0, None, 0)
                return False
            highwater = newest[0]
            if type(highwater) is not int or highwater <= 0:
                raise ValueError('actual closed-anchor highwater differs')
            with _lock:
                _closed_anchor_cursors[scope_sha] = (0, highwater, 0)
        # The INTEGER PRIMARY KEY seek walks at most two physical rows; the
        # first read exposes only a foreign row's opaque scope digest.
        rows = conn.execute('SELECT anchor_id,scope_sha256 FROM futrend_closed_cash_anchors_v1 '
            'WHERE anchor_id>? AND anchor_id<=? ORDER BY anchor_id LIMIT 2', (cursor, highwater)).fetchall()
        if not rows:
            conn.commit()
            with _lock:
                _closed_anchor_cursors[scope_sha] = (0, None, 0)
            return False
        anchor_id, row_scope = tuple(rows[0]); more = len(rows) == 2
        if type(anchor_id) is not int or not cursor < anchor_id <= highwater:
            raise ValueError('actual closed-anchor cursor differs')
        if row_scope != scope_sha:
            conn.commit()
            with _lock:
                _closed_anchor_cursors[scope_sha] = (anchor_id, highwater, 0) if more else (0, None, 0)
            return False  # One foreign anchor slot per ordinary worker turn.
        # Advance to the next anchor on malformed source; a later finite pass
        # retries it without starving the remaining scope.
        with _lock:
            _closed_anchor_cursors[scope_sha] = (anchor_id, highwater, 0) if more else (0, None, 0)
        index = conn.execute("SELECT sql FROM sqlite_master WHERE type='index' AND name='idx_trades_dedup' LIMIT 2").fetchall()
        expected = "createuniqueindexidx_trades_dedupontrades(bot_name,symbol,buy_time,sell_time,is_partial,coalesce(is_futures,0),coalesce(exchange_order_id,''),coalesce(entry_id,''))"
        if (len(index) != 1 or type(index[0][0]) is not str
                or ''.join(index[0][0].lower().split()).replace('ifnotexists','') != expected):
            raise ValueError('actual original trade uniqueness index differs')
        identity = conn.execute("SELECT CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB))<=64 THEN entry_id END, "
            "CASE WHEN typeof(symbol)='text' AND length(CAST(symbol AS BLOB))<=24 THEN symbol END "
            'FROM futrend_closed_cash_anchors_v1 WHERE anchor_id=?', (anchor_id,)).fetchone()
        if identity is None or type(identity[0]) is not str or type(identity[1]) is not str:
            raise ValueError('actual closed anchor identity absent')
        anchorread, anchorheld, prefixdata, prefixheld = life[-8:-4]
        planread, planheld = life[-4:-2]
        if (database._read_futrend_closed_cash_anchor_row_db is not anchorread or not anchorheld.matches(anchorread)
                or database._validate_futrend_batch_prefix_pages_data is not prefixdata or not prefixheld.matches(prefixdata)
                or database._read_futrend_cash_descriptor_plan_db is not planread or not planheld.matches(planread)):
            raise ValueError('actual original anchor/plan/prefix owners changed')
        anchor = anchorread(conn, runtime_scope=scope, symbol=identity[1], entry_id=identity[0])
        if anchor is None or anchor['anchor_id'] != anchor_id:
            raise ValueError('actual immutable closed anchor differs')
        descriptor, plan = planread(conn, anchor['closing_batch_sha256'])
        header = plan['header']
        if (digest(plan) != anchor['closing_plan_sha256'] or header['scope'] != scope
                or any(header[k] != anchor[k] for k in ('entry_id','position_id','symbol','position_type',
                    'entry_identity_sha256','physical_set_sha256','source_policy_sha256'))
                or header['physical_revision'] != anchor['terminal_physical_revision']
                or canonical(plan['source_facts']['entry_identity']) != canonical(anchor['entry_identity'])
                or descriptor['batch_sha256'] != anchor['closing_batch_sha256']):
            raise ValueError('actual original final descriptor differs from anchor')
        fragments = plan['fragments']
        if type(fragments) is not list or not 1 <= len(fragments) <= 128 or not 0 <= fragment_index < len(fragments):
            raise ValueError('actual bounded closed fragment cursor differs')
        records = []; fragment_trade = {}
        columns = ('id',) + TRADE_FIELDS
        lengths = '+'.join('COALESCE(length(CAST('+k+' AS BLOB)),0)' for k in columns)
        projections = ','.join('CASE WHEN ('+lengths+')<=16384 THEN '+k+' END' for k in columns)
        for fragment in fragments:
            operands = fragment['trade_operands']
            matches = conn.execute('SELECT '+projections+' FROM trades INDEXED BY idx_trades_dedup '
                "WHERE bot_name=? AND symbol=? AND buy_time=? AND sell_time=? AND is_partial=? "
                "AND COALESCE(is_futures,0)=? AND COALESCE(exchange_order_id,'')=? "
                "AND COALESCE(entry_id,'')=? LIMIT 2", (operands['bot_name'], operands['symbol'],
                    operands['buy_time'], operands['sell_time'], operands['is_partial'], operands['is_futures'],
                    operands['exchange_order_id'], operands['entry_id'])).fetchall()
            if len(matches) != 1:
                raise ValueError('actual original planned trade missing or ambiguous')
            row = tuple(matches[0]); record = dict(zip(columns, row))
            if any(canonical(record[k]) != canonical(v) for k,v in operands.items()):
                raise ValueError('actual trade differs from original fragment')
            records.append(row); fragment_trade[fragment['consumer_id']] = record
        records.sort(key=lambda value:value[0])
        # The exact complete entry inventory must contain no additional trade
        # outside the original anchored plan. The schema22 non-unique index
        # makes the bounded 129-ID check a seek, not a global history scan.
        actual_ids = conn.execute('SELECT id FROM trades INDEXED BY '+TRADE_ENTRY_INDEX+
            ' WHERE entry_id=? ORDER BY id LIMIT 129', (header['entry_id'],)).fetchall()
        if [row[0] for row in actual_ids] != [row[0] for row in records]:
            raise ValueError('actual complete anchored trade inventory differs')
        prefixes = prefixdata(header, records, ())
        if (prefixes['bookings_sha256'] != anchor['bookings_sha256']
                or len(fragment_trade) != len(fragments)
                or not anchorheld.matches(anchorread) or not prefixheld.matches(prefixdata) or not planheld.matches(planread)):
            raise ValueError('actual closed anchor booking commitment differs')
        selected = None
        for position in range(fragment_index, len(fragments)):
            item = fragments[position]
            candidate_trade = fragment_trade[item['consumer_id']]
            candidate_id = candidate_trade['id']
            present = conn.execute('SELECT 1 FROM '+INTENTS+' WHERE trade_id=? UNION ALL '
                'SELECT 1 FROM '+FACTS+' f JOIN '+WITNESSES+
                ' w ON w.trade_id=f.trade_id AND w.fact_sha256=f.payload_sha256 WHERE f.trade_id=? LIMIT 1',
                (candidate_id, candidate_id)).fetchone() is not None
            if not present:
                selected = (position, item, candidate_trade)
                break
        if selected is None:
            conn.commit()
            return False  # Avoid a hot rescan of already covered history.
        position, fragment, trade = selected
        trade_id = trade['id']
        next_fragment = position + 1
        if next_fragment < len(fragments):
            with _lock:
                _closed_anchor_cursors[scope_sha] = (cursor, highwater, next_fragment)
            more_work = True
        else:
            more_work = False  # The next anchor waits for the normal idle turn.
        conn.commit()
        upper = _upper()
        if upper is None:
            return more_work
        data = dict(schema=1, kind='actual_futrend_closed_anchor_trade_v1', receipt_kind='existing_read_ack',
            scope=deepcopy(scope), trade=trade, batch_sha256=anchor['closing_batch_sha256'],
            consumer_id=fragment['consumer_id'], anchor_id=anchor_id,
            anchor_payload_sha256=anchor['anchor_payload_sha256'])
        raw = canonical(data, 65536)
        with _lock:
            already = any(json.loads(item)['scope'] == scope and json.loads(item)['trade']['id'] == trade_id
                          for item, _ in _pending)
            if not already and len(_pending) < MAX_PENDING:
                _pending.append((raw, upper))
        return more_work
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    finally:
        with _lock:
            if _recovery_active.get(scope_sha) is owner:
                del _recovery_active[scope_sha]


def read_actual_trade_receipt(conn, *, scope, trade_id, as_of_ms=None):
    """Read original trade and receipt on the caller's one SQL snapshot."""
    from trading.sim_trade_fragment_availability import TRADE_FIELDS
    from trading.funding_settlement_projection_v2 import project_original_price_operands_data
    from trading.funding_money_bridge_v3 import TRADE_FIELDS as PAYLOAD_FIELDS
    from datetime import datetime, timezone
    if not isinstance(conn, sqlite3.Connection) or not conn.in_transaction:
        raise ValueError('active actual financial snapshot required')
    if type(trade_id) is not int or trade_id <= 0:
        raise ValueError('actual trade identity required')
    if as_of_ms is not None and (type(as_of_ms) is not int or as_of_ms <= 0):
        raise ValueError('actual availability cutoff required')
    _require_schema(conn)
    row = conn.execute('SELECT '+','.join('t.'+x for x in TRADE_FIELDS)+
        ',f.scope_sha256,f.payload,f.payload_sha256,f.original_ack_upper_ms,'
        'w.fact_sha256,w.available_by_ms FROM trades t JOIN '+FACTS+' f ON f.trade_id=t.id '
        'LEFT JOIN '+WITNESSES+' w ON w.trade_id=f.trade_id WHERE t.id=?', (trade_id,)).fetchone()
    if row is None:
        return None
    row = tuple(row); trade = dict(zip(TRADE_FIELDS, row[:len(TRADE_FIELDS)]))
    scope_sha, raw, sha, ack, witness_sha, available = row[len(TRADE_FIELDS):]
    if scope_sha != digest(scope) or type(raw) is not bytes or hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError('original trade receipt scope or bytes differ')
    data = json.loads(raw)
    common = {'schema','kind','receipt_kind','scope','trade','batch_sha256','consumer_id'}
    if type(data) is not dict or data.get('schema') != 1:
        raise ValueError('original trade receipt kind differs')
    if data.get('kind') == 'actual_futrend_cash_trade_v1':
        source_valid = (set(data) == common | {'wal_sha256'}
            and data.get('receipt_kind') in ('original_commit_ack','existing_read_ack')
            and type(data.get('wal_sha256')) is str and len(data['wal_sha256']) == 64)
    elif data.get('kind') == 'actual_futrend_closed_anchor_trade_v1':
        source_valid = (set(data) == common | {'anchor_id','anchor_payload_sha256'}
            and data.get('receipt_kind') == 'existing_read_ack'
            and type(data.get('anchor_id')) is int and data['anchor_id'] > 0
            and type(data.get('anchor_payload_sha256')) is str and len(data['anchor_payload_sha256']) == 64)
        if source_valid:
            from core import database
            anchor = database._read_futrend_closed_cash_anchor_row_db(conn, runtime_scope=scope,
                symbol=trade['symbol'], entry_id=trade['entry_id'])
            source_valid = (anchor is not None and anchor['anchor_id'] == data['anchor_id']
                and anchor['anchor_payload_sha256'] == data['anchor_payload_sha256']
                and anchor['closing_batch_sha256'] == data['batch_sha256'])
    else:
        source_valid = False
    if (not source_valid or canonical(data) != raw or data['scope'] != scope
            or canonical(data['trade']) != canonical(trade)):
        raise ValueError('original trade receipt and SQL row differ')
    if witness_sha is None or available is None:
        return None
    if witness_sha != sha or type(ack) is not int or type(available) is not int or available < ack:
        raise ValueError('original trade receipt witness differs')
    if as_of_ms is not None and available > as_of_ms:
        return None
    stamp = datetime.fromisoformat(trade['sell_time'])
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    event_ms = int(stamp.timestamp()*1000)
    payload = {key:trade[key] for key in PAYLOAD_FIELDS}
    return dict(available_by_ms=available, receipt_kind=data['receipt_kind'],
        projection=project_original_price_operands_data(original_payload=payload,
            actual_sql_readback=payload, actual_price_time_ms=event_ms,
            actual_trade_id=str(trade_id), released_margin_operand=None,
            source_record_refs=[sha], receipt_payload_projection=payload))
