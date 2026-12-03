"""Persistent genuine account-observation windows for the existing cash worker.

These rows establish observed inventory coverage, not bot ownership, a price,
an allocation, historical exchange retention or a reconstructed commit ACK.
The DAY owner still owes complete producer/UID/PID/R1/receipt reconciliation.
"""
from copy import deepcopy
import hashlib
import json
import sqlite3
import sys
import threading
from _thread import LockType
from types import ModuleType

OPERATIONS = 'futrend_day_inventory_operations_v1'
PROGRESS = 'futrend_day_inventory_progress_v1'
OBSERVATIONS = 'futrend_day_inventory_observations_v1'
MEMBERS = 'futrend_day_inventory_members_v1'
COMPLETIONS = 'futrend_day_inventory_completions_v1'
WITNESSES = 'futrend_day_inventory_read_witnesses_v1'
ORDER_JOBS = 'futrend_day_inventory_order_jobs_v1'
ORDER_SUBJECTS = 'futrend_day_inventory_order_subjects_v1'
TABLES = (OPERATIONS, PROGRESS, OBSERVATIONS, MEMBERS, COMPLETIONS, WITNESSES, ORDER_JOBS, ORDER_SUBJECTS)
PHASES = ('jobs_intents','jobs_claims','uid_start', 'open_first', 'history_first', 'funding_first',
          'orders_first','history_second', 'funding_second','orders_second', 'open_second', 'uid_end', 'complete')
MAX_BODY = 1048576


def _constants():
    if (TABLES != ('futrend_day_inventory_operations_v1','futrend_day_inventory_progress_v1',
            'futrend_day_inventory_observations_v1','futrend_day_inventory_members_v1',
            'futrend_day_inventory_completions_v1','futrend_day_inventory_read_witnesses_v1',
            'futrend_day_inventory_order_jobs_v1','futrend_day_inventory_order_subjects_v1')
            or (OPERATIONS, PROGRESS, OBSERVATIONS, MEMBERS, COMPLETIONS, WITNESSES, ORDER_JOBS, ORDER_SUBJECTS) != TABLES
            or PHASES != ('jobs_intents','jobs_claims','uid_start','open_first','history_first','funding_first',
                'orders_first','history_second','funding_second','orders_second','open_second','uid_end','complete')
            or MAX_BODY != 1048576):
        raise ValueError('closed original account inventory constants required')


def schema_records_v1():
    """Exact additive Schema26 objects; creation belongs to its administrative TX."""
    _constants()
    records = []
    def table(name, body):records.append(('table',name,name,'CREATE TABLE '+name+' '+body))
    def index(name, owner, columns):records.append(('index',name,owner,'CREATE INDEX '+name+' ON '+owner+'('+columns+')'))
    table(OPERATIONS, '''(operation_id TEXT PRIMARY KEY NOT NULL CHECK(length(operation_id)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        sequence INTEGER NOT NULL CHECK(typeof(sequence)='integer' AND sequence>0),
        since_ms INTEGER NOT NULL CHECK(typeof(since_ms)='integer' AND since_ms>0),
        until_ms INTEGER NOT NULL CHECK(typeof(until_ms)='integer' AND until_ms>=since_ms AND until_ms-since_ms<86400000),
        created_lower_ms INTEGER NOT NULL,created_upper_ms INTEGER NOT NULL CHECK(created_upper_ms>=created_lower_ms),
        previous_operation_id TEXT REFERENCES futrend_day_inventory_operations_v1(operation_id),
        body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=4096),
        UNIQUE(scope_sha256,sequence))''')
    index('idx_futrend_day_inventory_scope_window_v1',OPERATIONS,'scope_sha256,until_ms,operation_id')
    table(PROGRESS, '''(operation_id TEXT NOT NULL REFERENCES futrend_day_inventory_operations_v1(operation_id),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0),
        phase TEXT NOT NULL,page_num INTEGER NOT NULL CHECK(typeof(page_num)='integer' AND page_num>0),
        body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=16384),
        PRIMARY KEY(operation_id,revision))''')
    table(OBSERVATIONS, '''(operation_id TEXT NOT NULL,ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal>0),
        phase TEXT NOT NULL,page_num INTEGER NOT NULL CHECK(typeof(page_num)='integer' AND page_num>0),
        native_uid_sha256 TEXT CHECK(native_uid_sha256 IS NULL OR length(native_uid_sha256)=64),
        observed_lower_ms INTEGER NOT NULL,observed_upper_ms INTEGER NOT NULL CHECK(observed_upper_ms>=observed_lower_ms),
        body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=1048576),
        PRIMARY KEY(operation_id,ordinal),UNIQUE(operation_id,phase,page_num),
        FOREIGN KEY(operation_id,ordinal) REFERENCES futrend_day_inventory_progress_v1(operation_id,revision))''')
    table(MEMBERS, '''(operation_id TEXT NOT NULL,phase TEXT NOT NULL,member_key TEXT NOT NULL CHECK(length(member_key)<=128),
        ordinal INTEGER NOT NULL,semantic_sha256 TEXT NOT NULL CHECK(length(semantic_sha256)=64),
        member_body BLOB NOT NULL CHECK(typeof(member_body)='blob' AND length(member_body)<=4096),
        PRIMARY KEY(operation_id,phase,member_key),
        FOREIGN KEY(operation_id,ordinal) REFERENCES futrend_day_inventory_observations_v1(operation_id,ordinal))''')
    table(COMPLETIONS, '''(operation_id TEXT PRIMARY KEY NOT NULL REFERENCES futrend_day_inventory_operations_v1(operation_id),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        native_uid_sha256 TEXT NOT NULL CHECK(length(native_uid_sha256)=64),
        final_revision INTEGER NOT NULL,source_available_upper_ms INTEGER NOT NULL,
        completion_sha256 TEXT NOT NULL CHECK(length(completion_sha256)=64),
        completion_body BLOB NOT NULL CHECK(typeof(completion_body)='blob' AND length(completion_body)<=16384),
        FOREIGN KEY(operation_id,final_revision) REFERENCES futrend_day_inventory_progress_v1(operation_id,revision))''')
    index('idx_futrend_day_inventory_complete_scope_v1',COMPLETIONS,'scope_sha256,source_available_upper_ms,operation_id')
    table(WITNESSES, '''(operation_id TEXT PRIMARY KEY NOT NULL REFERENCES futrend_day_inventory_completions_v1(operation_id),
        completion_sha256 TEXT NOT NULL CHECK(length(completion_sha256)=64),
        available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>0),
        body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=4096))''')
    table(ORDER_JOBS, '''(operation_id TEXT NOT NULL REFERENCES futrend_day_inventory_operations_v1(operation_id),
        job_number INTEGER NOT NULL CHECK(typeof(job_number)='integer' AND job_number>0),
        request_sha256 TEXT NOT NULL CHECK(length(request_sha256)=64),
        request_body BLOB NOT NULL CHECK(typeof(request_body)='blob' AND length(request_body)<=4096),
        PRIMARY KEY(operation_id,job_number),UNIQUE(operation_id,request_sha256))''')
    table(ORDER_SUBJECTS, '''(operation_id TEXT NOT NULL REFERENCES futrend_day_inventory_operations_v1(operation_id),
        subject_kind TEXT NOT NULL CHECK(subject_kind IN ('intent','claim')),
        subject_key TEXT NOT NULL CHECK(length(CAST(subject_key AS BLOB)) BETWEEN 1 AND 256),
        alias_kind TEXT NOT NULL CHECK(alias_kind IN ('primary','fallback','entry','unavailable')),
        job_number INTEGER,subject_sha256 TEXT NOT NULL CHECK(length(subject_sha256)=64),
        subject_body BLOB NOT NULL CHECK(typeof(subject_body)='blob' AND length(subject_body)<=131072),
        PRIMARY KEY(operation_id,subject_kind,subject_key,alias_kind),
        FOREIGN KEY(operation_id,job_number) REFERENCES futrend_day_inventory_order_jobs_v1(operation_id,job_number))''')
    keys = {OPERATIONS:('operation_id',),PROGRESS:('operation_id','revision'),
        OBSERVATIONS:('operation_id','ordinal'),MEMBERS:('operation_id','phase','member_key'),
        COMPLETIONS:('operation_id',),WITNESSES:('operation_id',),ORDER_JOBS:('operation_id','job_number'),
        ORDER_SUBJECTS:('operation_id','subject_kind','subject_key','alias_kind')}
    for owner in TABLES:
        for op in ('UPDATE','DELETE'):
            name=owner+'_no_'+op.lower()
            records.append(('trigger',name,owner,'CREATE TRIGGER '+name+' BEFORE '+op+' ON '+owner+
                " BEGIN SELECT RAISE(ABORT,'immutable original inventory observation'); END"))
        name=owner+'_no_replace';predicate=' AND '.join(key+'=NEW.'+key for key in keys[owner])
        records.append(('trigger',name,owner,'CREATE TRIGGER '+name+' BEFORE INSERT ON '+owner+
            ' WHEN EXISTS(SELECT 1 FROM '+owner+' WHERE '+predicate+
            ") BEGIN SELECT RAISE(ABORT,'original inventory replacement prohibited'); END"))
    name=PROGRESS+'_contiguous'
    records.append(('trigger',name,PROGRESS,'CREATE TRIGGER '+name+' BEFORE INSERT ON '+PROGRESS+
        ' WHEN NEW.revision>0 AND NOT EXISTS(SELECT 1 FROM '+PROGRESS+
        ' WHERE operation_id=NEW.operation_id AND revision=NEW.revision-1)'+
        " BEGIN SELECT RAISE(ABORT,'original inventory predecessor missing'); END"))
    name=ORDER_JOBS+'_contiguous'
    records.append(('trigger',name,ORDER_JOBS,'CREATE TRIGGER '+name+' BEFORE INSERT ON '+ORDER_JOBS+
        ' WHEN NEW.job_number>1 AND NOT EXISTS(SELECT 1 FROM '+ORDER_JOBS+
        ' WHERE operation_id=NEW.operation_id AND job_number=NEW.job_number-1)'+
        " BEGIN SELECT RAISE(ABORT,'actual local order subject predecessor missing'); END"))
    name=ORDER_JOBS+'_no_request_replace'
    records.append(('trigger',name,ORDER_JOBS,'CREATE TRIGGER '+name+' BEFORE INSERT ON '+ORDER_JOBS+
        ' WHEN EXISTS(SELECT 1 FROM '+ORDER_JOBS+' WHERE operation_id=NEW.operation_id AND request_sha256=NEW.request_sha256)'+
        " BEGIN SELECT RAISE(ABORT,'actual inventory order request replacement'); END"))
    return tuple(records)


def schema_statements_v1():
    return tuple(row[3] for row in schema_records_v1())


def verify_inventory_schema_db(conn):
    _constants()
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual SQLite inventory read snapshot required')
    records = schema_records_v1()
    # The joint DAY owner contributes only its exact verified dirty triggers.
    # Its verifier does not call this one. A partial extension never disappears
    # behind a prefix/name exemption; the complete actual tuples must match.
    if conn.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='futrend_day_source_epoch_v1'").fetchone():
        from core.futrend_cash_day_v4 import verify_day_coverage_schema_db,day_coverage_schema_records_v1
        verify_day_coverage_schema_db(conn)
        records+=tuple(row for row in day_coverage_schema_records_v1() if row[2] in TABLES)
    actual = conn.execute('SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE tbl_name IN ('+
        ','.join('?' for _ in TABLES)+') AND sql IS NOT NULL LIMIT ?',TABLES+(len(records)+1,)).fetchall()
    if tuple(sorted(tuple(row) for row in actual)) != tuple(sorted(records)):
        raise ValueError('actual complete inventory DDL differs')


def _pack(value, limit):
    from trading.futrend_cash_batch_plan import canonical
    raw=canonical(value,limit)
    return raw,hashlib.sha256(raw).hexdigest()


def _unpack(raw, digest_value, limit):
    if type(raw) is not bytes or not 0<len(raw)<=limit:
        raise ValueError('actual bounded inventory BLOB required')
    value=json.loads(raw)
    if _pack(value,limit)!=(raw,digest_value):raise ValueError('original inventory bytes/digest differ')
    return value


def validate_inventory_clock_data(pair):
    if (type(pair) not in (tuple,list) or len(pair)!=2
            or any(type(value) is not int for value in pair)
            or not 0<pair[0]<=pair[1]<2**63):
        raise ValueError('actual original inventory clock interval required')
    return tuple(pair)


def _note(primary,label,error):
    try:BaseException.add_note(primary,label+type(error).__name__)
    except BaseException:pass


def _retire_inventory_connection_db(conn,primary,holds):
    """The existing retirement contract, with only finite PRE-bound checks."""
    needed=('_retire_failed_native_publication_connection_db','_close_failed_connection_init')
    selected=[]
    for name in needed:
        matches=[row for row in holds if row[0].__name__=='core.database' and row[1]==name]
        if len(matches)!=1:raise ValueError('actual inventory retirement PRE missing')
        module,key,fn,code,namespace,defaults,kwargs,closure,proof,pin=matches[0]
        if (getattr(module,key,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                or defaults is not None or kwargs is not None or closure is not None
                or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None):
            raise ValueError('actual inventory retirement owner changed')
        selected.append(fn)
    return selected[0](conn,primary) is True


def _clean_read(conn, read, holds):
    """Existing rollback/retired-handle policy, preserving the real first error."""
    from core import database as db
    try:
        conn.execute('BEGIN');result=read();conn.commit();return result
    except BaseException as error:
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Inventory read rollback: ',failure)
            try:_retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:_note(error,'Inventory read retirement: ',cleanup)
        raise


def _cookies(conn):
    return (conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])


def _actor(host):
    from _thread import RLock
    native_state = host.state
    native_state_module = sys.modules.get('bot_utils.trade_state')
    native_state_class = (vars(native_state_module).get('TradeState')
        if type(native_state_module) is ModuleType else None)
    native_state_data = (object.__getattribute__(native_state, '__dict__')
        if type(native_state) is native_state_class else {})
    native_state_lock = native_state_data.get('_lock')
    native_state_barrier = native_state_data.get('_allocation_barrier_condition')
    if (type(native_state_lock) is not LockType or native_state_lock.locked()
            or type(native_state_barrier) is not threading.Condition
            or vars(native_state_barrier).get('_lock') is not native_state_lock):
        raise ValueError('inventory requires the original unlocked State Lock')
    registry_lock = native_state_data.get('_registry_lock')
    if type(registry_lock) is not RLock or registry_lock._is_owned():
        raise ValueError('inventory source work cannot hold State or Registry')
    from core import database as db
    from trading.futrend_cash_worker import _worker_wrapper
    from trading.native_training_qualification import _origin
    from core import futrend_cash_day_v4 as day_owner
    from core import futrend_entry_finance_seal_v1 as entry_owner
    # Original connection retirement follows the no-I/O-under-lock rejection.
    conn=db.get_connection()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual idle inventory worker connection required')
    native_constructor, native_constructor_proof = _origin('bot_utils.trade_state', 'TradeState.__init__')
    if (native_state_class.__init__ is not native_constructor
            or native_constructor.__globals__ is not vars(native_state_module)
            or not native_constructor_proof.matches(native_constructor)):
        raise ValueError('inventory original State constructor changed')
    wrapper=_worker_wrapper(host)
    owner,proof=_origin('core.futures_bot_reconcile','FuturesReconcileMixin._reconcile_loop')
    frame=sys._getframe(1)
    try:
        for _ in range(24):
            if frame is None:break
            actors=(advance_actual_day_inventory_db,day_owner.advance_actual_day_audit_db,
                entry_owner.advance_actual_entry_finance_seal_db)
            actor=next((item for item in actors if frame.f_code is item.__code__),None)
            if (actor is not None and frame.f_globals is actor.__globals__
                    and frame.f_locals.get('host') is host):
                actual=frame.f_back
                if (actual is not None and actual.f_code is owner.__code__ and actual.f_globals is owner.__globals__
                        and actual.f_locals.get('self') is host and proof.matches(owner)):
                    return conn,wrapper
                break
            frame=frame.f_back
    finally:del frame
    raise ValueError('actual original reconcile worker inventory caller required')


def _bindings():
    from trading.native_training_qualification import _origin
    from trading import allocation_domain_equivalence_v1 as domain
    from core import futrend_cash_publication_sql_v1 as publication
    module=sys.modules[__name__]
    witness=domain._direct_owner_witness(module)
    names=('_constants','schema_records_v1','schema_statements_v1','verify_inventory_schema_db','_pack','_unpack',
        'validate_inventory_clock_data','_note','_retire_inventory_connection_db','_clean_read','_cookies','_actor','_bindings','_identity','_class_identity','_post_sources',
        '_progress','_scope','_next_inventory_window_data','prepare_actual_inventory_cursor_db','read_prepared_inventory_cursor_data',
        '_advance_inventory_order_subjects_db','_advance_empty_inventory_order_phase_db',
        '_advance_progress_data','record_unavailable_inventory_order_db',
        'append_actual_inventory_observation_db','retain_actual_inventory_read_witness_db',
        'advance_actual_day_inventory_db')
    paths=[(__name__,name) for name in names]
    paths += [('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'),
        ('core.database','_strict_claim_extra_object'),
        ('core.futrend_cash_day_v4','_scope_data'),
        ('core.futrend_cash_day_v4','day_coverage_schema_records_v1'),
        ('core.futrend_cash_day_v4','verify_day_coverage_schema_db'),
        ('core.futrend_cash_day_v4','read_day_source_epoch_db'),
        ('core.futrend_cash_day_v4','_read_day_native_match_state_v2_db'),
        ('core.futrend_cash_day_v4','_read_day_native_input_match_v2_db'),
        ('core.futrend_cash_day_v4','_native_member_input_v2'),
        ('core.futrend_cash_day_v4','_actual_day_schema27_db'),
        ('trading.futrend_cash_batch_plan','canonical'),
        ('trading.futrend_cash_batch_plan','digest'),
        ('trading.futrend_cash_batch_plan','shape'),
        ('trading.futrend_cash_batch_plan','hash_text'),
        ('core.futrend_cash_publication_sql_v1','_verify_temporary_sql_profile_db'),
        ('core.futrend_cash_publication_sql_v1','_native_source_post_cleanup_clear'),
        ('core.futrend_cash_publication_sql_v1','_prepare_recovery_function_identity_data'),
        ('core.futrend_cash_publication_sql_v1','_same_recovery_small_value'),
        ('trading.allocation_domain_equivalence_v1','_direct_owner_witness'),
        ('core.clock','availability_time_interval_ms'),
        ('trading.futures_reduce_fill_ledger','runtime_scope'),
        ('trading.futrend_cash_worker','acquire_worker_client'),
        ('trading.futrend_cash_worker','require_current_worker_request'),
        ('trading.futrend_cash_worker','_worker_wrapper'),
        ('trading.futrend_day_inventory_source_v1','collect_actual_day_inventory_page')]
    prepare,prepare_proof=_origin('core.futrend_cash_publication_sql_v1','_prepare_recovery_function_identity_data')
    if prepare is not publication._prepare_recovery_function_identity_data or not prepare_proof.matches(prepare):
        raise ValueError('actual original flat source PRE required')
    holds=[]
    for mod,name in paths:
        fn,proof=_origin(mod,name);namespace=sys.modules[mod]
        if not proof.matches(fn):raise ValueError('actual original inventory PRE source differs')
        holds.append((namespace,name,fn,fn.__code__,fn.__globals__,fn.__defaults__,fn.__kwdefaults__,fn.__closure__,proof,prepare(fn)))
    classes=[item for item in witness[5] if item[0]=='_InventoryCursor']
    if len(classes)!=1:raise ValueError('original inventory cursor class absent')
    if not prepare_proof.matches(prepare):raise ValueError('actual original flat source PRE changed')
    _identity(tuple(holds),classes[0])
    return tuple(holds),witness,classes[0]


def _identity(holds,class_witness=None):
    for module,name,fn,code,namespace,defaults,kwdefaults,closure,proof,pin in holds:
        if (getattr(module,name,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                or fn.__defaults__ is not defaults or fn.__kwdefaults__ is not kwdefaults or fn.__closure__ is not closure
                or sys.modules.get(fn.__module__) is not module):
            raise ValueError('original inventory owner identity changed')
    same=next(row[2] for row in holds if row[1]=='_same_recovery_small_value')
    for module,name,fn,code,namespace,defaults,kwdefaults,closure,proof,pin in holds:
        positional,keyword,cells=pin[6:9]
        if defaults is not None and (len(defaults)!=len(positional)
                or any(not same(value,saved) for value,saved in zip(defaults,positional))):
            raise ValueError('actual inventory positional value changed')
        if kwdefaults is not None and (len(kwdefaults)!=len(keyword)
                or any(key not in kwdefaults or not same(kwdefaults[key],saved) for key,saved in keyword)):
            raise ValueError('actual inventory keyword keyset/value changed')
        if closure is not None and (len(closure)!=len(cells)
                or any(cell is not saved_cell or not same(cell.cell_contents,saved)
                    for cell,(saved_cell,saved) in zip(closure,cells))):
            raise ValueError('actual inventory closure value changed')
    if class_witness is not None:_class_identity(class_witness)


def _class_identity(pin):
    """Finite check of the previously whole-compiled actual cursor class."""
    name,cls,bases,keys,methods,slots,descriptors,metadata=pin
    if (name!='_InventoryCursor' or globals().get(name) is not cls or type(cls) is not type
            or cls.__bases__!=bases or bases!=(object,) or tuple(vars(cls))!=keys
            or type(vars(cls).get('__slots__')) is not tuple or vars(cls)['__slots__']!=slots
            or cls.__new__ is not object.__new__
            or (cls.__module__,cls.__name__,cls.__qualname__)!=metadata
            or any(vars(cls).get(slot) is not descriptor for slot,descriptor in descriptors)):
        raise ValueError('actual inventory cursor class identity changed')
    for key,item,fn,code,defaults,keywords in methods:
        if (vars(cls).get(key) is not item or item is not fn or fn.__code__ is not code
                or fn.__globals__ is not globals() or fn.__defaults__ is not None
                or fn.__kwdefaults__ is not None or fn.__closure__ is not None):
            raise ValueError('actual inventory cursor constructor/method changed')


def _post_sources(conn,holds,witness):
    """Only after confirmed cleanup: original complete source revalidation."""
    from core import futrend_cash_publication_sql_v1 as publication
    if not publication._native_source_post_cleanup_clear(conn):
        raise RuntimeError('inventory cleanup unconfirmed; source POST skipped')
    _identity(holds)
    for module,name,fn,code,namespace,defaults,kwdefaults,closure,proof,pin in holds:
        if not proof.matches(fn):raise ValueError('actual inventory loaded source changed')
    compiler=next(row[2] for row in holds if row[1]=='_direct_owner_witness')
    fresh=compiler(sys.modules[__name__])
    if fresh[0] is not witness[0] or fresh[1:3]!=witness[1:3]:
        raise ValueError('actual inventory complete source changed')
    classes=[item for item in witness[5] if item[0]=='_InventoryCursor']
    if len(classes)!=1:raise ValueError('actual inventory original cursor absent')
    _class_identity(classes[0])


def _progress(conn, operation):
    row=conn.execute('SELECT revision,phase,page_num,body_sha256,body FROM main.'+PROGRESS+
        ' WHERE operation_id=? ORDER BY revision DESC LIMIT 1',(operation,)).fetchone()
    return None if row is None else tuple(row)


def _scope(host):
    from trading.futures_reduce_fill_ledger import runtime_scope
    from core.futrend_cash_day_v4 import _scope_data
    scope=runtime_scope(host);scope_sha=_scope_data(scope)
    return scope,scope_sha


def _next_inventory_window_data(previous, completed, witness, now):
    """Actual observation scheduling, not a declaration of economic coverage.

    A baseline starts only at its real completed read-witness upper bound.
    Alternating forward and historical passes revisit old time intervals:
    adjacent windows alone cannot discover a late insertion into an old page.
    Every query remains inclusive, so adjoining intervals overlap at the edge.
    """
    now=validate_inventory_clock_data(now)
    if previous is None:
        return dict(since_ms=now[0],until_ms=now[0],window_role='baseline',
            baseline_operation_id=None,baseline_read_upper_ms=None,
            expected_uid_sha256=None,forward_until_ms=None,revisit_after_ms=None)
    if type(previous) is not dict or previous.get('kind')!='actual_day_inventory_window_v1':
        raise ValueError('actual preceding inventory window required')
    if completed is None:
        # Rejection does not advance either frontier, change UID, or manufacture
        # a replacement baseline. Repeat exactly the actual failed interval.
        return {key:previous[key] for key in ('since_ms','until_ms','window_role',
            'baseline_operation_id','baseline_read_upper_ms','expected_uid_sha256',
            'forward_until_ms','revisit_after_ms')}
    if (type(completed) is not dict or type(witness) is not dict
            or completed.get('kind')!='actual_repeated_account_inventory_window_v1'
            or witness.get('kind')!='existing_inventory_read_ack_v1'
            or completed['identity']['operation_id']!=witness['operation_id']
            or completed['source_available_upper_ms']>witness['available_by_ms']):
        raise ValueError('actual completed inventory/read witness pair required')
    uid=completed['native_uid_sha256']
    if previous['expected_uid_sha256'] is not None and previous['expected_uid_sha256']!=uid:
        raise ValueError('actual inventory epoch UID continuity differs')
    if previous['window_role']=='baseline':
        baseline=witness['operation_id'];start=witness['available_by_ms']
        frontier=start;revisit=start;role='forward'
    else:
        baseline=previous['baseline_operation_id'];start=previous['baseline_read_upper_ms']
        frontier=previous['forward_until_ms'];revisit=previous['revisit_after_ms']
        if previous['window_role']=='forward':
            frontier=previous['until_ms'];role='revisit'
        elif previous['window_role']=='revisit':
            revisit=previous['until_ms'];role='forward'
        else:raise ValueError('actual inventory window role differs')
    if (type(start) is not int or type(frontier) is not int or type(revisit) is not int
            or not 0<start<=frontier<=now[0] or not start<=revisit<=frontier):
        raise ValueError('actual inventory epoch/frontier or clock differs')
    if role=='revisit' and revisit>=frontier:revisit=start
    since=frontier if role=='forward' else revisit
    until=min(now[0] if role=='forward' else frontier,since+86399999)
    return dict(since_ms=since,until_ms=until,window_role=role,
        baseline_operation_id=baseline,baseline_read_upper_ms=start,
        expected_uid_sha256=uid,forward_until_ms=frontier,revisit_after_ms=revisit)


def _advance_inventory_order_subjects_db(host,conn,operation,progress,state,cookies,holds,class_witness,source_witness):
    """One bounded original local issuer page before the UID-bracketed reads.

    Issuer rows provide requested identifiers only. Their declared PID, filled
    amount, mode or zero-fill state is never promoted to exchange truth.
    """
    from core import database as db
    from core import futrend_cash_publication_sql_v1 as publication
    from core.futrend_cash_day_v4 import read_day_source_epoch_db
    from trading.futrend_cash_batch_plan import digest
    phase=state['phase'];cursor=state.get('subject_cursor')
    if phase not in ('jobs_intents','jobs_claims'):
        raise ValueError('actual local order subject phase required')
    intent_fields=('intent_id','bot_name','mode','symbol','client_order_id','fallback_client_order_id',
        'fallback_exchange_order_id','exchange_order_id','status','created_at','updated_at')
    def read():
        if phase=='jobs_intents':
            fields=','.join('CASE WHEN '+name+' IS NULL OR length(CAST('+name+' AS BLOB))<=256 THEN '+name+' END'
                for name in intent_fields)
            condition='' if cursor is None else ' WHERE intent_id>?'
            args=() if cursor is None else (cursor,)
            rows=tuple(tuple(row) for row in conn.execute('SELECT '+fields+' FROM main.order_intents'+condition+
                ' ORDER BY intent_id LIMIT 17',args).fetchall())
            if any(type(row[0]) is not str or row[1] is None or row[3] is None for row in rows):
                raise ValueError('actual bounded original intent identifiers required')
        else:
            condition='bot_name=?';args=('FUTREND',)
            if cursor is not None:condition+=' AND symbol>?';args+=(cursor,)
            rows=tuple(tuple(row) for row in conn.execute('SELECT symbol,position_type,'
                "CASE WHEN extra_json IS NULL OR length(CAST(extra_json AS BLOB))<=131072 THEN extra_json END,"
                'extra_json IS NOT NULL,opened_at FROM main.bot_open_positions WHERE '+condition+
                ' ORDER BY symbol LIMIT 17',args).fetchall())
            if any(type(row[0]) is not str or len(row[0].encode('utf8'))>256
                    or row[3] and row[2] is None for row in rows):
                raise ValueError('actual bounded original claim subject required')
        if _cookies(conn)!=cookies or _progress(conn,operation)!=progress:
            raise ValueError('actual local issuer cursor/schema changed')
        episodes={}
        if phase=='jobs_intents':
            for row in rows[:16]:
                episode=conn.execute('SELECT scope_sha256,scope_body,symbol,client_order_id,created_at '
                    'FROM main.futrend_episode_intents_v1 WHERE intent_id=?',(row[0],)).fetchone()
                episodes[row[0]]=None if episode is None else tuple(episode)
        return rows,episodes,read_day_source_epoch_db(conn)
    before,episodes,source_epoch=_clean_read(conn,read,holds);selected=before[:16]
    scope,scope_sha=_scope(host)
    # Use only the already qualified current worker's original warm markets.
    _,wrapper=_actor(host);market_map=wrapper.base.markets
    if type(market_map) is not dict:raise ValueError('actual warm order issuer market map required')
    staged=[];requests={};count=state.get('job_count',0);new_state=deepcopy(state)
    def native_symbol(symbol):
        if type(symbol) is not str:return None
        full=symbol if '/' in symbol else symbol+'/USDT:USDT'
        market=market_map.get(full)
        if (type(market) is not dict or market.get('symbol')!=full or market.get('swap') is not True
                or market.get('linear') is not True or market.get('inverse') is not False
                or market.get('quote')!='USDT' or market.get('settle')!='USDT'
                or type(market.get('id')) is not str):return None
        return market['id']
    def request(symbol,order,client):
        if type(order) is str and order.isascii() and order.isdigit() and not order.startswith('0') and len(order)<=20:
            return dict(role='exchange.request_day_inventory_order_id_v1',params=dict(order_id=order,maxRetriesOnFailure=0))
        native=native_symbol(symbol)
        if (native is not None and type(client) is str and 1<=len(client)<=32 and client.isascii()
                and all(character.isalnum() or character in '-_' for character in client)):
            return dict(role='exchange.request_day_inventory_order_client_v1',
                params=dict(symbol=native,external_oid=client,maxRetriesOnFailure=0))
        return None
    for row in selected:
        if phase=='jobs_intents':
            values=dict(zip(intent_fields,row));new_state['subject_cursor']=row[0]
            if values['bot_name']!='FUTREND' or values['mode']=='SIM':continue
            episode=episodes[row[0]];issuer_scope=None
            if episode is not None:
                issuer_scope=_unpack(episode[1],episode[0],4096)
                if (set(issuer_scope)!={'bot','mode','venue','account_scope'}
                        or tuple(issuer_scope[key] for key in ('bot','mode','venue'))!=('FUTREND','LIVE','mexc')
                        or episode[2:4]!=(values['symbol'],values['client_order_id'])
                        or episode[4]!=values['created_at']):
                    raise ValueError('actual original episode/intent provenance differs')
            subject=dict(schema=1,kind='actual_local_inventory_intent_subject_v1',values=values,
                actual_episode_scope=issuer_scope,actual_episode_sha256=None if episode is None else
                    digest(dict(intent_id=row[0],scope=issuer_scope,symbol=episode[2],client_order_id=episode[3],created_at=episode[4])),
                scope_projection_sha256=scope_sha,financial_authority=False)
            aliases=[('primary',values['exchange_order_id'],values['client_order_id'])]
            if values['fallback_exchange_order_id'] is not None or values['fallback_client_order_id'] is not None:
                aliases.append(('fallback',values['fallback_exchange_order_id'],values['fallback_client_order_id']))
            kind,key,symbol='intent',values['intent_id'],values['symbol']
        else:
            symbol,position_type,raw_extra,had_extra,opened_at=row;new_state['subject_cursor']=symbol
            extra=db._strict_claim_extra_object(raw_extra)
            identity=None if type(extra) is not dict else extra.get('entry_position_identity_v1')
            projection=None if type(extra) is not dict else {key:extra.get(key) for key in
                ('entry_id','entry_position_identity_v1','simulation','is_sim','futures_mode')}
            subject=dict(schema=1,kind='actual_local_inventory_claim_subject_v1',symbol=symbol,
                position_type=position_type,opened_at=opened_at,projection=projection,
                original_extra_sha256=None if raw_extra is None else hashlib.sha256(raw_extra.encode('utf8')).hexdigest(),
                scope_projection_sha256=scope_sha,financial_authority=False)
            aliases=[('entry',None if type(identity) is not dict else identity.get('order_id'),
                None if type(identity) is not dict else identity.get('client_order_id'))]
            kind,key='claim',symbol
        body,sha=_pack(subject,131072)
        for alias,order,client in aliases:
            # An immutable original episode names another credential scope:
            # retain its provenance, but do not send its IDs to this account.
            foreign=kind=='intent' and subject['actual_episode_scope'] is not None and subject['actual_episode_scope']!=scope
            query=None if foreign else request(symbol,order,client)
            query_key=None if query is None else digest(query)
            if query is not None:requests[query_key]=_pack(query,4096)[0]
            staged.append((kind,key,alias,query_key,sha,body))
    def read_jobs():
        return {key:conn.execute('SELECT job_number,request_body FROM main.'+ORDER_JOBS+
            ' WHERE operation_id=? AND request_sha256=?',(operation,key)).fetchone() for key in requests}
    existing=_clean_read(conn,read_jobs,holds);new_jobs=[];numbers={}
    for key,body in sorted(requests.items()):
        old=existing[key]
        if old is not None:
            if old[1]!=body:raise ValueError('actual native order request digest collision')
            numbers[key]=old[0]
        else:
            count+=1;numbers[key]=count;new_jobs.append((operation,count,key,body))
    new_state['job_count']=count
    new_state['local_subject_sha256']=digest(dict(previous=new_state.get('local_subject_sha256'),
        rows=[(kind,key,alias,sha) for kind,key,alias,query,sha,body in staged]))
    if len(before)<=16:
        new_state['phase']=PHASES[PHASES.index(phase)+1];new_state['subject_cursor']=None
    if 'native_match_v2' in new_state:
        local=[(digest([kind,key,alias]),dict(subject_kind=kind,subject_key=key,alias_kind=alias,
            subject=_unpack(body,subject_sha,131072)))
            for kind,key,alias,query,subject_sha,body in staged]
        _clean_read(conn,lambda:_inventory_match_inputs_v2_db(conn,scope_sha,new_state,'subjects',local),holds)
    raw,sha=_pack(new_state,16384);revision=progress[0]+1
    primary=None;cleanup_clear=True
    try:
        conn.execute('BEGIN IMMEDIATE');_identity(holds,class_witness)
        if (read_day_source_epoch_db(conn)!=source_epoch or _cookies(conn)!=cookies
                or _progress(conn,operation)!=progress):
            raise ValueError('actual local issuer epoch/progress preimage changed')
        _assert_inventory_match_revision_v2_db(conn,scope_sha,new_state)
        for row in new_jobs:conn.execute('INSERT INTO main.'+ORDER_JOBS+' VALUES(?,?,?,?)',row)
        for kind,key,alias,query,subject_sha,body in staged:
            conn.execute('INSERT INTO main.'+ORDER_SUBJECTS+' VALUES(?,?,?,?,?,?,?)',
                (operation,kind,key,alias,None if query is None else numbers[query],subject_sha,body))
        conn.execute('INSERT INTO main.'+PROGRESS+' VALUES(?,?,?,?,?,?)',
            (operation,revision,new_state['phase'],1,sha,raw))
        _identity(holds,class_witness);conn.commit()
        return dict(status='inventory_local_subjects_progressed',operation_id=operation,revision=revision,
            financial_authority=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Inventory issuer rollback: ',failure)
            try:cleanup_clear=_retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:cleanup_clear=False;_note(error,'Inventory issuer retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('inventory issuer cleanup unconfirmed; full source POST skipped')
            _post_sources(conn,holds,source_witness)
        except BaseException as failure:
            if primary is None:raise
            _note(primary,'Inventory issuer source POST: ',failure)


def _advance_empty_inventory_order_phase_db(conn,operation,progress,state,cookies,holds,class_witness,source_witness):
    """Complete a genuinely empty local request set; no exchange-empty claim."""
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.futrend_cash_batch_plan import digest
    phase=state['phase']
    if phase not in ('orders_first','orders_second') or state['job_count']!=0:
        raise ValueError('actual empty local order request phase required')
    new_state=deepcopy(state)
    new_state['streams'][phase]=dict(rows=0,hash=digest([]),metadata=dict(kind='actual_local_order_jobs_v1',total_jobs=0),
        unavailable_jobs=0)
    if phase=='orders_second' and new_state['streams'][phase]!=new_state['streams']['orders_first']:
        raise ValueError('actual empty repeated local order request set differs')
    new_state['phase']=PHASES[PHASES.index(phase)+1];new_state['page_num']=1
    raw,sha=_pack(new_state,16384);revision=progress[0]+1;primary=None;cleanup_clear=True
    try:
        conn.execute('BEGIN IMMEDIATE');_identity(holds,class_witness)
        if (_cookies(conn)!=cookies or _progress(conn,operation)!=progress
                or conn.execute('SELECT job_number FROM main.'+ORDER_JOBS+
                    ' WHERE operation_id=? ORDER BY job_number DESC LIMIT 1',(operation,)).fetchone() is not None):
            raise ValueError('actual empty local order request CAS changed')
        conn.execute('INSERT INTO main.'+PROGRESS+' VALUES(?,?,?,?,?,?)',
            (operation,revision,new_state['phase'],1,sha,raw))
        _identity(holds,class_witness);conn.commit()
        return dict(status='inventory_local_subjects_progressed',operation_id=operation,revision=revision,financial_authority=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Empty local inventory rollback: ',failure)
            try:cleanup_clear=_retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:cleanup_clear=False;_note(error,'Empty inventory retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('empty inventory cleanup unconfirmed; source POST skipped')
            _post_sources(conn,holds,source_witness)
        except BaseException as failure:
            if primary is None:raise
            _note(primary,'Empty inventory source POST: ',failure)


class _InventoryCursor:
    __slots__=('thread','host','connection','scope','identity','binding','role','params','progress',
        'state','cookies','holds','class_witness','source_witness')

    def __init__(self, values):
        caller=sys._getframe(1);owner=prepare_actual_inventory_cursor_db
        if caller.f_code is not owner.__code__ or caller.f_globals is not globals():
            raise ValueError('actual original SQL cursor preparation frame required')
        if type(values) is not dict or set(values)!=set(self.__slots__):
            raise ValueError('closed inventory cursor fields required')
        for key,value in values.items():object.__setattr__(self,key,value)

    def __setattr__(self,name,value):raise TypeError('immutable inventory cursor')


def prepare_actual_inventory_cursor_db(host):
    """Return one genuine durable next request, with no State/Writer lock held."""
    from core import futrend_cash_publication_sql_v1 as publication
    from core.clock import availability_time_interval_ms
    from trading.futrend_cash_worker import acquire_worker_client
    from trading.futrend_day_inventory_source_v1 import UID_ROLE,OPEN_ROLE,HISTORY_ROLE,FUNDING_ROLE
    from trading.futrend_cash_batch_plan import digest
    conn,wrapper=_actor(host);holds,witness,class_witness=_bindings();scope,scope_sha=_scope(host)
    temporary=publication._verify_temporary_sql_profile_db(conn)
    def read():
        verify_inventory_schema_db(conn)
        row=conn.execute('SELECT operation_id,since_ms,until_ms,body_sha256,body,sequence FROM main.'+OPERATIONS+
            ' WHERE scope_sha256=? ORDER BY sequence DESC LIMIT 1',(scope_sha,)).fetchone()
        progress=None if row is None else _progress(conn,row[0])
        return None if row is None else tuple(row),progress,_cookies(conn)
    row,progress,cookies=_clean_read(conn,read,holds)
    if cookies[1]!=temporary:raise ValueError('actual inventory temporary schema changed')
    prior_body=None if row is None else _unpack(row[4],row[3],4096)
    if row is not None and (prior_body['scope']!=scope or prior_body['sequence']!=row[5]
            or prior_body['since_ms']!=row[1] or prior_body['until_ms']!=row[2]):
        raise ValueError('actual previous inventory operation projection differs')
    completed=read_witness=None
    if progress is not None and progress[1]=='complete':
        # A crash after observation COMMIT must not lose the completion's later
        # read witness. This is a fresh genuine read, never an old ACK rebuild.
        if not retain_actual_inventory_read_witness_db(host,row[0]):
            raise ValueError('actual completed inventory readback unavailable')
        def read_completed():
            completion=conn.execute('SELECT completion_sha256,completion_body FROM main.'+COMPLETIONS+
                ' WHERE operation_id=?',(row[0],)).fetchone()
            observed=conn.execute('SELECT completion_sha256,body_sha256,body FROM main.'+WITNESSES+
                ' WHERE operation_id=?',(row[0],)).fetchone()
            if completion is None or observed is None or observed[0]!=completion[0] or _cookies(conn)!=cookies:
                raise ValueError('actual inventory completion/readback CAS changed')
            return tuple(completion),tuple(observed)
        completion,observed=_clean_read(conn,read_completed,holds)
        completed=_unpack(completion[1],completion[0],16384)
        read_witness=_unpack(observed[2],observed[1],4096)
        if read_witness['completion_sha256']!=completion[0]:
            raise ValueError('actual inventory witness projection differs')
    now=validate_inventory_clock_data(availability_time_interval_ms())
    if row is None or progress[1] in ('complete','rejected'):
        retry=row is not None and progress[1]=='rejected'
        schedule=_next_inventory_window_data(prior_body,completed,read_witness,now)
        since,until=schedule['since_ms'],schedule['until_ms']
        previous=None if row is None else row[0]
        sequence=1 if row is None else row[5]+1
        body=dict(schema=1,kind='actual_day_inventory_window_v1',scope=scope,sequence=sequence,
            **schedule,created_clock=list(now),previous_operation_id=previous,
            retry_of_operation_id=previous if retry else None,
            start_flatness_verified=False,historical_retention_verified=False,server_snapshot_atomicity_verified=False)
        raw,sha=_pack(body,4096);operation=digest(dict(window_sha256=sha,previous_operation_id=previous))
        state=dict(schema=1,phase='jobs_intents',page_num=1,uid=schedule['expected_uid_sha256'],available_upper_ms=0,
            streams={},first_operation_id=schedule['baseline_operation_id'] or operation,
            job_count=0,subject_cursor=None,local_subject_sha256=None)
        match=_clean_read(conn,lambda:_inventory_match_start_v2_db(conn,scope_sha,since,until),holds)
        if match is not None:state['native_match_v2']=match
        state_raw,state_sha=_pack(state,16384)
        primary=None
        try:
            conn.execute('BEGIN IMMEDIATE');_identity(holds)
            if _cookies(conn)!=cookies:raise ValueError('actual inventory creation schema changed')
            current=conn.execute('SELECT operation_id FROM main.'+OPERATIONS+
                ' WHERE scope_sha256=? ORDER BY sequence DESC LIMIT 1',(scope_sha,)).fetchone()
            if (None if current is None else current[0])!=previous:
                raise ValueError('actual inventory operation head changed')
            conn.execute('INSERT INTO main.'+OPERATIONS+' VALUES(?,?,?,?,?,?,?,?,?,?)',
                (operation,scope_sha,sequence,since,until,now[0],now[1],previous,sha,raw))
            conn.execute('INSERT INTO main.'+PROGRESS+' VALUES(?,?,?,?,?,?)',(operation,0,'jobs_intents',1,state_sha,state_raw))
            _identity(holds);conn.commit()
        except BaseException as error:
            primary=error
            try:
                if conn.in_transaction:conn.rollback()
            except BaseException as failure:
                _note(error,'Inventory creation rollback: ',failure)
                from core import database as db
                try:_retire_inventory_connection_db(conn,error,holds)
                except BaseException as cleanup:_note(error,'Inventory creation retirement: ',cleanup)
            raise
        row=(operation,since,until,sha,raw,sequence);progress=(0,'jobs_intents',1,state_sha,state_raw)
    else:
        operation=row[0];body=_unpack(row[4],row[3],4096)
        if body['scope']!=scope or body['since_ms']!=row[1] or body['until_ms']!=row[2]:
            raise ValueError('actual inventory durable window differs')
    state=_unpack(progress[4],progress[3],16384)
    if state['phase']!=progress[1] or state['page_num']!=progress[2]:raise ValueError('actual inventory progress differs')
    phase=state['phase']
    if phase.startswith('jobs_'):
        return _advance_inventory_order_subjects_db(host,conn,operation,progress,state,cookies,holds,class_witness,witness)
    if phase.startswith('orders_'):
        if state['job_count']==0:
            return _advance_empty_inventory_order_phase_db(conn,operation,progress,state,cookies,holds,class_witness,witness)
        def read_job():
            return conn.execute('SELECT request_sha256,request_body FROM main.'+ORDER_JOBS+
                ' WHERE operation_id=? AND job_number=?',(operation,state['page_num'])).fetchone()
        job=_clean_read(conn,read_job,holds)
        if job is None:raise ValueError('actual contiguous order inventory job missing')
        request_data=_unpack(job[1],job[0],4096)
        if set(request_data)!={'role','params'}:raise ValueError('actual closed order job shape required')
        role,params=request_data['role'],request_data['params']
    else:
        role=UID_ROLE if phase.startswith('uid_') else OPEN_ROLE if phase.startswith('open_') else HISTORY_ROLE if phase.startswith('history_') else FUNDING_ROLE
        params={'maxRetriesOnFailure':0}
        if role in (HISTORY_ROLE,FUNDING_ROLE):params.update(page_num=state['page_num'],page_size=100)
        if role==FUNDING_ROLE:params.update(start_time=row[1],end_time=row[2])
    markets=wrapper.base.markets
    if type(markets) is not dict:raise ValueError('original loaded worker market inventory absent')
    symbols=sorted(key for key,value in markets.items() if type(key) is str and type(value) is dict
        and value.get('symbol')==key and value.get('swap') is True and value.get('linear') is True
        and value.get('inverse') is False and value.get('quote')=='USDT' and value.get('settle')=='USDT')
    if not symbols:raise ValueError('actual existing warm original swap market unavailable')
    binding=acquire_worker_client(host,symbols[0])
    identity=dict(schema=1,kind='actual_day_inventory_window_v1',operation_id=operation,
        scope_sha256=scope_sha,since_ms=row[1],until_ms=row[2])
    _identity(holds,class_witness)
    _post_sources(conn,holds,witness)
    return _InventoryCursor(dict(thread=threading.current_thread(),host=host,connection=conn,scope=scope,
        identity=identity,binding=binding,role=role,params=params,progress=progress,state=state,
        cookies=cookies,holds=holds,class_witness=class_witness,source_witness=witness))


def read_prepared_inventory_cursor_data(cursor,host):
    from trading.native_training_qualification import _origin
    from trading import futrend_day_inventory_source_v1 as source
    fn,proof=_origin('trading.futrend_day_inventory_source_v1','collect_actual_day_inventory_page')
    frame=sys._getframe(1)
    if (frame.f_code is not fn.__code__ or frame.f_globals is not fn.__globals__
            or source.collect_actual_day_inventory_page is not fn or not proof.matches(fn)
            or type(cursor) is not _InventoryCursor or cursor.host is not host
            or cursor.thread is not threading.current_thread() or cursor.connection.in_transaction):
        raise ValueError('actual original inventory collector/cursor required')
    _identity(cursor.holds,cursor.class_witness)
    return dict(scope=cursor.scope,identity=cursor.identity,binding=cursor.binding,role=cursor.role,params=cursor.params)


def _advance_progress_data(cursor,data,clock_after):
    from trading.futrend_cash_batch_plan import digest
    state=deepcopy(cursor.state);phase=state['phase'];members=[]
    state['available_upper_ms']=max(state['available_upper_ms'],clock_after[1])
    def reject(reason):
        state['phase']='rejected';state['page_num']=1;state['conflict_reason']=reason
        return state,[]
    if phase.startswith('uid_'):
        if (data.get('kind')!='original_mexc_uid_wire_observation_v2'
                or data['credential_scope_sha256']!=cursor.scope['account_scope']):
            raise ValueError('genuine account UID observation required')
        uid=data['native_account_uid_sha256']
        if state['uid'] is not None and state['uid']!=uid:return reject('uid_changed')
        state['uid']=uid;complete=True
    elif phase.startswith('orders_'):
        unavailable=data.get('kind')=='actual_inventory_order_unavailable_v1'
        if not unavailable and (data.get('kind')!='actual_account_inventory_wire_page_v1'
                or data['role']!=cursor.role or len(data['rows'])!=1):
            raise ValueError('actual one-order inventory response required')
        stream=state['streams'].setdefault(phase,dict(rows=0,hash=digest([]),
            metadata=dict(kind='actual_local_order_jobs_v1',total_jobs=state['job_count']),unavailable_jobs=0))
        if unavailable:
            stream['unavailable_jobs']+=1
            semantics=dict(unavailable_job=state['page_num'],error_class=data['error_class'])
        else:
            row=data['rows'][0]
            if row.get('kind') not in ('native_order_inventory_row_v1','native_order_inventory_unresolved_v1'):
                raise ValueError('actual native order inventory member kind differs')
            if row['kind']=='native_order_inventory_unresolved_v1' and (
                    set(row)!={'kind','order_id','native_symbol','native_position_id','external_client_order_id',
                        'state','created_ms','updated_ms','native_row_sha256','semantic_sha256'}
                    or type(row['state']) is not int or row['state'] not in (1,5)):
                raise ValueError('actual unresolved native order observation differs')
            raw,sha=_pack(row,4096);members=[(row['order_id'],row['semantic_sha256'],raw)]
            stream['rows']+=1;semantics=[(row['order_id'],row['semantic_sha256'])]
        stream['hash']=digest(dict(previous=stream['hash'],job=state['page_num'],observed=semantics))
        complete=state['page_num']==state['job_count']
        if not 1<=state['page_num']<=state['job_count']:
            raise ValueError('actual local order request ordinal differs')
        if complete and phase=='orders_second' and stream!=state['streams']['orders_first']:
            return reject('repeated_native_orders_changed')
    else:
        if data.get('kind')!='actual_account_inventory_wire_page_v1' or data['role']!=cursor.role:
            raise ValueError('actual account inventory page differs')
        stream=state['streams'].setdefault(phase,dict(rows=0,hash=digest([]),metadata=None))
        meta=data['metadata']
        fixed={key:value for key,value in meta.items() if key not in ('current_page','observed_terminal')}
        if stream['metadata'] is not None and stream['metadata']!=fixed:
            return reject('page_count_changed')
        stream['metadata']=fixed
        for row in data['rows']:
            key=row['event_id'] if phase.startswith('funding_') else row['position_id']
            raw,sha=_pack(row,4096);members.append((key,row['semantic_sha256'],raw))
        semantics=[(key,sha) for key,sha,raw in members]
        if phase.startswith('open_'):semantics.sort()
        stream['hash']=digest(dict(previous=stream['hash'],page=semantics));stream['rows']+=len(members)
        if meta['kind']=='native_array_short_page_v1':
            if (not phase.startswith('history_') or type(meta.get('observed_terminal')) is not bool
                    or meta['total_count'] is not None or meta['total_pages'] is not None):
                raise ValueError('actual explicit history array protocol differs')
            complete=meta['observed_terminal']
        else:
            complete=meta['kind']=='documented_unpaged_open_array_v1' or meta['current_page']>=max(1,meta['total_pages'])
        if complete and meta['total_count'] is not None and stream['rows']!=meta['total_count']:
            return reject('observed_count_differs')
        if complete and phase.endswith('_second'):
            first=state['streams'][phase.replace('_second','_first')]
            if stream!=first:return reject('repeated_inventory_changed')
    if complete:
        state['phase']=PHASES[PHASES.index(phase)+1];state['page_num']=1
    else:state['page_num']+=1
    return state,members


def append_actual_inventory_observation_db(cursor,witness,wire_data,*,clock_before,clock_after):
    """The genuine successful leaf appends one immutable observation, not cash."""
    from trading import funding_wire_cash_source_v1 as wire
    from trading import futrend_day_inventory_source_v1 as source
    from core import database as db
    from core import futrend_cash_publication_sql_v1 as publication
    before,after=validate_inventory_clock_data(clock_before),validate_inventory_clock_data(clock_after)
    if after[0]<before[0] or after[1]<before[1]:raise ValueError('actual inventory observation clock regressed')
    if type(cursor) is not _InventoryCursor or cursor.thread is not threading.current_thread():
        raise ValueError('original inventory preparing worker required')
    frame=sys._getframe(1);collector=source.collect_actual_day_inventory_page
    children=[code for code in collector.__code__.co_consts if type(code) is type(collector.__code__) and code.co_name=='leaf']
    if (len(children)!=1 or frame.f_code is not children[0] or frame.f_globals is not vars(source)
            or frame.f_locals.get('cursor') is not cursor or frame.f_locals.get('wire_data') is not wire_data
            or type(witness) is not wire._ActualWirePage or witness.source_leaf_frame is not frame
            or witness.host is not cursor.host or witness.binding is not cursor.binding or witness.role!=cursor.role
            or witness.source_collector_frame.f_code is not collector.__code__
            or witness.source_collector_frame.f_globals is not vars(source)):
        raise ValueError('actual successful inventory wire/source leaf required')
    raw,sha=_pack(wire_data,MAX_BODY)
    if raw!=witness.payload:raise ValueError('actual inventory wire observation changed')
    state,members=_advance_progress_data(cursor,wire_data,after)
    revision=cursor.progress[0]+1;phase=cursor.state['phase'];operation=cursor.identity['operation_id']
    conn=cursor.connection
    if conn.in_transaction:raise ValueError('actual inventory observation PRE requires idle connection')
    def existing_members():
        return [(key,conn.execute('SELECT semantic_sha256 FROM main.'+MEMBERS+
            ' WHERE operation_id=? AND phase=? AND member_key=?',(operation,phase,key)).fetchone())
            for key,semantic,body in members]
    existing=dict(_clean_read(conn,existing_members,cursor.holds)) if members else {}
    duplicate=any(existing[key] is not None and
        (not phase.startswith('orders_') or existing[key][0]!=semantic) for key,semantic,body in members)
    if duplicate:
        state['phase']='rejected';state['page_num']=1;state['conflict_reason']='native_identity_repeated_across_pages'
        members=[]
    # Distinct real issuer aliases can query the same native order. Each RPC
    # stays in OBSERVATIONS; the native membership is unique and byte-semantic.
    retained_members=[item for item in members if existing[item[0]] is not None]
    members=[item for item in members if existing[item[0]] is None]
    if 'native_match_v2' in state:
        rows=[(key,_unpack(body,hashlib.sha256(body).hexdigest(),4096)) for key,semantic,body in members]
        _clean_read(conn,lambda:_inventory_match_inputs_v2_db(conn,cursor.identity['scope_sha256'],state,phase,rows),cursor.holds)
    state_raw,state_sha=_pack(state,16384)
    order_job=None
    if phase.startswith('orders_'):
        request_raw,request_sha=_pack(dict(role=cursor.role,params=cursor.params),4096)
        order_job=(request_sha,request_raw)
    complete=None
    if state['phase']=='complete':
        complete=dict(schema=1,kind='actual_repeated_account_inventory_window_v1',scope=cursor.scope,
            identity=cursor.identity,native_uid_sha256=state['uid'],final_revision=revision,
            streams=state['streams'],source_available_upper_ms=state['available_upper_ms'],
            local_subject_sha256=state['local_subject_sha256'],order_job_count=state['job_count'],
            server_snapshot_atomicity_verified=False,historical_retention_verified=False,
            start_flatness_verified=False,bot_allocation_verified=False)
        if 'native_match_v2' in state:complete['native_match_v2']=state['native_match_v2']
        complete=_pack(complete,16384)
    primary=None;cleanup_clear=True
    if conn.in_transaction:raise ValueError('inventory source writer requires original idle connection')
    try:
        conn.execute('BEGIN IMMEDIATE');_identity(cursor.holds,cursor.class_witness)
        actual=_progress(conn,operation)
        _assert_inventory_match_revision_v2_db(conn,cursor.identity['scope_sha256'],state)
        if _cookies(conn)!=cursor.cookies or actual!=cursor.progress:
            raise ValueError('actual inventory progress/schema CAS changed')
        if order_job is not None:
            actual_job=conn.execute('SELECT request_sha256,request_body FROM main.'+ORDER_JOBS+
                ' WHERE operation_id=? AND job_number=?',(operation,cursor.state['page_num'])).fetchone()
            if actual_job is None or tuple(actual_job)!=order_job:
                raise ValueError('actual native order issuer job CAS changed')
        for key,semantic,body in retained_members:
            actual_member=conn.execute('SELECT semantic_sha256 FROM main.'+MEMBERS+
                ' WHERE operation_id=? AND phase=? AND member_key=?',(operation,phase,key)).fetchone()
            if actual_member is None or tuple(actual_member)!=(semantic,):
                raise ValueError('actual repeated order identity semantic changed')
        for key,semantic,body in members:
            if conn.execute('SELECT 1 FROM main.'+MEMBERS+' WHERE operation_id=? AND phase=? AND member_key=?',
                    (operation,phase,key)).fetchone() is not None:
                raise ValueError('native inventory identity repeats across pages')
        conn.execute('INSERT INTO main.'+PROGRESS+' VALUES(?,?,?,?,?,?)',
            (operation,revision,state['phase'],state['page_num'],state_sha,state_raw))
        conn.execute('INSERT INTO main.'+OBSERVATIONS+' VALUES(?,?,?,?,?,?,?,?,?)',
            (operation,revision,phase,cursor.state['page_num'],wire_data.get('native_account_uid_sha256',state['uid']),before[0],after[1],sha,raw))
        for key,semantic,body in members:
            conn.execute('INSERT INTO main.'+MEMBERS+' VALUES(?,?,?,?,?,?)',(operation,phase,key,revision,semantic,body))
        if complete is not None:
            conn.execute('INSERT INTO main.'+COMPLETIONS+' VALUES(?,?,?,?,?,?,?)',
                (operation,cursor.identity['scope_sha256'],state['uid'],revision,state['available_upper_ms'],complete[1],complete[0]))
        _identity(cursor.holds,cursor.class_witness)
        if _cookies(conn)!=cursor.cookies:raise ValueError('actual inventory writer schema changed')
        conn.commit()
        return dict(status='inventory_window_observed' if complete is not None else
            'inventory_window_rejected' if state['phase']=='rejected' else 'inventory_page_observed',
            operation_id=operation,revision=revision,financial_authority=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Inventory observation rollback: ',failure)
            try:cleanup_clear=_retire_inventory_connection_db(conn,error,cursor.holds)
            except BaseException as cleanup:cleanup_clear=False;_note(error,'Inventory observation retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('inventory cleanup unconfirmed; source POST skipped')
            _identity(cursor.holds,cursor.class_witness)
            _post_sources(conn,cursor.holds,cursor.source_witness)
        except BaseException as failure:
            if primary is None:raise
            _note(primary,'Inventory observation cleanup: ',failure)


def record_unavailable_inventory_order_db(cursor,*,error_type):
    """Persist an original SDK order-request exception as unavailable DATA.

    No network attempt, native payload, zero fill, absence, ReadACK or
    successful query is inferred. The leaf restored its wire/profile state.
    """
    from core.clock import availability_time_interval_ms
    from core import futrend_cash_publication_sql_v1 as publication
    from trading import futrend_day_inventory_source_v1 as source
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futrend_cash_worker import require_current_worker_request
    if (type(cursor) is not _InventoryCursor or cursor.thread is not threading.current_thread()
            or cursor.role not in (source.ORDER_ID_ROLE,source.ORDER_CLIENT_ROLE)
            or cursor.state['phase'] not in ('orders_first','orders_second')):
        raise ValueError('actual prepared native order request required')
    frame=sys._getframe(1);collector=source.collect_actual_day_inventory_page
    try:
        leaves=[code for code in collector.__code__.co_consts
            if type(code) is type(collector.__code__) and code.co_name=='leaf']
        primary=frame.f_locals.get('primary')
        if (len(leaves)!=1 or frame.f_code is not leaves[0] or frame.f_globals is not vars(source)
                or frame.f_locals.get('cursor') is not cursor or not isinstance(primary,Exception)
                or frame.f_locals.get('request_error') is not primary
                or frame.f_locals.get('rpc_started') is not True
                or frame.f_locals.get('wire_observation_ready') is not False
                or frame.f_locals.get('cleanup_confirmed') is not True
                or type(error_type) is not str or error_type!=type(primary).__name__
                or not error_type.isascii() or not error_type.isidentifier() or len(error_type)>128):
            raise ValueError('actual failed order RPC after confirmed original cleanup required')
        before=validate_inventory_clock_data(frame.f_locals.get('before'))
    finally:
        del frame
    conn=cursor.connection
    if conn.in_transaction:raise ValueError('unavailable order observation requires idle original connection')
    _identity(cursor.holds,cursor.class_witness)
    _post_sources(conn,cursor.holds,cursor.source_witness)
    require_current_worker_request(cursor.host,cursor.binding)
    if runtime_scope(cursor.host)!=cursor.scope:raise ValueError('actual failed order source scope changed')
    after=validate_inventory_clock_data(availability_time_interval_ms())
    if after[0]<before[0] or after[1]<before[1]:raise ValueError('actual failed order observation clock regressed')
    data=dict(schema=1,kind='actual_inventory_order_unavailable_v1',role=cursor.role,error_class=error_type,
        financial_authority=False,native_response_verified=False)
    raw,sha=_pack(data,4096);state,members=_advance_progress_data(cursor,data,after)
    if members:raise ValueError('unavailable native order cannot create membership')
    state_raw,state_sha=_pack(state,16384)
    request_raw,request_sha=_pack(dict(role=cursor.role,params=cursor.params),4096)
    operation=cursor.identity['operation_id'];revision=cursor.progress[0]+1
    write_primary=None;cleanup_clear=True
    try:
        conn.execute('BEGIN IMMEDIATE');_identity(cursor.holds,cursor.class_witness)
        job=conn.execute('SELECT request_sha256,request_body FROM main.'+ORDER_JOBS+
            ' WHERE operation_id=? AND job_number=?',(operation,cursor.state['page_num'])).fetchone()
        if (_cookies(conn)!=cursor.cookies or _progress(conn,operation)!=cursor.progress
                or job is None or tuple(job)!=(request_sha,request_raw)):
            raise ValueError('actual failed order job/progress CAS changed')
        conn.execute('INSERT INTO main.'+PROGRESS+' VALUES(?,?,?,?,?,?)',
            (operation,revision,state['phase'],state['page_num'],state_sha,state_raw))
        conn.execute('INSERT INTO main.'+OBSERVATIONS+' VALUES(?,?,?,?,?,?,?,?,?)',
            (operation,revision,cursor.state['phase'],cursor.state['page_num'],state['uid'],before[0],after[1],sha,raw))
        _identity(cursor.holds,cursor.class_witness);conn.commit()
        return dict(status='inventory_window_rejected' if state['phase']=='rejected' else 'inventory_order_unavailable',
            operation_id=operation,revision=revision,financial_authority=False)
    except BaseException as error:
        write_primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Unavailable order rollback: ',failure)
            try:cleanup_clear=_retire_inventory_connection_db(conn,error,cursor.holds)
            except BaseException as cleanup:cleanup_clear=False;_note(error,'Unavailable order retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('unavailable order cleanup unconfirmed; source POST skipped')
            _post_sources(conn,cursor.holds,cursor.source_witness)
        except BaseException as failure:
            if write_primary is None:raise
            _note(write_primary,'Unavailable order source POST: ',failure)


def retain_actual_inventory_read_witness_db(host,operation):
    """Only a new real readback produces availability; never reconstruct ACK."""
    from core.clock import availability_time_interval_ms
    from core import futrend_cash_publication_sql_v1 as publication
    from core import database as db
    conn,wrapper=_actor(host);holds,witness,cls=_bindings();scope,scope_sha=_scope(host)
    temporary=publication._verify_temporary_sql_profile_db(conn)
    before=validate_inventory_clock_data(availability_time_interval_ms())
    def read():
        verify_inventory_schema_db(conn)
        row=conn.execute('SELECT scope_sha256,native_uid_sha256,final_revision,source_available_upper_ms,'
            'completion_sha256,completion_body FROM main.'+COMPLETIONS+' WHERE operation_id=?',(operation,)).fetchone()
        return None if row is None else tuple(row),_cookies(conn)
    row,cookies=_clean_read(conn,read,holds)
    if row is None:return False
    body=_unpack(row[5],row[4],16384)
    if row[0]!=scope_sha or body['scope']!=scope or body['identity']['operation_id']!=operation:
        raise ValueError('actual inventory retained read scope differs')
    after=validate_inventory_clock_data(availability_time_interval_ms())
    if after[0]<before[0] or after[1]<before[1]:raise ValueError('actual inventory readback clock regressed')
    available=max(row[3],after[1])
    retained=dict(schema=1,kind='existing_inventory_read_ack_v1',operation_id=operation,
        completion_sha256=row[4],clock_before=list(before),clock_after=list(after),available_by_ms=available,
        original_commit_ack_verified=False)
    raw,sha=_pack(retained,4096)
    primary=None;cleanup_clear=True
    try:
        conn.execute('BEGIN IMMEDIATE');_identity(holds)
        if cookies!=_cookies(conn) or cookies[1]!=temporary:raise ValueError('actual inventory witness schema changed')
        current=conn.execute('SELECT completion_sha256,source_available_upper_ms FROM main.'+COMPLETIONS+
            ' WHERE operation_id=?',(operation,)).fetchone()
        if current is None or tuple(current)!=(row[4],row[3]):raise ValueError('actual immutable inventory read changed')
        old=conn.execute('SELECT completion_sha256 FROM main.'+WITNESSES+' WHERE operation_id=?',(operation,)).fetchone()
        if old is None:conn.execute('INSERT INTO main.'+WITNESSES+' VALUES(?,?,?,?,?)',(operation,row[4],available,sha,raw))
        elif old[0]!=row[4]:raise ValueError('actual inventory witness completion differs')
        _identity(holds);conn.commit();return True
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            _note(error,'Inventory witness rollback: ',failure)
            try:cleanup_clear=_retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:cleanup_clear=False;_note(error,'Inventory witness retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear:raise RuntimeError('inventory witness cleanup unconfirmed; source POST skipped')
            _post_sources(conn,holds,witness)
        except BaseException as failure:
            if primary is None:raise
            _note(primary,'Inventory witness cleanup: ',failure)


def advance_actual_day_inventory_db(host):
    """One bounded page of durable account DATA, on the existing genuine worker."""
    from trading.futrend_day_inventory_source_v1 import collect_actual_day_inventory_page
    from core import futrend_cash_publication_sql_v1 as publication
    cursor=prepare_actual_inventory_cursor_db(host)
    if type(cursor) is dict:
        if cursor.get('status')!='inventory_local_subjects_progressed' or cursor.get('financial_authority') is not False:
            raise ValueError('actual original local inventory progress result differs')
        return cursor
    primary=None
    try:
        result=collect_actual_day_inventory_page(host,cursor=cursor)
        if result is None:return dict(status='inventory_budget_pending',financial_authority=False)
        if result['status']=='inventory_window_observed':
            retain_actual_inventory_read_witness_db(host,result['operation_id'])
        return result
    except BaseException as error:
        primary=error
        raise
    finally:
        # Cursor holds no frame, connection ownership, State or SQL reservation.
        # Original worker finally remains the sole lifecycle/clone owner.
        try:
            if not publication._native_source_post_cleanup_clear(cursor.connection):
                raise RuntimeError('inventory turn cleanup unconfirmed; source POST skipped')
            _identity(cursor.holds,cursor.class_witness)
        except BaseException as failure:
            if primary is None:raise
            _note(primary,'Inventory turn cleanup: ',failure)


def read_actual_inventory_window_db(conn,*,runtime_scope,operation_id,as_of_ms):
    """Read a real completed observation window, without a financial grant.

    The caller owns this short Read-TX. Missing or later read witnesses remain
    unavailable. A baseline's authenticated empty OPEN array is evidence of
    that observation only; it is never a fabricated historical clean day.
    """
    from core.futrend_cash_day_v4 import _scope_data
    from trading.futrend_cash_batch_plan import hash_text
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual caller inventory read snapshot required')
    scope_sha=_scope_data(runtime_scope);hash_text(operation_id)
    if type(as_of_ms) is not int or not 0<as_of_ms<2**63:
        raise ValueError('explicit actual inventory availability cutoff required')
    verify_inventory_schema_db(conn)
    row=conn.execute('SELECT scope_sha256,sequence,since_ms,until_ms,body_sha256,body FROM main.'+OPERATIONS+
        ' WHERE operation_id=?',(operation_id,)).fetchone()
    if row is None:return None
    body=_unpack(row[5],row[4],4096)
    if (row[0]!=scope_sha or body['scope']!=runtime_scope or body['sequence']!=row[1]
            or body['since_ms']!=row[2] or body['until_ms']!=row[3]):
        raise ValueError('actual inventory operation projection differs')
    completed=conn.execute('SELECT scope_sha256,native_uid_sha256,final_revision,source_available_upper_ms,'
        'completion_sha256,completion_body FROM main.'+COMPLETIONS+' WHERE operation_id=?',(operation_id,)).fetchone()
    if completed is None:return None
    completion=_unpack(completed[5],completed[4],16384)
    if (completed[0]!=scope_sha or completion['scope']!=runtime_scope
            or completion['identity']!=dict(schema=1,kind='actual_day_inventory_window_v1',
                operation_id=operation_id,scope_sha256=scope_sha,since_ms=row[2],until_ms=row[3])
            or completion['native_uid_sha256']!=completed[1] or completion['final_revision']!=completed[2]
            or completion['source_available_upper_ms']!=completed[3]):
        raise ValueError('actual complete inventory projection differs')
    final=_progress(conn,operation_id)
    if final is None or final[0]!=completed[2] or final[1]!='complete':
        raise ValueError('actual inventory final progress differs')
    progress=_unpack(final[4],final[3],16384)
    if (progress['streams']!=completion['streams'] or progress['uid']!=completed[1]
            or progress['available_upper_ms']!=completed[3]):
        raise ValueError('actual inventory complete cursor differs')
    observed=conn.execute('SELECT completion_sha256,available_by_ms,body_sha256,body FROM main.'+WITNESSES+
        ' WHERE operation_id=?',(operation_id,)).fetchone()
    if observed is None or observed[1]>as_of_ms:return None
    witness=_unpack(observed[3],observed[2],4096)
    if (observed[0]!=completed[4] or witness.get('schema')!=1
            or witness.get('kind')!='existing_inventory_read_ack_v1'
            or witness['operation_id']!=operation_id or witness['completion_sha256']!=completed[4]
            or witness['available_by_ms']!=observed[1] or witness['original_commit_ack_verified'] is not False):
        raise ValueError('actual inventory read witness projection differs')
    before=validate_inventory_clock_data(witness['clock_before'])
    after=validate_inventory_clock_data(witness['clock_after'])
    if after[0]<before[0] or after[1]<before[1] or observed[1]!=max(completed[3],after[1]):
        raise ValueError('actual inventory read witness clock differs')
    if (completion['local_subject_sha256']!=progress['local_subject_sha256']
            or completion['order_job_count']!=progress['job_count']):
        raise ValueError('actual local issuer inventory completion differs')
    for stem in ('open','history','funding','orders'):
        if progress['streams'][stem+'_first']!=progress['streams'][stem+'_second']:
            raise ValueError('actual completed repeated inventory differs')
    return dict(schema=1,kind='retained_actual_inventory_window_v1',operation=body,
        operation_id=operation_id,completion=completion,available_by_ms=observed[1],
        source_refs=[row[4],completed[4],observed[2]],financial_authority=False,
        server_snapshot_atomicity_verified=False,historical_retention_verified=False)


def read_actual_inventory_member_page_db(conn,*,operation_id,phase,after_member_key=None,limit=128):
    """Bounded PK-keyset DATA; every examined native identity advances cursor."""
    from trading.futrend_cash_batch_plan import hash_text,digest
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual caller inventory member snapshot required')
    hash_text(operation_id)
    if (phase not in ('open_first','open_second','history_first','history_second','funding_first','funding_second',
            'orders_first','orders_second')
            or type(limit) is not int or not 1<=limit<=128
            or after_member_key is not None and (type(after_member_key) is not str
                or not 1<=len(after_member_key)<=128)):
        raise ValueError('closed bounded actual inventory member cursor required')
    predicate='operation_id=? AND phase=?'
    params=(operation_id,phase)
    if after_member_key is not None:predicate+=' AND member_key>?';params+=(after_member_key,)
    sizes=conn.execute('SELECT member_key,typeof(member_body),length(member_body) FROM main.'+MEMBERS+
        ' WHERE '+predicate+' ORDER BY member_key LIMIT ?',params+(limit+1,)).fetchall()
    if any(row[1]!='blob' or not 0<row[2]<=4096 for row in sizes):
        raise ValueError('actual inventory member exceeds original byte limit')
    rows=conn.execute('SELECT member_key,ordinal,semantic_sha256,member_body FROM main.'+MEMBERS+
        ' WHERE '+predicate+' ORDER BY member_key LIMIT ?',params+(limit+1,)).fetchall()
    if [row[0] for row in sizes]!=[row[0] for row in rows]:
        raise ValueError('actual inventory member read snapshot differs')
    result=[]
    for key,ordinal,semantic,raw in rows[:limit]:
        value=json.loads(raw)
        if (type(value) is not dict or _pack(value,4096)[0]!=raw
                or value.get('semantic_sha256')!=semantic
                or digest({k:v for k,v in value.items() if k not in ('native_row_sha256','semantic_sha256')})!=semantic
                or value.get('event_id' if phase.startswith('funding_') else
                    'order_id' if phase.startswith('orders_') else 'position_id')!=key):
            raise ValueError('actual immutable native inventory member differs')
        result.append(dict(member_key=key,observation_ordinal=ordinal,member=value))
    return dict(rows=result,next_member_key=after_member_key if not result else result[-1]['member_key'],
        has_more=len(rows)>limit,financial_authority=False)


def read_actual_inventory_order_job_db(conn,*,operation_id,job_number):
    """One genuine local query and both original observations; no ACK grant."""
    from trading.futrend_cash_batch_plan import hash_text,digest
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual order inventory read snapshot required')
    hash_text(operation_id)
    if type(job_number) is not int or job_number<1:raise ValueError('actual inventory job ordinal required')
    row=conn.execute('SELECT request_sha256,'
        "CASE WHEN typeof(request_body)='blob' AND length(request_body)<=4096 THEN request_body END FROM main."+ORDER_JOBS+
        ' WHERE operation_id=? AND job_number=?',(operation_id,job_number)).fetchone()
    if row is None:return None
    request=_unpack(row[1],row[0],4096)
    if set(request)!={'role','params'} or request['role'] not in (
            'exchange.request_day_inventory_order_id_v1','exchange.request_day_inventory_order_client_v1'):
        raise ValueError('actual original closed order request differs')
    observed=[];reasons=[];refs=[row[0]]
    for phase in ('orders_first','orders_second'):
        size=conn.execute('SELECT typeof(body),length(body) FROM main.'+OBSERVATIONS+
            ' WHERE operation_id=? AND phase=? AND page_num=?',(operation_id,phase,job_number)).fetchone()
        if size is None:return dict(status='actual_order_job_observation_pending',financial_authority=False)
        if size[0]!='blob' or not 0<size[1]<=MAX_BODY:
            raise ValueError('actual original order observation exceeds bound')
        observation=conn.execute('SELECT ordinal,body_sha256,body FROM main.'+OBSERVATIONS+
            ' WHERE operation_id=? AND phase=? AND page_num=?',(operation_id,phase,job_number)).fetchone()
        body=_unpack(observation[2],observation[1],MAX_BODY);refs.append(observation[1])
        if body.get('role')!=request['role']:raise ValueError('actual order job observed role differs')
        if body.get('kind')=='actual_inventory_order_unavailable_v1':
            if (set(body)!={'schema','kind','role','error_class','financial_authority','native_response_verified'}
                    or body['schema']!=1 or body['financial_authority'] is not False
                    or body['native_response_verified'] is not False):
                raise ValueError('actual unavailable order DATA differs')
            observed.append(None);reasons.append('actual_native_order_unavailable');continue
        if (body.get('kind')!='actual_account_inventory_wire_page_v1'
                or body.get('request_sha256')!=digest(request['params'])
                or type(body.get('rows')) is not list or len(body['rows'])!=1):
            raise ValueError('actual native one-order response differs')
        native=body['rows'][0]
        if (native.get('kind') not in ('native_order_inventory_row_v1','native_order_inventory_unresolved_v1')
                or digest({key:value for key,value in native.items()
                    if key not in ('native_row_sha256','semantic_sha256')})!=native.get('semantic_sha256')):
            raise ValueError('actual retained native order semantic differs')
        if native['kind']=='native_order_inventory_unresolved_v1':
            if (set(native)!={'kind','order_id','native_symbol','native_position_id','external_client_order_id',
                    'state','created_ms','updated_ms','native_row_sha256','semantic_sha256'}
                    or type(native['state']) is not int or native['state'] not in (1,5)):
                raise ValueError('actual retained unresolved native order differs')
            reasons.append('actual_native_order_state_unresolved')
        member=conn.execute('SELECT semantic_sha256 FROM main.'+MEMBERS+
            ' WHERE operation_id=? AND phase=? AND member_key=?',(operation_id,phase,native['order_id'])).fetchone()
        if member is None or member[0]!=native['semantic_sha256']:
            raise ValueError('actual native order membership differs')
        if request['role']=='exchange.request_day_inventory_order_id_v1':
            if request['params']['order_id']!=native['order_id']:
                raise ValueError('actual requested native order ID differs')
        elif (request['params']['symbol']!=native['native_symbol']
                or request['params']['external_oid']!=native['external_client_order_id']):
            raise ValueError('actual requested original client order differs')
        observed.append(native)
    if observed[0] is not None and observed[1] is not None:
        if observed[0]['semantic_sha256']!=observed[1]['semantic_sha256']:
            reasons.append('actual_native_order_changed_between_passes')
    return dict(schema=1,kind='actual_local_order_inventory_readback_v1',operation_id=operation_id,
        job_number=job_number,request=request,native_order=(observed[1]
            if not reasons or set(reasons)=={'actual_native_order_state_unresolved'} else None),
        pending_reasons=sorted(set(reasons)),source_refs=refs,financial_authority=False,
        native_uid_verified=False,original_commit_ack_verified=False)


def read_actual_inventory_subject_page_db(conn,*,operation_id,after_subject=None,limit=128):
    """Every real local subject/alias is visited, including unqueryable debt."""
    from trading.futrend_cash_batch_plan import hash_text
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual inventory subject read snapshot required')
    hash_text(operation_id)
    if (type(limit) is not int or not 1<=limit<=128 or after_subject is not None
            and (type(after_subject) is not tuple or len(after_subject)!=3
                or any(type(value) is not str or len(value.encode('utf8'))>256 for value in after_subject))):
        raise ValueError('actual bounded local issuer keyset required')
    predicate='operation_id=?';params=(operation_id,)
    if after_subject is not None:
        predicate+=' AND (subject_kind,subject_key,alias_kind)>(?,?,?)';params+=after_subject
    sizes=conn.execute('SELECT subject_kind,subject_key,alias_kind,typeof(subject_body),length(subject_body) '
        'FROM main.'+ORDER_SUBJECTS+' WHERE '+predicate+
        ' ORDER BY subject_kind,subject_key,alias_kind LIMIT ?',params+(limit+1,)).fetchall()
    if any(row[3]!='blob' or not 0<row[4]<=131072 for row in sizes):
        raise ValueError('actual local issuer body exceeds bound')
    rows=conn.execute('SELECT subject_kind,subject_key,alias_kind,job_number,subject_sha256,subject_body '
        'FROM main.'+ORDER_SUBJECTS+' WHERE '+predicate+
        ' ORDER BY subject_kind,subject_key,alias_kind LIMIT ?',params+(limit+1,)).fetchall()
    if [tuple(row[:3]) for row in sizes]!=[tuple(row[:3]) for row in rows]:
        raise ValueError('actual local issuer snapshot differs')
    result=[]
    for kind,key,alias,job,sha,raw in rows[:limit]:
        subject=_unpack(raw,sha,131072)
        if subject.get('financial_authority') is not False:
            raise ValueError('actual local issuer is DATA only')
        result.append(dict(subject_kind=kind,subject_key=key,alias_kind=alias,job_number=job,
            source_sha256=sha,subject=subject))
    next_key=after_subject if not result else tuple(result[-1][key]
        for key in ('subject_kind','subject_key','alias_kind'))
    return dict(rows=result,next_subject=next_key,has_more=len(rows)>limit,financial_authority=False)


def _inventory_match_start_v2_db(conn,scope_sha,since,until):
    from core import futrend_cash_day_v4 as day
    if not day._actual_day_schema27_db(conn):return None
    current=day._read_day_native_match_state_v2_db(conn,scope_sha)
    return dict(schema=2,kind='original_inventory_native_input_match_v2',scope_sha256=scope_sha,
        input_revision=current['revision'],input_generation=current['generation'],source_profile=current['profile'],
        since_ms=since,until_ms=until,funding_expected={},
        expected_counts=current['counts'],counts={name:0 for name in current['counts']},
        matches={name:0 for name in current['counts']},valid=current['available'],financial_authority=False)


def _inventory_match_inputs_v2_db(conn,scope_sha,state,phase,items):
    """Called only inside original local-page/wire-leaf preparation."""
    from core import futrend_cash_day_v4 as day
    frame=sys._getframe(1)
    try:
        read_frame=frame.f_back
        parent=None if read_frame is None else read_frame.f_back
        expected=(_advance_inventory_order_subjects_db,append_actual_inventory_observation_db)
        if (read_frame is None or read_frame.f_code is not _clean_read.__code__
                or read_frame.f_globals is not globals() or parent is None
                or not any(parent.f_code is fn.__code__ and parent.f_globals is fn.__globals__ for fn in expected)
                or frame.f_code not in parent.f_code.co_consts or frame.f_globals is not globals()
                or parent.f_locals.get('conn') is not conn):
            raise ValueError('original native/local ingestion source caller required')
    finally:del frame
    proof=state['native_match_v2'];current=day._read_day_native_match_state_v2_db(conn,scope_sha)
    if (proof['input_revision']!=current['revision'] or proof['source_profile']!=current['profile']
            or proof['input_generation']!=current['generation']
            or proof['expected_counts']!=current['counts'] or not current['available']):proof['valid']=False
    if phase not in proof['counts']:raise ValueError('original native match phase differs')
    for key,item in items:
        proof['counts'][phase]+=1
        if day._read_day_native_input_match_v2_db(conn,scope_sha,phase,key,item,state.get('uid')):proof['matches'][phase]+=1
    if phase.startswith('funding_'):
        _inventory_expected_funding_page_v2_db(conn,proof,phase,state.get('uid'))
    return None


def _assert_inventory_match_revision_v2_db(conn,scope_sha,state):
    from core import futrend_cash_day_v4 as day
    if 'native_match_v2' not in state:return
    proof=state['native_match_v2'];current=day._read_day_native_match_state_v2_db(conn,scope_sha)
    if (proof['valid'] and (not current['available'] or proof['input_revision']!=current['revision']
            or proof['input_generation']!=current['generation']
            or proof['source_profile']!=current['profile'] or proof['expected_counts']!=current['counts'])):
        raise ValueError('actual native input-map final CAS changed')


def read_actual_inventory_match_v2_db(conn,*,runtime_scope,operation_id,as_of_ms):
    """Actual completed/read-witnessed source plus local set-equality DATA."""
    from core import futrend_cash_day_v4 as day
    if not day._actual_day_schema27_db(conn):return None
    window=read_actual_inventory_window_db(conn,runtime_scope=runtime_scope,
        operation_id=operation_id,as_of_ms=as_of_ms)
    if window is None:return None
    proof=window['completion'].get('native_match_v2')
    if proof is None:return None
    final=_progress(conn,operation_id);state=_unpack(final[4],final[3],16384)
    fields={'schema','kind','scope_sha256','input_revision','input_generation','source_profile','expected_counts',
        'since_ms','until_ms','funding_expected',
        'counts','matches','valid','financial_authority'}
    if (type(proof) is not dict or set(proof)!=fields or type(proof['schema']) is not int or proof['schema']!=2
            or proof['kind']!='original_inventory_native_input_match_v2'
            or proof['financial_authority'] is not False or type(proof['valid']) is not bool
            or proof!=state.get('native_match_v2')):
        raise ValueError('actual original inventory match DATA differs')
    from trading.futrend_cash_batch_plan import hash_text,digest
    if (proof['scope_sha256']!=digest(runtime_scope)
            or proof['since_ms']!=window['operation']['since_ms']
            or proof['until_ms']!=window['operation']['until_ms']):
        raise ValueError('actual match/window subject differs')
    phases_all=('subjects','history_first','history_second','open_first','open_second',
        'funding_first','funding_second','orders_first','orders_second')
    for name in ('expected_counts','counts','matches'):
        values=proof[name]
        if (type(values) is not dict or set(values)!=set(phases_all)
                or any(type(value) is not int or value<0 for value in values.values())):
            raise ValueError('actual closed native match counts required')
    if proof['valid']:
        hash_text(proof['input_generation']);hash_text(proof['source_profile'])
        if type(proof['input_revision']) is not int or proof['input_revision']<0:
            raise ValueError('actual native input revision required')
    if type(proof['funding_expected']) is not dict or set(proof['funding_expected'])-{'funding_first','funding_second'}:
        raise ValueError('actual funding expected phase profile differs')
    for phase,item in proof['funding_expected'].items():
        if (type(item) is not dict or set(item)!={'binding','cursor','count','complete','root'}
                or type(item['count']) is not int or item['count']<0 or type(item['complete']) is not bool):
            raise ValueError('actual funding expected cursor differs')
        hash_text(item['root'])
        binding=dict(schema=2,kind='original_funding_window_expected_inputs_v2',scope_sha256=proof['scope_sha256'],
            native_uid_sha256=window['completion']['native_uid_sha256'],input_revision=proof['input_revision'],
            input_generation=proof['input_generation'],source_profile=proof['source_profile'],
            since_ms=proof['since_ms'],until_ms=proof['until_ms'])
        if item['binding']!=binding:raise ValueError('actual funding expected input binding differs')
        cursor=item['cursor']
        if cursor is not None:
            if (type(cursor) is not list or len(cursor)!=2 or type(cursor[0]) is not int
                    or not proof['since_ms']<=cursor[0]<=proof['until_ms'] or type(cursor[1]) is not str
                    or not 0<len(cursor[1].encode('utf8'))<=256):
                raise ValueError('actual funding expected PK cursor required')
    current=day._read_day_native_match_state_v2_db(conn,proof['scope_sha256'])
    phases=tuple(name for name in proof['counts'] if not name.startswith('funding_'))
    equal=(proof['valid'] and current['available'] and proof['input_revision']==current['revision']
        and proof['input_generation']==current['generation']
        and proof['source_profile']==current['profile'] and proof['expected_counts']==current['counts']
        and all(proof['counts'][name]==proof['matches'][name]==proof['expected_counts'][name] for name in phases)
        and all(name in proof['funding_expected'] and proof['funding_expected'][name]['complete'] is True
            and proof['funding_expected'][name]['count']==proof['counts'][name]==proof['matches'][name]
            for name in ('funding_first','funding_second')))
    return dict(schema=2,kind='actual_original_inventory_match_read_v2',window=window,
        input_revision=proof['input_revision'],matched=bool(equal),financial_authority=False)


def _inventory_expected_funding_page_v2_db(conn,proof,phase,uid):
    """100 expected PKs per REAL native funding page; no completion scan/COUNT."""
    from trading.futrend_cash_batch_plan import digest,hash_text
    from core import futrend_cash_day_v4 as day
    hash_text(uid);day._integer(proof['since_ms']);day._integer(proof['until_ms'])
    if proof['until_ms']<proof['since_ms']:raise ValueError('actual funding query interval regressed')
    binding=dict(schema=2,kind='original_funding_window_expected_inputs_v2',scope_sha256=proof['scope_sha256'],
        native_uid_sha256=uid,input_revision=proof['input_revision'],input_generation=proof['input_generation'],
        source_profile=proof['source_profile'],since_ms=proof['since_ms'],until_ms=proof['until_ms'])
    state=proof['funding_expected'].setdefault(phase,dict(binding=binding,cursor=None,count=0,
        complete=False,root=digest(binding)))
    if state['binding']!=binding:raise ValueError('actual funding expected input binding changed')
    if state['complete']:return
    if proof['input_generation'] is None:
        proof['valid']=False;return
    predicate=('scope_sha256=? AND fact_kind=? AND native_input_generation=? AND native_uid_sha256=? '
        'AND native_economic_time_ms>=? AND native_economic_time_ms<=?')
    params=(proof['scope_sha256'],'event',proof['input_generation'],uid,proof['since_ms'],proof['until_ms'])
    if state['cursor'] is not None:
        predicate+=' AND (native_economic_time_ms,fact_key)>(?,?)';params+=tuple(state['cursor'])
    rows=conn.execute('SELECT native_economic_time_ms,fact_key,native_semantic_sha256 FROM main.'+day.DAY_AUDIT_FACTS+
        ' INDEXED BY idx_futrend_day_native_event_time_v2 WHERE '+predicate+
        ' ORDER BY native_economic_time_ms,fact_key LIMIT 101',params).fetchall()
    selected=[]
    for stamp,key,semantic in rows[:100]:
        day._integer(stamp);hash_text(semantic)
        if type(key) is not str or not 0<len(key.encode('utf8'))<=256:
            raise ValueError('actual native funding expected PK differs')
        selected.append((stamp,key,semantic))
    state['root']=digest(dict(previous=state['root'],actual_input_rows=selected))
    state['count']+=len(selected)
    if selected:state['cursor']=list(selected[-1][:2])
    state['complete']=len(rows)<=100
