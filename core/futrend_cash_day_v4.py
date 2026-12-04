"""Economic DAY facts; pure preparation grants no source, cash or ACK authority.

The publication owner inserts these rows in its genuine original transaction.
Native cash is an account event, not an automatic allocation to the observing
bot. Complete scope inventory and qualified R1 allocation are separate owners.
"""
from datetime import datetime, timedelta, timezone
from fractions import Fraction
import hashlib
import math
import os
import sys
import threading

NATIVE_DAY = 'futrend_cash_publication_native_days_v4'
PRICE_DAY = 'futrend_cash_publication_price_days_v4'
DAY_EPOCH = 'futrend_day_source_epoch_v1'
DAY_CASH_EVENT_INDEX = 'idx_futrend_day_uid_event_cash_v1'
DAY_CASH_ADMISSION_INDEX = 'idx_futrend_day_cash_admission_v1'
DAY_SNAPSHOTS = 'futrend_day_coverage_snapshots_v1'
DAY_SNAPSHOT_WITNESSES = 'futrend_day_snapshot_read_witnesses_v1'
DAY_CHANGES = 'futrend_day_source_changes_v1'
DAY_AUDIT_STATE = 'futrend_day_audit_state_v1'
DAY_AUDIT_FACTS = 'futrend_day_audit_facts_v1'
DAY_AUDIT_WORK = 'futrend_day_audit_work_v1'
DAY_AUDIT_TOTALS = 'futrend_day_audit_totals_v1'
PUBLICATIONS = 'futrend_cash_publications_v4'
MEMBERS = 'futrend_cash_publication_members_v4'
TRADES = 'futrend_cash_publication_trade_bindings_v4'
NATIVE_COLUMNS = ('cash_record_id', 'publication_sha256', 'native_index', 'entry_id',
    'scope_sha256', 'position_id', 'economic_day', 'exact_num', 'exact_den',
    'sql_operand_hex', 'remainder_num', 'remainder_den', 'projection_body')
PRICE_COLUMNS = ('trade_id', 'entry_id', 'scope_sha256', 'position_id',
    'economic_day', 'actual_B_hex', 'projection_body')


class DayDataUnavailable(ValueError):
    """A missing/unsupported fact is not a zero contribution."""


class _DayCalendarPreparation:
    """Turn-local immutable DATA; no global registration, DB or ACK handle."""
    __slots__ = ('thread', 'requested', 'date_function', 'date_code',
                 'bounds_function', 'bounds_code', 'calendar_body', 'projection_body',
                 'turn_frame', 'turn_owner', 'turn_function', 'turn_code', 'turn_namespace')

    def __init__(self, requested, date_function, bounds_function, calendar_body,
                 turn_frame, turn_owner, turn_function, projection_body=None):
        object.__setattr__(self, 'thread', threading.current_thread())
        object.__setattr__(self, 'requested', requested)
        object.__setattr__(self, 'date_function', date_function)
        object.__setattr__(self, 'date_code', date_function.__code__)
        object.__setattr__(self, 'bounds_function', bounds_function)
        object.__setattr__(self, 'bounds_code', bounds_function.__code__)
        object.__setattr__(self, 'calendar_body', calendar_body)
        object.__setattr__(self, 'projection_body', projection_body)
        object.__setattr__(self, 'turn_frame', turn_frame)
        object.__setattr__(self, 'turn_owner', turn_owner)
        object.__setattr__(self, 'turn_function', turn_function)
        object.__setattr__(self, 'turn_code', turn_function.__code__)
        object.__setattr__(self, 'turn_namespace', turn_function.__globals__)

    def __setattr__(self, name, value):
        raise AttributeError('prepared DAY calendar is immutable')

    def __deepcopy__(self, memo):
        return self


def _matches_calendar_origin(prepared):
    from core import database
    from core import futrend_cash_publication_sql_v1 as publication
    matches = (type(prepared) is _DayCalendarPreparation
        and prepared.turn_frame is not None
        and prepared.thread is threading.current_thread()
        and os.environ.get('BOT_TIMEZONE', 'UTC') == prepared.requested
        and database.utc_to_local_date_str is prepared.date_function
        and prepared.date_function.__code__ is prepared.date_code
        and database.local_day_utc_bounds is prepared.bounds_function
        and prepared.bounds_function.__code__ is prepared.bounds_code
        and getattr(publication, prepared.turn_function.__name__, None) is prepared.turn_function
        and prepared.turn_function.__code__ is prepared.turn_code
        and prepared.turn_function.__globals__ is prepared.turn_namespace
        and prepared.turn_frame.f_code is prepared.turn_code
        and prepared.turn_frame.f_globals is prepared.turn_namespace
        and prepared.turn_frame.f_locals.get('day_turn_owner') is prepared.turn_owner)
    if not matches:
        return False
    current = sys._getframe(1)
    try:
        for _ in range(32):
            if current is prepared.turn_frame:
                return True
            if current is None:
                return False
            current = current.f_back
        return False
    finally:
        del current


def release_prepared_day_calendar(prepared):
    """Original controller finally releases ephemeral frame/context references."""
    if type(prepared) is not _DayCalendarPreparation:
        raise ValueError('actual prepared DAY calendar required')
    if prepared.thread is not threading.current_thread():
        raise ValueError('actual preparing DAY thread must release its token')
    object.__setattr__(prepared, 'turn_frame', None)
    object.__setattr__(prepared, 'turn_owner', None)
    object.__setattr__(prepared, 'projection_body', None)


def matches_prepared_day_calendar(prepared, projection_body):
    """Constant precommit check; no clock, timezone resolution, config or FS IO.

    This is only a liveness check of previously prepared calendar DATA. The
    original writer still owes every actual source/Claim/UID/receipt check.
    """
    return (_matches_calendar_origin(prepared) and type(projection_body) is bytes
            and prepared.projection_body is projection_body)


def _bind_projection_calendar(prepared, projection_body):
    if not _matches_calendar_origin(prepared):
        raise DayDataUnavailable('actual calendar changed before row preparation')
    return _DayCalendarPreparation(prepared.requested, prepared.date_function,
        prepared.bounds_function, prepared.calendar_body, prepared.turn_frame,
        prepared.turn_owner, prepared.turn_function, projection_body)


def _actual_day_turn(role, owner):
    from core import futrend_cash_publication_sql_v1 as publication
    from trading.native_training_qualification import _origin
    if role not in ('advance_actual_native_publication_db', 'commit_native_cash_trade_db'):
        raise ValueError('closed original economic DAY controller required')
    function, proof = _origin('core.futrend_cash_publication_sql_v1', role)
    if getattr(publication, role, None) is not function or not proof.matches(function):
        raise ValueError('actual original economic DAY controller changed')
    frame = sys._getframe(1)
    for _ in range(32):
        if frame is None:
            break
        if (frame.f_code is function.__code__ and frame.f_globals is function.__globals__
                and frame.f_locals.get('day_turn_owner') is owner and owner is not None):
            return frame, function
        frame = frame.f_back
    raise DayDataUnavailable('actual active original DAY turn owner missing')


def schema_statements_v4():
    """Additive actual SQL23 objects, without a second migration/version owner."""
    statements = [
        'CREATE TABLE '+NATIVE_DAY+''' (
            cash_record_id INTEGER PRIMARY KEY REFERENCES futrend_native_settlement_cash_v2(record_id)
                CHECK(typeof(cash_record_id)='integer' AND cash_record_id>0),
            publication_sha256 TEXT NOT NULL REFERENCES '''+PUBLICATIONS+'''(publication_sha256)
                CHECK(length(publication_sha256)=64),
            native_index INTEGER NOT NULL CHECK(typeof(native_index)='integer' AND native_index>=0),
            entry_id TEXT NOT NULL,scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
            position_id TEXT NOT NULL,economic_day TEXT NOT NULL CHECK(length(economic_day)=10),
            exact_num TEXT NOT NULL CHECK(length(exact_num)<=1024),
            exact_den TEXT NOT NULL CHECK(length(exact_den)<=1024),
            sql_operand_hex TEXT NOT NULL CHECK(length(sql_operand_hex)<=64),
            remainder_num TEXT NOT NULL CHECK(length(remainder_num)<=1024),
            remainder_den TEXT NOT NULL CHECK(length(remainder_den)<=1024),
            projection_body BLOB NOT NULL CHECK(typeof(projection_body)='blob' AND length(projection_body)<=16384),
            FOREIGN KEY(publication_sha256,native_index) REFERENCES '''+MEMBERS+'''(publication_sha256,native_index))''',
        'CREATE TABLE '+PRICE_DAY+''' (
            trade_id INTEGER PRIMARY KEY REFERENCES '''+TRADES+'''(trade_id)
                CHECK(typeof(trade_id)='integer' AND trade_id>0),
            entry_id TEXT NOT NULL,scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
            position_id TEXT NOT NULL,economic_day TEXT NOT NULL CHECK(length(economic_day)=10),
            actual_B_hex TEXT NOT NULL CHECK(length(actual_B_hex)<=64),
            projection_body BLOB NOT NULL CHECK(typeof(projection_body)='blob' AND length(projection_body)<=16384))''',
        'CREATE INDEX idx_futrend_cash_native_scope_day_v4 ON '+NATIVE_DAY+
            '(scope_sha256,economic_day,cash_record_id)',
        'CREATE INDEX idx_futrend_cash_price_scope_day_v4 ON '+PRICE_DAY+
            '(scope_sha256,economic_day,trade_id)',
    ]
    for table, key in ((NATIVE_DAY, 'cash_record_id'), (PRICE_DAY, 'trade_id')):
        for operation in ('UPDATE', 'DELETE'):
            statements.append('CREATE TRIGGER '+table+'_no_'+operation.lower()+' BEFORE '+operation+' ON '+table+
                " BEGIN SELECT RAISE(ABORT,'immutable economic DAY fact'); END")
        # An explicit INSERT fence is needed even when recursive_triggers is
        # OFF: SQLite REPLACE need not fire the deleted row's DELETE trigger.
        statements.append('CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' WHERE '+key+'=NEW.'+key+
            ") BEGIN SELECT RAISE(ABORT,'economic DAY replacement prohibited'); END")
    return tuple(statements)


def _scope_data(scope):
    from trading.futrend_cash_batch_plan import digest, hash_text, shape
    shape(scope, ('bot', 'mode', 'venue', 'account_scope'))
    if scope['bot'] != 'FUTREND' or scope['mode'] != 'LIVE' or scope['venue'] != 'mexc':
        raise ValueError('explicit FUTREND LIVE MEXC DAY cohort required')
    hash_text(scope['account_scope'])
    return digest(scope)


def day_coverage_schema_records_v1():
    """Exact DAY-owned invalidation/seek objects, administrative creation only.

    The scalar is deliberately global and conservative. It never identifies a
    bot's cash, declares account flatness, or establishes an inventory epoch.
    Original schema owners must qualify these exact side-owner trigger/index
    tuples before accepting them; no namespace or name-only exception exists.
    """
    if (DAY_EPOCH!='futrend_day_source_epoch_v1'
            or DAY_CASH_EVENT_INDEX!='idx_futrend_day_uid_event_cash_v1'
            or DAY_CASH_ADMISSION_INDEX!='idx_futrend_day_cash_admission_v1'):
        raise ValueError('closed actual DAY coverage SQL identities required')
    table='CREATE TABLE '+DAY_EPOCH+''' (singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0))'''
    if DAY_CHANGES!='futrend_day_source_changes_v1':raise ValueError('closed actual DAY change identity required')
    result=[('table',DAY_EPOCH,DAY_EPOCH,table),
        ('table',DAY_CHANGES,DAY_CHANGES,'CREATE TABLE '+DAY_CHANGES+''' (
            revision INTEGER PRIMARY KEY CHECK(typeof(revision)='integer' AND revision>0),
            source_table TEXT NOT NULL CHECK(length(CAST(source_table AS BLOB))<=128),
            operation TEXT NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
            key1 TEXT NOT NULL CHECK(length(CAST(key1 AS BLOB))<=256),
            key2 TEXT CHECK(key2 IS NULL OR length(CAST(key2 AS BLOB))<=256),
            key3 TEXT CHECK(key3 IS NULL OR length(CAST(key3 AS BLOB))<=256),
            old_key1 TEXT CHECK(old_key1 IS NULL OR length(CAST(old_key1 AS BLOB))<=256),
            old_key2 TEXT CHECK(old_key2 IS NULL OR length(CAST(old_key2 AS BLOB))<=256),
            old_key3 TEXT CHECK(old_key3 IS NULL OR length(CAST(old_key3 AS BLOB))<=256))''')]
    def trigger(name,owner,body):
        result.append(('trigger',name,owner,'CREATE TRIGGER '+name+' '+body))
    trigger(DAY_EPOCH+'_initial',DAY_EPOCH,'BEFORE INSERT ON '+DAY_EPOCH+
        " WHEN NEW.singleton<>1 OR NEW.revision<>0 BEGIN SELECT RAISE(ABORT,'initial DAY epoch differs'); END")
    trigger(DAY_EPOCH+'_no_replace',DAY_EPOCH,'BEFORE INSERT ON '+DAY_EPOCH+
        ' WHEN EXISTS(SELECT 1 FROM '+DAY_EPOCH+" WHERE singleton=1) BEGIN SELECT RAISE(ABORT,'DAY epoch replacement'); END")
    trigger(DAY_EPOCH+'_monotone',DAY_EPOCH,'BEFORE UPDATE ON '+DAY_EPOCH+
        " WHEN NEW.singleton<>OLD.singleton OR typeof(NEW.revision)<>'integer' OR NEW.revision<>OLD.revision+1 "
        "BEGIN SELECT RAISE(ABORT,'non-monotone DAY epoch'); END")
    trigger(DAY_EPOCH+'_no_delete',DAY_EPOCH,'BEFORE DELETE ON '+DAY_EPOCH+
        " BEGIN SELECT RAISE(ABORT,'DAY epoch deletion'); END")
    # Each trigger performs exactly one singleton PK update. INSERT on an old
    # receipt trade-PK matters too; MAX(trade_id) cannot observe that change.
    # Scalar keys identify the actual source rows that must be reread. This
    # avoids restarting an entire historical audit after every new receipt.
    # Trigger work is constant: no JSON/hash, source read or history walk.
    tables=(('trades',('id',)),('bot_open_positions',('bot_name','symbol')),
        ('order_intents',('intent_id',)),('futrend_episode_intents_v1',('intent_id',)),
        ('futrend_allocation_head_epochs_v2',('scope_sha256','position_id')),
        ('futrend_position_cash_events_v1',('committed_record_id',)),
        ('futrend_native_settlement_cash_v2',('record_id',)),
        ('futrend_settlement_wire_admissions_v2',('admission_id',)),
        ('futrend_settlement_cash_receipts_v2',('receipt_id',)),
        ('futrend_settlement_uid_read_receipts_v2',('source_operation_id',)),
        ('futrend_settlement_allocation_read_receipts_v2',('receipt_id',)),
        ('futrend_cash_publications_v4',('publication_sha256',)),
        ('futrend_cash_publication_summaries_v4',('publication_sha256',)),
        ('futrend_cash_publication_completions_v4',('publication_sha256',)),
        ('futrend_cash_publication_trade_bindings_v4',('trade_id',)),
        ('futrend_cash_publication_native_days_v4',('cash_record_id',)),
        ('futrend_cash_publication_price_days_v4',('trade_id',)),
        ('futrend_native_price_receipt_facts_v4',('trade_id',)),
        ('futrend_native_price_receipt_witnesses_v4',('trade_id',)),
        ('futrend_trade_receipt_facts_v1',('trade_id',)),
        ('futrend_trade_receipt_witnesses_v1',('trade_id',)),
        ('futrend_day_inventory_completions_v1',('operation_id',)),
        ('futrend_day_inventory_read_witnesses_v1',('operation_id',)),
        ('futrend_native_closed_allocation_heads_v1',('anchor_id','native_event_id')),
        ('futrend_native_closed_allocation_read_receipts_v1',('result_id',)),
        ('futrend_native_closed_applied_heads_v1',('anchor_id','native_event_id')),
        ('futrend_native_closed_applied_witnesses_v1',('anchor_id','native_event_id','applied_generation')))
    for table_name,keys in tables:
        for operation in ('INSERT','UPDATE','DELETE'):
            name='futrend_day_dirty_'+table_name+'_'+operation.lower()+'_v1'
            def key_values(prefix):
                return ['CAST('+prefix+'.'+key+' AS TEXT)' for key in keys]+['NULL']*(3-len(keys))
            current=key_values('OLD' if operation=='DELETE' else 'NEW')
            previous=key_values('OLD') if operation=='UPDATE' else ['NULL']*3
            trigger(name,table_name,'AFTER '+operation+' ON '+table_name+' BEGIN UPDATE '+DAY_EPOCH+
                ' SET revision=revision+1 WHERE singleton=1; '
                "SELECT CASE WHEN changes()<>1 THEN RAISE(ABORT,'actual DAY epoch missing') END; "
                'INSERT INTO '+DAY_CHANGES+'(revision,source_table,operation,key1,key2,key3,old_key1,old_key2,old_key3) '
                "SELECT revision,'"+table_name+"','"+operation+"',"+','.join(current+previous)+
                ' FROM '+DAY_EPOCH+' WHERE singleton=1; END')
    for operation in ('UPDATE','DELETE'):
        trigger(DAY_CHANGES+'_no_'+operation.lower(),DAY_CHANGES,'BEFORE '+operation+' ON '+DAY_CHANGES+
            " BEGIN SELECT RAISE(ABORT,'immutable DAY source change'); END")
    trigger(DAY_CHANGES+'_actual',DAY_CHANGES,'BEFORE INSERT ON '+DAY_CHANGES+
        ' WHEN NEW.revision<>(SELECT revision FROM '+DAY_EPOCH+' WHERE singleton=1) '
        'OR EXISTS(SELECT 1 FROM '+DAY_CHANGES+' WHERE revision=NEW.revision) '
        'OR (NEW.revision>1 AND NOT EXISTS(SELECT 1 FROM '+DAY_CHANGES+' WHERE revision=NEW.revision-1)) '
        "BEGIN SELECT RAISE(ABORT,'actual contiguous DAY source mutation required'); END")
    result.extend((('index',DAY_CASH_EVENT_INDEX,'futrend_native_settlement_cash_v2',
        'CREATE INDEX '+DAY_CASH_EVENT_INDEX+' ON futrend_native_settlement_cash_v2'
        '(native_account_uid_sha256,venue,event_id,record_id)'),
        ('index',DAY_CASH_ADMISSION_INDEX,'futrend_settlement_wire_admissions_v2',
        'CREATE INDEX '+DAY_CASH_ADMISSION_INDEX+' ON futrend_settlement_wire_admissions_v2(cash_record_id,admission_id)')))
    if (DAY_SNAPSHOTS!='futrend_day_coverage_snapshots_v1'
            or DAY_SNAPSHOT_WITNESSES!='futrend_day_snapshot_read_witnesses_v1'):
        raise ValueError('closed actual DAY snapshot identities required')
    result.extend((('table',DAY_SNAPSHOTS,DAY_SNAPSHOTS,'CREATE TABLE '+DAY_SNAPSHOTS+''' (
        snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT,scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        economic_day TEXT NOT NULL CHECK(length(economic_day)=10),source_epoch INTEGER NOT NULL CHECK(source_epoch>=0),
        covered_from_ms INTEGER NOT NULL,covered_until_ms INTEGER NOT NULL CHECK(covered_until_ms>=covered_from_ms),
        source_available_by_ms INTEGER NOT NULL CHECK(source_available_by_ms>0),
        snapshot_sha256 TEXT NOT NULL CHECK(length(snapshot_sha256)=64),
        snapshot_body BLOB NOT NULL CHECK(typeof(snapshot_body)='blob' AND length(snapshot_body)<=262144),
        UNIQUE(snapshot_id,scope_sha256,economic_day))'''),
        ('table',DAY_SNAPSHOT_WITNESSES,DAY_SNAPSHOT_WITNESSES,'CREATE TABLE '+DAY_SNAPSHOT_WITNESSES+''' (
        snapshot_id INTEGER PRIMARY KEY REFERENCES futrend_day_coverage_snapshots_v1(snapshot_id),
        scope_sha256 TEXT NOT NULL,economic_day TEXT NOT NULL,snapshot_sha256 TEXT NOT NULL CHECK(length(snapshot_sha256)=64),
        available_by_ms INTEGER NOT NULL CHECK(available_by_ms>0),
        witness_sha256 TEXT NOT NULL CHECK(length(witness_sha256)=64),
        witness_body BLOB NOT NULL CHECK(typeof(witness_body)='blob' AND length(witness_body)<=4096),
        FOREIGN KEY(snapshot_id,scope_sha256,economic_day)
            REFERENCES futrend_day_coverage_snapshots_v1(snapshot_id,scope_sha256,economic_day))'''),
        ('index','idx_futrend_day_snapshot_scope_v1',DAY_SNAPSHOTS,
            'CREATE INDEX idx_futrend_day_snapshot_scope_v1 ON '+DAY_SNAPSHOTS+'(scope_sha256,economic_day,snapshot_id)'),
        ('index','idx_futrend_day_snapshot_identity_v1',DAY_SNAPSHOTS,
            'CREATE UNIQUE INDEX idx_futrend_day_snapshot_identity_v1 ON '+DAY_SNAPSHOTS+
            '(scope_sha256,economic_day,source_epoch,snapshot_sha256)'),
        ('index','idx_futrend_day_snapshot_pit_v1',DAY_SNAPSHOT_WITNESSES,
            'CREATE INDEX idx_futrend_day_snapshot_pit_v1 ON '+DAY_SNAPSHOT_WITNESSES+
            '(scope_sha256,economic_day,available_by_ms,snapshot_id)')))
    for owner in (DAY_SNAPSHOTS,DAY_SNAPSHOT_WITNESSES):
        for operation in ('UPDATE','DELETE'):
            trigger(owner+'_no_'+operation.lower(),owner,'BEFORE '+operation+' ON '+owner+
                " BEGIN SELECT RAISE(ABORT,'immutable actual DAY snapshot'); END")
        trigger(owner+'_no_replace',owner,'BEFORE INSERT ON '+owner+
            ' WHEN EXISTS(SELECT 1 FROM '+owner+" WHERE snapshot_id=NEW.snapshot_id) BEGIN SELECT RAISE(ABORT,'DAY snapshot replacement'); END")
    if (DAY_AUDIT_STATE,DAY_AUDIT_FACTS,DAY_AUDIT_WORK,DAY_AUDIT_TOTALS)!=(
            'futrend_day_audit_state_v1','futrend_day_audit_facts_v1',
            'futrend_day_audit_work_v1','futrend_day_audit_totals_v1'):
        raise ValueError('actual closed DAY audit identities required')
    audit_tables=(
        (DAY_AUDIT_STATE,'''(scope_sha256 TEXT PRIMARY KEY NOT NULL CHECK(length(scope_sha256)=64),
            revision INTEGER NOT NULL CHECK(revision>=0),body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
            body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=16384))''',('scope_sha256',)),
        (DAY_AUDIT_FACTS,'''(scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
            fact_kind TEXT NOT NULL CHECK(fact_kind IN ('price','event','producer','order','position','subject','entry')),
            fact_key TEXT NOT NULL CHECK(length(CAST(fact_key AS BLOB)) BETWEEN 1 AND 256),
            revision INTEGER NOT NULL CHECK(revision>=0),source_epoch INTEGER NOT NULL CHECK(source_epoch>=0),
            position_id TEXT,entry_id TEXT,consumer_id TEXT,economic_day TEXT,
            body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
            body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=262144),
            PRIMARY KEY(scope_sha256,fact_kind,fact_key))''',('scope_sha256','fact_kind','fact_key')),
        (DAY_AUDIT_TOTALS,'''(scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
            economic_day TEXT NOT NULL CHECK(length(economic_day)=10),
            revision INTEGER NOT NULL CHECK(revision>=0),body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
            body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=16384),
            PRIMARY KEY(scope_sha256,economic_day))''',('scope_sha256','economic_day')))
    for owner,body,keys in audit_tables:
        result.append(('table',owner,owner,'CREATE TABLE '+owner+' '+body))
        where=' AND '.join(key+'=NEW.'+key for key in keys)
        trigger(owner+'_no_replace',owner,'BEFORE INSERT ON '+owner+
            ' WHEN NEW.revision<>0 OR EXISTS(SELECT 1 FROM '+owner+' WHERE '+where+
            ") BEGIN SELECT RAISE(ABORT,'actual initial DAY cache revision required'); END")
        trigger(owner+'_revision',owner,'BEFORE UPDATE ON '+owner+' WHEN NEW.revision<>OLD.revision+1 OR '+
            ' OR '.join('NEW.'+key+' IS NOT OLD.'+key for key in keys)+
            " BEGIN SELECT RAISE(ABORT,'actual monotone DAY cache revision required'); END")
        trigger(owner+'_no_delete',owner,'BEFORE DELETE ON '+owner+
            " BEGIN SELECT RAISE(ABORT,'DAY cache history identity cannot disappear'); END")
    result.append(('table',DAY_AUDIT_WORK,DAY_AUDIT_WORK,'CREATE TABLE '+DAY_AUDIT_WORK+''' (
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        fact_kind TEXT NOT NULL CHECK(fact_kind IN ('price','event','producer','order','position','subject','entry','day','seal','seal_subjects')),
        fact_key TEXT NOT NULL CHECK(length(CAST(fact_key AS BLOB)) BETWEEN 1 AND 256),
        cause_epoch INTEGER NOT NULL CHECK(cause_epoch>=0),
        operation_id TEXT REFERENCES futrend_day_inventory_operations_v1(operation_id),
        body_sha256 TEXT NOT NULL CHECK(length(body_sha256)=64),
        body BLOB NOT NULL CHECK(typeof(body)='blob' AND length(body)<=16384),
        PRIMARY KEY(scope_sha256,fact_kind,fact_key))'''))
    for name,owner,columns in (
            ('idx_futrend_day_audit_pid_v1',DAY_AUDIT_FACTS,'scope_sha256,position_id,fact_kind,fact_key'),
            ('idx_futrend_day_audit_entry_v1',DAY_AUDIT_FACTS,'scope_sha256,entry_id,fact_kind,fact_key'),
            ('idx_futrend_day_audit_consumer_v1',DAY_AUDIT_FACTS,'scope_sha256,consumer_id,fact_kind,fact_key'),
            ('idx_futrend_day_publication_scope_v1',PUBLICATIONS,'scope_sha256,publication_sha256')):
        result.append(('index',name,owner,'CREATE INDEX '+name+' ON '+owner+'('+columns+')'))
    return tuple(result)


def day_coverage_schema_statements_v1():
    return tuple(row[3] for row in day_coverage_schema_records_v1())


def initialize_day_coverage_epoch_db(conn):
    """One initial scalar in the genuine combined administrative migration."""
    import sqlite3
    import sys
    from core import futrend_day_schema26 as schema_owner
    caller=sys._getframe(1)
    try:
        owner=schema_owner.migrate_futrend_day_schema26_db
        if (type(conn) is not sqlite3.Connection or not conn.in_transaction
                or caller.f_code is not owner.__code__ or caller.f_globals is not vars(schema_owner)
                or caller.f_locals.get('conn') is not conn):
            raise ValueError('actual combined schema26 administrative initialization required')
        # Any previous row is an error here. This is neither a restart repair
        # nor a backdated coverage baseline; the scalar only invalidates caches.
        conn.execute('INSERT INTO main.futrend_day_source_epoch_v1(singleton,revision) VALUES(1,0)')
    finally:
        del caller


def verify_day_coverage_schema_db(conn):
    """Read-only exact DAY object inventory; never repairs a partial schema."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual DAY schema read snapshot required')
    records=_actual_day_schema_records_db(conn)
    names=tuple(row[1] for row in records)
    actual=tuple(tuple(row) for row in conn.execute(
        'SELECT type,name,tbl_name,sql FROM main.sqlite_master WHERE name IN ('+
        ','.join('?' for _ in names)+') ORDER BY name',names).fetchall())
    if sorted(actual)!=sorted(records):raise ValueError('actual complete DAY invalidation/seek schema differs')
    owned=(DAY_EPOCH,DAY_CHANGES,DAY_SNAPSHOTS,DAY_SNAPSHOT_WITNESSES,
        DAY_AUDIT_STATE,DAY_AUDIT_FACTS,DAY_AUDIT_WORK,DAY_AUDIT_TOTALS)
    own=tuple(tuple(row) for row in conn.execute('SELECT type,name,tbl_name,sql FROM main.sqlite_master '
        'WHERE tbl_name IN ('+','.join('?' for _ in owned)+') AND sql IS NOT NULL ORDER BY name',owned).fetchall())
    if sorted(own)!=sorted(row for row in records if row[2] in owned):
        raise ValueError('actual DAY epoch has unexpected objects')
    if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
            ','.join('lower(?)' for _ in names)+') OR (type=? AND lower(tbl_name) IN ('+
            ','.join('lower(?)' for _ in {row[2] for row in records})+')) LIMIT 1',
            names+('trigger',)+tuple(sorted({row[2] for row in records}))).fetchone() is not None:
        raise ValueError('actual DAY temporary object shadow/trigger differs')


def verified_day_schema_extensions_db(conn,table_name):
    """Only after the complete DAY DDL check: exact side-owner tuples.

    The original table's own verifier still owes all of its original objects.
    This port does not call that verifier, so it cannot introduce a schema
    verification cycle through Publication/Native/Episode owners.
    """
    if type(table_name) is not str or len(table_name)>128:
        raise ValueError('actual original table identity required')
    return _verified_day_extensions_for_tables_db(conn,(table_name,))


def _verified_closed_day_extensions_db(conn,tables):
    allowed=(('futrend_native_closed_allocation_heads_v1','futrend_native_closed_allocation_read_receipts_v1'),
        ('futrend_native_closed_applied_heads_v1','futrend_native_closed_applied_witnesses_v1'))
    if type(tables) is not tuple or tables not in allowed:
        raise ValueError('actual closed DAY extension table set required')
    result=_verified_day_extensions_for_tables_db(conn,tables)
    if result and (len(result)!=6 or any(row[0]!='trigger' for row in result)):
        raise ValueError('actual closed DAY mutation trigger inventory differs')
    return result


def _verified_day_extensions_for_tables_db(conn,tables):
    """Exact optional DAY side-owner; absence never repairs a partial install."""
    import sqlite3
    import sys
    from trading.native_training_qualification import _origin
    from core import futrend_day_schema26 as schema_owner
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual closed DAY extension snapshot required')
    records=day_coverage_schema_records_v1()
    own={row[1] for row in records if row[0]=='table'}
    external={row[2] for row in records if row[2] not in own}
    if (type(tables) is not tuple or not 1<=len(tables)<=2
            or any(type(table) is not str or table not in external for table in tables)):
        raise ValueError('actual finite original side-owner table set required')
    names=('day_coverage_schema_records_v1','verify_day_coverage_schema_db',
        'read_day_source_epoch_db','_verified_closed_day_extensions_db',
        '_verified_day_extensions_for_tables_db','verified_day_schema_extensions_db',
        'verified_closed_schema25_extensions_db','verified_closed_applied_extensions_db')
    owners=tuple((name,*_origin(__name__,name)) for name in names)
    schema_verify,schema_proof=_origin('core.futrend_day_schema26','verify_futrend_day_schema26_db')
    if schema_verify is not schema_owner.verify_futrend_day_schema26_db or not schema_proof.matches(schema_verify):
        raise ValueError('actual complete DAY administrative verifier differs')
    for name,fn,proof in owners:
        if vars(sys.modules[__name__]).get(name) is not fn or not proof.matches(fn):
            raise ValueError('actual original DAY extension owner differs')
    cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
        conn.execute('PRAGMA temp.schema_version').fetchone()[0])
    records=day_coverage_schema_records_v1()
    marker=conn.execute('SELECT type FROM main.sqlite_master WHERE name=?',(DAY_EPOCH,)).fetchone()
    version_owner=conn.execute("SELECT type FROM main.sqlite_master WHERE name='schema_versions'").fetchone()
    if marker is None:
        if version_owner is not None and (tuple(version_owner)!=('table',) or
                conn.execute('SELECT 1 FROM main.schema_versions WHERE version=26 LIMIT 1').fetchone() is not None):
            raise ValueError('recorded DAY Schema26 lost its actual owner')
        # With no owner marker every DAY-owned object must also be absent.
        # A leftover side trigger is an invalid partial installation.
        object_names=tuple(row[1] for row in records)
        if conn.execute('SELECT 1 FROM main.sqlite_master WHERE lower(name) IN ('+
                ','.join('lower(?)' for _ in object_names)+') LIMIT 1',object_names).fetchone() is not None:
            raise ValueError('partial DAY schema without its actual epoch owner')
        if conn.execute('SELECT 1 FROM temp.sqlite_master WHERE lower(name) IN ('+
                ','.join('lower(?)' for _ in object_names)+') LIMIT 1',object_names).fetchone() is not None:
            raise ValueError('temporary DAY owner without its actual main schema')
        result=()
    else:
        if tuple(marker)!=('table',):raise ValueError('actual DAY epoch table identity differs')
        if version_owner is None or tuple(version_owner)!=('table',):
            raise ValueError('actual DAY owner lacks administrative version table')
        version=tuple(tuple(row) for row in conn.execute(
            'SELECT version FROM main.schema_versions WHERE version=26 LIMIT 2'))
        if version!=((26,),):raise ValueError('actual fully administered DAY Schema26 marker required')
        if schema_verify(conn) is not True:raise ValueError('actual complete DAY Schema26 differs')
        result=tuple(row for row in records if row[2] in tables)
        if not result or any(row[0] not in ('trigger','index') for row in result):
            raise ValueError('actual exact DAY original-table extension differs')
    if cookies!=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0]):
        raise ValueError('actual DAY extension schema changed')
    for name,fn,proof in owners:
        if vars(sys.modules[__name__]).get(name) is not fn or not proof.matches(fn):
            raise ValueError('actual original DAY extension source changed')
    if schema_verify is not schema_owner.verify_futrend_day_schema26_db or not schema_proof.matches(schema_verify):
        raise ValueError('actual complete DAY administrative source changed')
    return result


def verified_closed_schema25_extensions_db(conn):
    return _verified_closed_day_extensions_db(conn,(
        'futrend_native_closed_allocation_heads_v1','futrend_native_closed_allocation_read_receipts_v1'))


def verified_closed_applied_extensions_db(conn):
    return _verified_closed_day_extensions_db(conn,(
        'futrend_native_closed_applied_heads_v1','futrend_native_closed_applied_witnesses_v1'))


def read_day_source_epoch_db(conn):
    """Scalar CAS only; complete DDL validation belongs to the caller PRE."""
    import sqlite3
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual DAY scalar read snapshot required')
    row=conn.execute('SELECT revision FROM main.futrend_day_source_epoch_v1 WHERE singleton=1').fetchone()
    if row is None or type(row[0]) is not int or not 0<=row[0]<2**63:
        raise ValueError('actual DAY source epoch absent')
    return row[0]


def read_actual_day_change_page_db(conn,*,after_revision,pass_highwater=None,limit=128):
    """Finite immutable mutation keyset; new rows belong to the following pass."""
    from core.futrend_day_schema26 import verify_futrend_day_schema26_db
    _integer(after_revision,0)
    if type(limit) is not int or not 1<=limit<=128:
        raise ValueError('actual bounded DAY mutation page required')
    if verify_futrend_day_schema26_db(conn) is not True:
        raise ValueError('actual administered DAY change owner required')
    epoch=read_day_source_epoch_db(conn)
    last=conn.execute('SELECT revision FROM main.futrend_day_source_changes_v1 ORDER BY revision DESC LIMIT 1').fetchone()
    if (0 if last is None else last[0])!=epoch:
        raise ValueError('actual DAY epoch lacks its complete immutable change prefix')
    highwater=epoch if pass_highwater is None else _integer(pass_highwater,0)
    if not after_revision<=highwater<=epoch:
        raise ValueError('actual DAY fixed mutation highwater differs')
    rows=tuple(tuple(row) for row in conn.execute('SELECT revision,source_table,operation,key1,key2,key3,'
        'old_key1,old_key2,old_key3 FROM main.futrend_day_source_changes_v1 '
        'WHERE revision>? AND revision<=? ORDER BY revision LIMIT ?',
        (after_revision,highwater,limit)).fetchall())
    if (len(rows)!=min(limit,highwater-after_revision)
            or any(type(row[0]) is not int or row[0]!=after_revision+offset+1 for offset,row in enumerate(rows))):
        raise ValueError('actual immutable DAY mutation coverage has a gap')
    return dict(schema=1,kind='actual_day_mutation_keyset_v1',pass_highwater=highwater,
        next_revision=after_revision if not rows else rows[-1][0],rows=rows,
        complete=after_revision+len(rows)==highwater,financial_authority=False)


def _validate_measured_day_components_data(value):
    """Closed observed-subset DATA; no whole-DAY/risk/label qualification."""
    from trading.funding_allocation_v3_r1 import rational,pack
    from trading.futrend_cash_batch_plan import hash_text
    fields={'schema','kind','status','price_exact','native_cash_exact','known_total_exact',
        'known_price_count','known_native_event_count','price_debt_count','native_event_debt_count',
        'position_debt_count','pid_debt_count','undated_financial_debt_count',
        'accumulator_sha256','source_available_by_ms'}
    if (type(value) is not dict or set(value)!=fields or type(value['schema']) is not int
            or value['schema']!=1 or value['kind']!='actual_futrend_measured_day_components_v1'):
        raise ValueError('closed actual measured DAY component profile required')
    for name in ('known_price_count','known_native_event_count','price_debt_count',
            'native_event_debt_count','position_debt_count','pid_debt_count',
            'undated_financial_debt_count','source_available_by_ms'):
        _integer(value[name],0)
    known=value['known_price_count']+value['known_native_event_count']
    _integer(known,0)
    _integer(value['known_price_count']+value['price_debt_count'],0)
    _integer(value['known_native_event_count']+value['native_event_debt_count'],0)
    if value['status']!=('observed_subset' if known else 'no_observed_components'):
        raise ValueError('actual measured DAY status/count differs')
    if value['accumulator_sha256'] is None:
        if known or value['price_debt_count'] or value['native_event_debt_count'] or value['position_debt_count']:
            raise ValueError('actual measured DAY accumulator identity absent')
    else:hash_text(value['accumulator_sha256'])
    amounts=[]
    for name,count in (('price_exact','known_price_count'),('native_cash_exact','known_native_event_count')):
        amount=value[name]
        if not value[count]:
            if amount is not None:raise ValueError('absent measured DAY component cannot become zero')
        else:
            if amount is None or pack(rational(amount))!=amount:
                raise ValueError('actual canonical measured DAY amount required')
            amounts.append(rational(amount))
    if not known:
        if value['known_total_exact'] is not None:
            raise ValueError('empty measured DAY cannot publish a numeric total')
    elif (value['source_available_by_ms']<=0 or value['known_total_exact'] is None
            or pack(rational(value['known_total_exact']))!=value['known_total_exact']
            or rational(value['known_total_exact'])!=sum(amounts,Fraction(0))):
        raise ValueError('actual measured DAY rational conservation differs')
    return value


def _validate_day_snapshot_body_data(body,row,witness_row,runtime_scope,day,after):
    """Exact legacy bodies1/2, or source-held as-observed body3; public DAY4 stays fixed."""
    from trading.futrend_cash_batch_plan import digest,hash_text
    expected={'schema','kind','scope','day','calendar','source_epoch','covered_from_ms','covered_until_ms',
        'source_available_by_ms','qualified','price_exact','native_cash_exact','profit_exact',
        'trade_count','event_count','pending_reasons','source_refs','coverage',
        'position_count','positions_qualified','position_pending_reasons'}
    if type(body) is not dict or type(body.get('schema')) is not int or body['schema'] not in (1,2,3):
        raise ValueError('actual original DAY snapshot version required')
    if body['schema'] in (2,3):expected.add('measured_components')
    if body['schema']==3:expected.update(('qualification_scope','coverage_proof'))
    kind=('actual_as_observed_futrend_day_snapshot_v3' if body['schema']==3 else
        'actual_whole_futrend_day_snapshot_v'+str(body['schema']))
    if (set(body)!=expected or body['kind']!=kind
            or row[0]!=_scope_data(runtime_scope) or row[1]!=day or body['scope']!=runtime_scope or body['day']!=day
            or tuple(body[key] for key in ('source_epoch','covered_from_ms','covered_until_ms','source_available_by_ms'))
                !=tuple(row[2:6]) or row[6]!=witness_row[1]
            or witness_row[2]!=max(row[5],after[1]) or type(body['qualified']) is not bool):
        raise ValueError('actual original DAY coverage snapshot differs')
    if body['schema'] in (2,3):
        measured=_validate_measured_day_components_data(body['measured_components'])
        if measured['source_available_by_ms']>body['source_available_by_ms']:
            raise ValueError('actual measured DAY source availability exceeds snapshot')
    if body['schema']==3:
        # Inline in this already held decoder: no additional unqualified proof port.
        if body['qualification_scope']!='authenticated_observed_financial_population_v1':
            raise ValueError('actual supported observed DAY population required')
        for name in ('source_epoch','covered_from_ms','covered_until_ms','source_available_by_ms'):
            _integer(body[name],0 if name=='source_epoch' else 1)
        from trading.native_training_qualification import _origin
        from zoneinfo import ZoneInfo
        calendar=body['calendar']
        if (type(calendar) is not dict or type(calendar.get('schema')) is not int
                or type(calendar.get('requested_timezone')) is not str):
            raise ValueError('actual observed DAY canonical calendar required')
        calendar_reader,calendar_source=_origin(__name__,'_day_audit_calendar_data')
        if calendar_reader is not _day_audit_calendar_data or not calendar_source.matches(calendar_reader):
            raise ValueError('actual observed DAY calendar owner differs')
        requested=calendar['requested_timezone']
        local_start=datetime.fromisoformat(day).replace(tzinfo=ZoneInfo(requested or 'UTC'))
        expected_calendar=calendar_reader(int(local_start.timestamp()*1000),requested_timezone=requested)
        if (calendar!=expected_calendar or expected_calendar['economic_day']!=day
                or calendar_reader is not _day_audit_calendar_data or not calendar_source.matches(calendar_reader)):
            raise ValueError('actual observed DAY canonical calendar differs')
        positions_qualified=body['positions_qualified'] is True
        if positions_qualified and measured['position_debt_count']:
            raise ValueError('actual observed DAY position/count conservation differs')
        if body['qualified'] or positions_qualified:
            start=int(datetime.fromisoformat(expected_calendar['start_utc']).timestamp()*1000)
            end=int(datetime.fromisoformat(expected_calendar['end_utc']).timestamp()*1000)
            if not body['covered_from_ms']<=start<body['covered_until_ms']<=end:
                raise ValueError('actual observed DAY window does not cover the start of its economic day')
        proof=body['coverage_proof']
        if proof is None:
            if body['qualified'] or 'actual_native_event_window_completeness_unproven' not in body['pending_reasons']:
                raise ValueError('missing observed DAY proof must remain unknown')
        else:
            fields={'schema','kind','scope','native_uid_sha256','calendar_sha256','baseline_operation_id',
                'baseline_read_witness_sha256','inventory_operation_id','inventory_completion_sha256',
                'inventory_read_witness_sha256','local_inventory_revision','day_source_epoch','covered_from_ms',
                'covered_until_ms','available_by_ms','population_digest','component_bindings_digest',
                'complete_counts','knowledge_basis','late_revision_policy'}
            counts={'inventory_window_count','native_funding_observation_count','fact_count','price_count',
                'native_event_count','position_count','population_debt_count','price_debt_count',
                'native_event_debt_count','position_debt_count','excluded_fact_count',
                'excluded_inventory_observation_count','individual_allocation_unknown_count'}
            if (type(proof) is not dict or set(proof)!=fields or type(proof['schema']) is not int
                    or proof['schema']!=1 or proof['kind']!='actual_authenticated_observed_day_coverage_proof_v1'
                    or proof['scope']!=runtime_scope or proof['calendar_sha256']!=digest(body['calendar'])
                    or proof['knowledge_basis']!='observed_as_of_actual_read_v1'
                    or proof['late_revision_policy']!='invalidate_and_recompute_on_observed_dirty_epoch_v1'
                    or type(proof['complete_counts']) is not dict or set(proof['complete_counts'])!=counts):
                raise ValueError('closed observed DAY proof profile differs')
            for name in ('native_uid_sha256','calendar_sha256','baseline_read_witness_sha256',
                    'inventory_completion_sha256','inventory_read_witness_sha256','population_digest',
                    'component_bindings_digest'):hash_text(proof[name])
            for name in ('local_inventory_revision','day_source_epoch'):_integer(proof[name],0)
            for name in ('covered_from_ms','covered_until_ms','available_by_ms'):_integer(proof[name])
            for name in ('baseline_operation_id','inventory_operation_id'):hash_text(proof[name])
            for value in proof['complete_counts'].values():_integer(value,0)
            coverage=body['coverage']
            if (proof['day_source_epoch']!=body['source_epoch']
                    or proof['covered_from_ms']!=body['covered_from_ms']
                    or proof['covered_until_ms']!=body['covered_until_ms']
                    or proof['covered_until_ms']<proof['covered_from_ms']
                    or proof['available_by_ms']>body['source_available_by_ms']
                    or proof['available_by_ms']<proof['covered_until_ms']
                    or type(coverage) is not dict or coverage.get('operation_id')!=proof['inventory_operation_id']
                    or coverage.get('native_uid_sha256')!=proof['native_uid_sha256']
                    or coverage.get('baseline_operation_id')!=proof['baseline_operation_id']
                    or coverage.get('financial_authority') is not False
                    or coverage.get('server_snapshot_atomicity_verified') is not False
                    or coverage.get('historical_retention_verified') is not False):
                raise ValueError('actual observed DAY proof/header/source binding differs')
            c=proof['complete_counts']
            if positions_qualified and (c['position_debt_count'] or c['inventory_window_count']<1
                    or c['fact_count']<c['position_count']
                    or c['position_count']!=_integer(body['position_count'],0)):
                raise ValueError('actual observed DAY position/count conservation differs')
            if body['qualified']:
                from trading.funding_allocation_v3_r1 import rational
                if (c['inventory_window_count']<1 or any(c[name] for name in
                        ('population_debt_count','price_debt_count','native_event_debt_count'))
                        or c['price_count']!=body['trade_count'] or c['native_event_count']!=body['event_count']):
                    raise ValueError('actual observed DAY population/count conservation differs')
                if (c['fact_count']<c['price_count']+c['native_event_count']+c['position_count']
                        or c['native_funding_observation_count']<c['native_event_count']
                        or measured['known_price_count']!=c['price_count']
                        or measured['known_native_event_count']!=c['native_event_count']
                        or any(measured[name] for name in ('price_debt_count','native_event_debt_count',
                            'pid_debt_count','undated_financial_debt_count'))):
                    raise ValueError('actual observed DAY measured/proof conservation differs')
                # A zero-count class is zero only after the complete proof above;
                # an absent measured subset alone never supplies a whole-DAY zero.
                price=Fraction(0) if c['price_count']==0 else rational(measured['price_exact'])
                cash=Fraction(0) if c['native_event_count']==0 else rational(measured['native_cash_exact'])
                total=(Fraction(0) if c['price_count']+c['native_event_count']==0
                    else rational(measured['known_total_exact']))
                if (rational(body['price_exact'])!=price or rational(body['native_cash_exact'])!=cash
                        or rational(body['profit_exact'])!=total or price+cash!=total):
                    raise ValueError('actual observed DAY body/measured amount conservation differs')
                # Individual allocation ambiguity is deliberately not a scope-cash debt.
    return body


def _read_retained_day_snapshot_db(connection,scope_sha,day,*,as_of_ms=None):
    """One indexed witness, then one bounded snapshot PK; never skip rows."""
    from core import futrend_day_inventory_sql_v1 as inventory
    query=('SELECT snapshot_id,snapshot_sha256,available_by_ms,witness_sha256,'
        "CASE WHEN typeof(witness_body)='blob' AND length(witness_body)<=4096 THEN witness_body END "
        'FROM main.'+DAY_SNAPSHOT_WITNESSES+' INDEXED BY idx_futrend_day_snapshot_pit_v1 '
        'WHERE scope_sha256=? AND economic_day=?')
    params=(scope_sha,day)
    if as_of_ms is not None:query+=' AND available_by_ms<=?';params+=(as_of_ms,)
    witness_row=connection.execute(query+' ORDER BY available_by_ms DESC,snapshot_id DESC LIMIT 1',params).fetchone()
    if witness_row is None:return None
    witness=inventory._unpack(witness_row[4],witness_row[3],4096)
    fields={'schema','kind','snapshot_id','snapshot_sha256','clock_before','clock_after','available_by_ms'}
    if (type(witness) is not dict or set(witness)!=fields or type(witness['schema']) is not int or witness['schema']!=1
            or witness['kind']!='actual_day_snapshot_existing_read_ack_v1'
            or witness['snapshot_id']!=witness_row[0] or witness['snapshot_sha256']!=witness_row[1]
            or witness['available_by_ms']!=witness_row[2]):
        raise ValueError('actual DAY read witness differs')
    before=inventory.validate_inventory_clock_data(witness['clock_before'])
    after=inventory.validate_inventory_clock_data(witness['clock_after'])
    if after[0]<before[0] or after[1]<before[1]:raise ValueError('actual DAY witness clock regressed')
    row=connection.execute('SELECT scope_sha256,economic_day,source_epoch,covered_from_ms,covered_until_ms,'
        'source_available_by_ms,snapshot_sha256,'
        "CASE WHEN typeof(snapshot_body)='blob' AND length(snapshot_body)<=262144 THEN snapshot_body END "
        'FROM main.'+DAY_SNAPSHOTS+' WHERE snapshot_id=?',(witness_row[0],)).fetchone()
    if row is None or row[7] is None:raise ValueError('actual DAY snapshot allocation bound differs')
    body=inventory._unpack(row[7],row[6],262144)
    return witness_row,witness,before,after,row,body


def read_actual_futrend_day_v4(runtime_scope,day,*,connection,as_of_ms=None,require_current=False,_no_send_admission=None):
    """Constant actual DAY/PIT read; historical knowledge and entry risk differ.

    A financial amount comes only from a fully retained audit snapshot and its
    later real read witness. Current risk additionally requires its actual
    source epoch. Neither a missing snapshot nor an uncovered day yields zero.
    """
    import sqlite3
    from trading.funding_allocation_v3_r1 import rational
    from trading.native_training_qualification import _origin
    module=sys.modules[__name__]
    helper_holds=[]
    for name in ('_read_retained_day_snapshot_db','_validate_day_snapshot_body_data',
            '_validate_measured_day_components_data','_prepare_component_source_binding_v2_data','_component_source_binding_matches_v2_data'):
        function,proof=_origin(__name__,name)
        if getattr(module,name) is not function or not proof.matches(function):
            raise ValueError('actual strict DAY helper source differs')
        helper_holds.append((name,function,proof))
    scope_sha=_scope_data(runtime_scope)
    if (type(connection) is not sqlite3.Connection or not connection.in_transaction
            or type(day) is not str or len(day)!=10 or type(require_current) is not bool):
        raise ValueError('actual caller DAY read snapshot/calendar required')
    if datetime.fromisoformat(day).strftime('%Y-%m-%d')!=day:
        raise ValueError('actual canonical economic day required')
    if as_of_ms is not None:_integer(as_of_ms)
    verify_day_coverage_schema_db(connection)
    current_epoch=read_day_source_epoch_db(connection)
    retained=helper_holds[0][1](connection,scope_sha,day,as_of_ms=as_of_ms)
    snapshot=dict(schema=1,kind='actual_futrend_day_coverage_snapshot_v1',snapshot_id=None,
        covered_from_ms=None,covered_until_ms=None,source_epoch=None,current_source_epoch=current_epoch,
        historical_view=not require_current,as_of_ms=as_of_ms)
    reasons=[];body=None;available=None;refs=[];position_reasons=[]
    if retained is None:reasons.append('actual_complete_day_snapshot_unavailable')
    else:
        witness_row,witness,before,after,row,body=retained
        helper_holds[1][1](body,row,witness_row,runtime_scope,day,after)
        snapshot.update(snapshot_id=witness_row[0],covered_from_ms=row[3],covered_until_ms=row[4],source_epoch=row[2])
        available=witness_row[2];refs=[row[6],witness_row[3]]
        reasons.extend(body['pending_reasons'])
        position_reasons.extend(body['position_pending_reasons'])
        if type(body['positions_qualified']) is not bool:
            raise ValueError('actual separate position completeness required')
        if body['positions_qualified']:
            if (position_reasons or type(body['position_count']) is not int or body['position_count']<0):
                raise ValueError('actual complete scoped position count differs')
        elif body['position_count'] is not None or not position_reasons:
            raise ValueError('unknown positions cannot publish a numeric substitute')
        calendar=body['calendar']
        requested=os.environ.get('BOT_TIMEZONE','UTC')
        calendar_fields={'schema','kind','requested_timezone','effective_timezone','economic_day','start_utc','end_utc'}
        if (type(calendar) is not dict or set(calendar)!=calendar_fields
                or type(calendar.get('schema')) is not int or calendar['schema']!=1
                or calendar.get('kind')!='actual_economic_day_calendar_v1'
                or calendar.get('economic_day')!=day or calendar.get('requested_timezone')!=requested
                or calendar['effective_timezone']!=(requested or 'UTC')):
            reasons.append('actual_day_calendar_policy_differs')
            position_reasons.append('actual_day_calendar_policy_differs')
        if require_current and body['schema']==3:
            current_binding=helper_holds[3][1]()
            if not helper_holds[4][1](body['coverage'].get('component_source_binding'),current_binding):
                reasons.append('actual_day_component_dependency_source_changed')
                position_reasons.append('actual_day_component_dependency_source_changed')
        if require_current and body['schema']!=3:
            reasons.append('actual_current_as_observed_day_proof_unavailable')
        if require_current and row[2]!=current_epoch:
            own_neutral=False
            if _no_send_admission is not None:
                from core.futrend_episode_intent_v1 import validate_actual_no_send_day_db
                validator,validator_proof=_origin('core.futrend_episode_intent_v1','validate_actual_no_send_day_db')
                if validator is not validate_actual_no_send_day_db or not validator_proof.matches(validator):
                    raise ValueError('actual no-send DAY validator source differs')
                own_neutral=validator(connection,_no_send_admission,scope=runtime_scope,day=day,
                    source_epoch=row[2],snapshot_sha256=row[6],witness_sha256=witness_row[3],current_epoch=current_epoch)
                if not validator_proof.matches(validator):
                    raise ValueError('actual no-send DAY validator changed')
            if not own_neutral:reasons.append('actual_day_source_inventory_changed')
            position_reasons.append('actual_day_source_inventory_changed')
        elif as_of_ms is not None and row[2]!=current_epoch:
            # A witness <= cutoff is not proof that no newer available source
            # revision preceded that cutoff. The dirty ledger has no temporal
            # absence authority; do not silently reuse an older count/amount.
            reasons.append('actual_historical_day_revision_frontier_unproven')
            position_reasons.append('actual_historical_day_revision_frontier_unproven')
        if body['qualified']:
            if (body['pending_reasons'] or type(body['trade_count']) is not int or body['trade_count']<0
                    or type(body['event_count']) is not int or body['event_count']<0
                    or rational(body['price_exact'])+rational(body['native_cash_exact'])!=rational(body['profit_exact'])):
                raise ValueError('actual DAY signed component conservation differs')
        elif any(body[key] is not None for key in ('price_exact','native_cash_exact','profit_exact','trade_count','event_count')):
            raise ValueError('unknown complete DAY cannot publish numeric substitutes')
        if not body['qualified'] and not reasons:raise ValueError('unqualified DAY debt reason absent')
    qualified=body is not None and body['qualified'] and not reasons
    positions_qualified=body is not None and body['positions_qualified'] and not position_reasons
    if body is None:position_reasons.append('actual_complete_day_snapshot_unavailable')
    profit=None if not qualified else float(rational(body['profit_exact']))
    if qualified and (not math.isfinite(profit) or profit.hex()!=float(rational(body['profit_exact'])).hex()):
        raise ValueError('actual DAY rational SQL projection unavailable')
    if any(getattr(module,name) is not function or not proof.matches(function) for name,function,proof in helper_holds):
        raise ValueError('actual strict DAY helper source changed')
    return dict(schema=4,kind='actual_futrend_day_v4',scope=dict(runtime_scope),day=day,
        qualified=qualified,profit_exact=body['profit_exact'] if qualified else None,
        profit_usdt=profit if qualified else None,trade_count=body['trade_count'] if qualified else None,
        position_count=body['position_count'] if positions_qualified else None,
        positions_qualified=positions_qualified,position_pending_reasons=sorted(set(position_reasons)),
        available_by_ms=available,snapshot=snapshot,pending_reasons=sorted(set(reasons)),source_refs=refs)


def read_actual_futrend_observed_day_v1(runtime_scope,day,*,connection):
    """Current committed read of a real, earlier Worker-observed subset.

    The witness clock precedes its own COMMIT. It is a Worker observation
    interval, never historical Consumer-publication/PIT availability.
    """
    import sqlite3
    from trading.funding_allocation_v3_r1 import rational
    from trading.futrend_cash_batch_plan import hash_text
    scope_sha=_scope_data(runtime_scope)
    if (type(connection) is not sqlite3.Connection or not connection.in_transaction
            or type(day) is not str or len(day)!=10
            or datetime.fromisoformat(day).strftime('%Y-%m-%d')!=day):
        raise ValueError('actual observed DAY read snapshot/calendar required')
    verify_day_coverage_schema_db(connection)
    retained=_read_retained_day_snapshot_db(connection,scope_sha,day)
    if retained is None:return None
    witness_row,witness,before,after,row,body=retained
    _validate_day_snapshot_body_data(body,row,witness_row,runtime_scope,day,after)
    _integer(witness_row[0]);_integer(row[2],0);_integer(row[5])
    hash_text(row[6]);hash_text(witness_row[3])
    for name in ('pending_reasons','position_pending_reasons'):
        values=body[name]
        if (type(values) is not list or len(values)>128
                or any(type(item) is not str or not 0<len(item.encode('utf8'))<=256 for item in values)):
            raise ValueError('bounded observed DAY pending reasons required')
    if type(body['positions_qualified']) is not bool:
        raise ValueError('actual observed DAY position profile differs')
    if body['positions_qualified']:
        _integer(body['position_count'],0)
        if body['position_pending_reasons']:raise ValueError('qualified observed DAY position debt differs')
    elif body['position_count'] is not None or not body['position_pending_reasons']:
        raise ValueError('unknown observed DAY positions cannot become numeric')
    if body['qualified']:
        _integer(body['trade_count'],0);_integer(body['event_count'],0)
        if (body['pending_reasons'] or rational(body['price_exact'])+rational(body['native_cash_exact'])
                !=rational(body['profit_exact'])):
            raise ValueError('actual observed DAY whole-body conservation differs')
    elif any(body[name] is not None for name in ('price_exact','native_cash_exact','profit_exact','trade_count','event_count')):
        raise ValueError('unknown whole DAY cannot publish numeric substitutes')
    calendar=body['calendar'];requested=os.environ.get('BOT_TIMEZONE','UTC')
    if (type(calendar) is not dict or set(calendar)!={'schema','kind','requested_timezone','effective_timezone',
            'economic_day','start_utc','end_utc'} or type(calendar['schema']) is not int or calendar['schema']!=1
            or calendar['kind']!='actual_economic_day_calendar_v1' or calendar['economic_day']!=day
            or calendar['requested_timezone']!=requested or calendar['effective_timezone']!=(requested or 'UTC')):
        raise ValueError('actual observed DAY calendar policy differs')
    measured=None if body['schema']==1 else body['measured_components']
    reasons=list(body['pending_reasons'])
    if measured is None:reasons.append('unavailable_legacy')
    return dict(schema=1,kind='actual_futrend_observed_day_read_v1',
        status='unavailable_legacy' if measured is None else measured['status'],scope=dict(runtime_scope),day=day,
        source_epoch=row[2],snapshot_id=witness_row[0],snapshot_sha256=row[6],read_witness_sha256=witness_row[3],
        worker_observed_interval_ms=[before[0],after[1]],measured_components=measured,
        pending_reasons=sorted(set(reasons)))


def _day_r1_scope_projection_data(result,cash,runtime_scope):
    """Separate the coupled scope equation from unknown individual shares.

    A later full PID inventory still owes exclusive economic scope ownership.
    This pure projection alone never authorizes the native amount for a bot.
    """
    from trading.funding_allocation_v3_r1 import OPEN,rational,pack
    if (result.get('schema')!=3 or result.get('kind')!='funding_allocation_resolution_v3'
            or result.get('scope')!=runtime_scope or OPEN!='@open'):
        raise ValueError('actual full original R1 scope result required')
    native=result['native_cash']
    if (native['status']!='input_complete' or native['event_id']!=cash['event_id']
            or native['position_id']!=cash['position_id'] or native['settle_time_ms']!=cash['settle_time_ms']
            or rational(native['exact_signed_cost'])!=rational(cash['signed_cost_exact'])):
        raise ValueError('actual original R1 native cash operands differ')
    components={row['consumer_id']:row for row in result['components']}
    if len(components)!=len(result['components']) or OPEN not in components:
        raise ValueError('actual original coupled consumer identities differ')
    known=Fraction(0);unknown=[]
    for name,row in components.items():
        if row['kind']!=('open' if name==OPEN else 'trade'):
            raise ValueError('actual original R1 consumer kind differs')
        if row['exact_cost'] is None:unknown.append(name)
        else:known+=rational(row['exact_cost'])
    residual=rational(result['unresolved']['exact_cost'])
    if (set(unknown)!=set(result['unresolved']['members'])
            or len(result['unresolved']['members'])!=len(unknown)
            or known+residual!=rational(native['exact_signed_cost'])):
        raise ValueError('actual coupled R1 known-plus-unresolved equation differs')
    status=result['status']
    if status not in ('computed_unique','ambiguous','budget_exhausted','evidence_inconsistent','policy_missing','legacy_conflict'):
        raise ValueError('actual closed original R1 status required')
    labels=[]
    if unknown:labels.append('native_r1_individual_components_unknown')
    if result['budget']['exhaustive'] is not True:labels.append('native_r1_budget_not_exhaustive')
    if result['legacy_conflicts']:labels.append('native_r1_legacy_component_conflict')
    if status!='computed_unique':labels.append('native_r1_'+status)
    # An inconsistent admissible family is not silently reclassified as mere
    # uncertainty. Other statuses retain their exact native input equation;
    # full scope ownership is a separate mandatory audit predicate.
    scope_reasons=['native_r1_evidence_inconsistent'] if status=='evidence_inconsistent' else []
    return dict(schema=1,kind='actual_original_r1_scope_equation_v1',status=status,
        exact_native_cost=native['exact_signed_cost'],resolved_exact=pack(known),unresolved_exact=pack(residual),
        unknown_consumer_ids=unknown,scope_pending_reasons=scope_reasons,
        allocation_pending_reasons=sorted(set(labels)),financial_authority=False)


def read_actual_day_native_event_data(host,*,operation_id,event_id,as_of_ms,after_admission_id=0,
        after_closed_generation=0,admission_highwater=None,_source_profile_sink=None):
    """One observed event -> genuine Cash/UID/complete R1 readback.

    A missing PID in the account endpoint is never filled by symbol/time. The
    UID/event index must yield exactly one actual R7 PID. Candidate admissions
    are examined by a real keyset; no scoped negative scan hides behind LIMIT.
    The result is coupled component DATA. The DAY audit must still prove every
    consumer's actual producer/price inventory before attributing money.
    """
    import hashlib
    import json
    import sys
    from decimal import Decimal
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_publication_sql_v1 as publication
    from core import funding_settlement_cash_sql_v2 as money
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.funding_allocation_v3_r1 import OPEN,rational
    from trading.futrend_cash_batch_plan import digest
    conn,wrapper=inventory._actor(host)
    holds,source_witness,class_witness=inventory._bindings()
    runtime_scope,scope_sha=inventory._scope(host)
    _integer(as_of_ms);_integer(after_admission_id,0);_integer(after_closed_generation,0)
    if admission_highwater is not None:_integer(admission_highwater,0)
    if type(event_id) is not str or not event_id.isascii() or not event_id.isdigit() or event_id.startswith('0'):
        raise ValueError('actual native funding event identity required')
    # These are existing original modules, not replacements for Node/R1/SQL.
    from core import futrend_allocation_native_batches_v2 as native
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading import allocation_replay_basis_v1 as replay
    from trading import funding_allocation_v3_r1 as r1
    from trading import futrend_cash_batch_plan as plan
    from trading import funding_settlement_cash_v2 as cash_data
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owners=owner_factory((sys.modules[__name__],publication,money,native,dag,replay,r1,plan,cash_data))
    _capture_day_reader_profile_v2(_source_profile_sink,owners)
    primary=None;cleanup_clear=True
    try:
        def read_start():
            publication.verify_schema23(conn)
            verify_day_coverage_schema_db(conn)
            window=inventory.read_actual_inventory_window_db(conn,runtime_scope=runtime_scope,
                operation_id=operation_id,as_of_ms=as_of_ms)
            if window is None:return None
            row=conn.execute('SELECT semantic_sha256,'
                "CASE WHEN typeof(member_body)='blob' AND length(member_body)<=4096 THEN member_body END FROM main."+inventory.MEMBERS+
                " WHERE operation_id=? AND phase='funding_second' AND member_key=?",
                (operation_id,event_id)).fetchone()
            if row is None:return None
            candidates=tuple(tuple(value) for value in conn.execute('SELECT record_id,position_id,event_sha256 '
                'FROM main.'+money.CASH+' INDEXED BY '+DAY_CASH_EVENT_INDEX+
                ' WHERE native_account_uid_sha256=? AND venue=? AND event_id=? ORDER BY record_id LIMIT 2',
                (window['completion']['native_uid_sha256'],'mexc',event_id)).fetchall())
            return window,tuple(row),candidates,read_day_source_epoch_db(conn),inventory._cookies(conn)
        initial=inventory._clean_read(conn,read_start,holds)
        if initial is None:return dict(status='inventory_event_not_available',financial_authority=False)
        window,observed,candidates,epoch,cookies=initial
        if type(observed[1]) is not bytes:raise ValueError('actual bounded funding inventory member required')
        member=json.loads(observed[1])
        if (type(member) is not dict or inventory._pack(member,4096)[0]!=observed[1]
                or member.get('semantic_sha256')!=observed[0]
                or digest({k:v for k,v in member.items() if k not in ('native_row_sha256','semantic_sha256')})!=observed[0]
                or member.get('event_id')!=event_id):
            raise ValueError('actual observed native funding member differs')
        if len(candidates)!=1:
            return dict(status='native_uid_event_cash_missing_or_conflicting',financial_authority=False)
        cash_id,pid,cash_sha=candidates[0]
        if member['native_position_id'] is not None and member['native_position_id']!=pid:
            raise ValueError('actual inventory native PID disagrees with R7 cash')
        uid=window['completion']['native_uid_sha256']
        def read_admissions():
            high=admission_highwater
            if high is None:
                end=conn.execute('SELECT admission_id FROM main.'+money.ADMISSION+
                    ' INDEXED BY '+DAY_CASH_ADMISSION_INDEX+
                    ' WHERE cash_record_id=? ORDER BY admission_id DESC LIMIT 1',(cash_id,)).fetchone()
                high=0 if end is None else end[0]
            rows=tuple(tuple(row) for row in conn.execute(
                'SELECT a.admission_id,a.source_operation_id,o.scope_sha256 FROM main.'+money.ADMISSION+
                ' a INDEXED BY '+DAY_CASH_ADMISSION_INDEX+
                ' JOIN main.futrend_funding_source_operations_v1 o ON o.operation_id=a.source_operation_id '
                'WHERE a.cash_record_id=? AND a.admission_id>? AND a.admission_id<=? ORDER BY a.admission_id LIMIT 129',
                (cash_id,after_admission_id,high)).fetchall())
            if read_day_source_epoch_db(conn)!=epoch or inventory._cookies(conn)!=cookies:
                raise ValueError('actual DAY source changed during admission seek')
            return high,rows
        admission_highwater,candidates=inventory._clean_read(conn,read_admissions,holds)
        def admission_result(*args,**kwargs):
            return dict(*args,**kwargs,admission_highwater=admission_highwater)
        chosen=next((row for row in candidates[:128] if row[2]==scope_sha),None)
        if chosen is None:
            return admission_result(status='native_scope_cash_admission_pending',financial_authority=False,
                next_admission_id=after_admission_id if not candidates else candidates[min(127,len(candidates)-1)][0],
                has_more=len(candidates)>128)
        source_operation=chosen[1]
        def read_alias():
            row=conn.execute('SELECT r.source_operation_id,r.uid_record_id,r.native_uid_sha256,r.scope_sha256,'
                'r.credential_scope_sha256,r.kind,r.available_lower_ms,r.available_by_ms,'
                "CASE WHEN typeof(r.receipt_body)='blob' AND length(r.receipt_body)<=16384 THEN r.receipt_body END,r.receipt_sha256,"
                's.facts_sha256 FROM main.'+money.UID_RECEIPT+' r JOIN main.futrend_funding_source_summaries_v1 s '
                'ON s.operation_id=r.source_operation_id AND s.final_uid_id=r.uid_record_id '
                'WHERE r.source_operation_id=?',(source_operation,)).fetchone()
            return None if row is None else tuple(row)
        alias=inventory._clean_read(conn,read_alias,holds)
        if alias is None or alias[7]>as_of_ms:
            return admission_result(status='native_scope_uid_receipt_pending',financial_authority=False,
                next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates))
        alias_body=publication._blob(alias[8],16384)
        alias_fields=('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256',
            'credential_scope_sha256','kind','available_lower_ms','available_by_ms')
        if (tuple(alias_body.get(key) for key in alias_fields)!=alias[:8]
                or alias[2]!=uid or alias[3]!=scope_sha or alias[4]!=runtime_scope['account_scope']
                or alias[5]!='existing_read_ack_v2' or alias_body.get('schema')!=2
                or alias_body.get('original_commit_ack_verified') is not False
                or alias_body.get('summary_facts_sha256')!=alias[10]
                or alias_body['clock_before'][0]!=alias[6] or alias_body['clock_after'][1]!=alias[7]
                or hashlib.sha256(alias[8]).hexdigest()!=alias[9]):
            raise ValueError('actual DAY UID/source-summary read witness differs')
        money._owner()._clock_pair(tuple(alias_body['clock_before']),tuple(alias_body['clock_after']))
        rows=publication._event_rows_data(conn,scope_sha256=scope_sha,position_id=pid,
            native_uid=uid,operation=source_operation,event_id=event_id)
        if rows['cash'] is None or rows['admission'] is None or rows['payment'] is None or not rows['receipts']:
            return admission_result(status='native_cash_source_receipt_pending',financial_authority=False,
                next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates))
        token=member['funding_json_token']
        literal=json.loads(token) if member['funding_json_kind']=='json_string' else token
        if type(literal) is not str:raise ValueError('actual original funding lexeme differs')
        native_payment=dict(event_id=event_id,settle_time_ms=member['settle_time_ms'],
            cost_usdt=str(Decimal(literal).copy_negate()))
        cash,receipt=publication._cash_receipt_data(rows,operation=source_operation,native_uid=uid,
            position_id=pid,native=native_payment)
        markets=wrapper.base.markets
        actual_market=None if type(markets) is not dict else markets.get(cash['symbol'])
        if (type(actual_market) is not dict or actual_market.get('symbol')!=cash['symbol']
                or actual_market.get('id')!=member['native_symbol']
                or member['position_type']!=1 or cash['position_type']!='LONG'
                or rows['cash'][0]!=cash_id or rows['cash'][2]!=cash_sha
                or rational(cash['signed_cost_exact'])!=rational(member['signed_cost_exact'])):
            raise ValueError('actual account event and original R7 cash operands differ')
        def read_closed_membership():
            membership=conn.execute('SELECT anchor_id FROM main.futrend_funding_source_native_anchors_v1 '
                'WHERE operation_id=?',(source_operation,)).fetchone()
            if read_day_source_epoch_db(conn)!=epoch or inventory._cookies(conn)!=cookies:
                raise ValueError('actual DAY source changed during native anchor membership read')
            return None if membership is None else membership[0]
        closed_anchor_id=inventory._clean_read(conn,read_closed_membership,holds)
        if closed_anchor_id is not None:
            closed=_read_actual_day_closed_event_data(host,conn=conn,holds=holds,runtime_scope=runtime_scope,
                anchor_id=closed_anchor_id,event_id=event_id,after_generation=after_closed_generation,
                as_of_ms=as_of_ms,window=window,cash=cash,cash_record_id=cash_id,
                cash_receipt=receipt,uid_receipt=alias,source_epoch=epoch,cookies=cookies,
                _source_profile_sink=_source_profile_sink)
            return admission_result(closed,next_admission_id=chosen[0],has_more=(
                closed.get('has_more_closed_generations') is not True
                and any(row[0]>chosen[0] for row in candidates)))
        if rows['cash'][4] is not None:
            return admission_result(status='retained_legacy_event_needs_original_allocation',
                evidence_kind='retained_legacy_pending',position_id=pid,native_event_id=event_id,
                retained_legacy_record_id=rows['cash'][4],economic_time_ms=cash['settle_time_ms'],
                cash_record_id=cash_id,native_uid_sha256=uid,financial_authority=False,
                next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates))
        if rows['head'] is None or rows['allocation_receipt'] is None:
            return admission_result(status='native_full_r1_receipt_pending',financial_authority=False,
                next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates))
        sealed,allocation_receipt=publication._full_result_data(conn,rows,cash=cash)
        result=sealed['result']
        scope_projection=_day_r1_scope_projection_data(result,cash,runtime_scope)
        available=max(window['available_by_ms'],alias[7],receipt[5],allocation_receipt[4])
        if available>as_of_ms:return admission_result(status='native_day_event_receipt_after_as_of',financial_authority=False,
            next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates))
        components={row['consumer_id']:row for row in result['components']}
        reasons=[]
        if (OPEN!='@open' or len(components)!=len(result['components']) or OPEN not in components
                or result['scope']!=runtime_scope):
            raise ValueError('actual original coupled R1 DAY component scope differs')
        if result['budget']['exhaustive'] is not True:reasons.append('native_r1_budget_not_exhaustive')
        if result['unresolved']['members'] or rational(result['unresolved']['exact_cost'])!=0:
            reasons.append('native_r1_unresolved')
        if any(row['exact_cost'] is None for row in components.values()):reasons.append('native_r1_component_unknown')
        opened=components[OPEN]['exact_cost']
        if opened is None:reasons.append('native_r1_open_unknown')
        if result['status']!='computed_unique' or result['legacy_conflicts']:
            reasons.append('native_r1_not_unique')
        def read_final():
            head=conn.execute('SELECT revision,resolution_sha256 FROM main.futrend_allocation_revisions_v4 '
                'WHERE scope_sha256=? AND position_id=? AND native_event_id=? ORDER BY revision DESC LIMIT 1',
                (scope_sha,pid,event_id)).fetchone()
            if (head is None or tuple(head)!=(rows['head'][3],rows['head'][13])
                    or read_day_source_epoch_db(conn)!=epoch or inventory._cookies(conn)!=cookies):
                raise ValueError('actual DAY final R1/epoch/schema CAS changed')
        inventory._clean_read(conn,read_final,holds)
        return admission_result(schema=1,kind='actual_full_r1_day_event_readback_v1',scope=runtime_scope,
            evidence_kind='original_claim_r1_v4',original_result_seal=list(sealed['row']),
            allocation_receipt_id=allocation_receipt[0],allocation_receipt_sha256=allocation_receipt[9],
            native_uid_sha256=uid,position_id=pid,native_event_id=event_id,cash_record_id=cash_id,
            entry_id=result['entry_id'],economic_time_ms=cash['settle_time_ms'],source_epoch=epoch,
            components=result['components'],unresolved=result['unresolved'],exhaustive=result['budget']['exhaustive'],
            signed_native_cost_exact=cash['signed_cost_exact'],available_by_ms=available,
            next_admission_id=chosen[0],has_more=any(row[0]>chosen[0] for row in candidates),
            pending_reasons=scope_projection['scope_pending_reasons'],allocation_pending_reasons=sorted(set(reasons)),
            coupled_scope_equation=scope_projection,source_operation_id=source_operation,source_refs=window['source_refs']+
                [alias[9],cash_sha,receipt[7],allocation_receipt[9],sealed['row'][4],sealed['row'][8]],
            financial_authority=False,original_commit_ack_verified=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            inventory._note(error,'DAY original child read rollback: ',failure)
            try:cleanup_clear=inventory._retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:
                cleanup_clear=False;inventory._note(error,'DAY original child retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('DAY read cleanup unconfirmed; full source POST skipped')
            domain._check_direct_owners(owners,fresh=True)
            inventory._post_sources(conn,holds,source_witness)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'DAY original event source POST: ',failure)


def _read_actual_day_closed_event_data(host,*,conn,holds,runtime_scope,anchor_id,event_id,
        after_generation,as_of_ms,window,cash,cash_record_id,cash_receipt,uid_receipt,source_epoch,cookies,
        _source_profile_sink=None):
    """One genuine Applied generation, with its original historical receipt.

    The owning DAY controller consumes this keyset in order. It retains the
    full latest evidenced R1 vector once per native event, not both a full
    vector and its correction delta. The delta is independently rederived
    here against its real previous generation solely to verify lineage.
    """
    import sys
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_native_closed_allocation_v1 as closed
    from core import futrend_native_closed_baseline_v1 as applied
    from trading import futrend_native_closed_settlement_v1 as settlement
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import canonical,digest
    from trading.funding_allocation_v3_r1 import OPEN,rational
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owners=owner_factory((closed,applied,settlement,sys.modules[__name__]))
    _capture_day_reader_profile_v2(_source_profile_sink,owners)
    primary=None
    try:
        def read():
            closed.verify_schema25_db(conn);applied.verify_applied_schema_db(conn)
            if read_day_source_epoch_db(conn)!=source_epoch or inventory._cookies(conn)!=cookies:
                raise ValueError('actual closed DAY epoch/schema changed')
            item=applied.read_next_native_closed_applied_revision_db(conn,anchor_id=anchor_id,
                native_event_id=event_id,after_generation=after_generation)
            head=conn.execute('SELECT head_revision,result_id FROM main.futrend_native_closed_allocation_heads_v1 '
                'WHERE anchor_id=? AND native_event_id=?',(anchor_id,event_id)).fetchone()
            applied_head=conn.execute('SELECT applied_generation FROM main.futrend_native_closed_applied_heads_v1 '
                'WHERE anchor_id=? AND native_event_id=?',(anchor_id,event_id)).fetchone()
            if item is None:return None,None,None,None,None
            generation=item['generation']
            fields=('anchor_id','native_event_id','applied_generation','scope_sha256','position_id',
                'closed_r1_revision','closed_result_id','original_result_root','closed_result_sha256',
                'closed_allocation_receipt_id','closed_allocation_receipt_sha256','source_available_by_ms',
                'baseline_sha256','previous_projection_sha256','projection_sha256')
            raw=conn.execute('SELECT '+','.join(fields)+' FROM main.futrend_native_closed_applied_revisions_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',
                (anchor_id,event_id,generation)).fetchone()
            previous=None if generation==1 else conn.execute('SELECT closed_result_id,closed_allocation_receipt_id,'
                'projection_sha256 FROM main.futrend_native_closed_applied_revisions_v1 '
                'WHERE anchor_id=? AND native_event_id=? AND applied_generation=?',
                (anchor_id,event_id,generation-1)).fetchone()
            cash_link=None if raw is None else conn.execute('SELECT r.cash_record_id,a.native_uid_sha256 '
                'FROM main.futrend_native_closed_allocation_results_v1 r '
                'JOIN main.futrend_native_closed_source_admissions_v1 a ON a.admission_id=r.admission_id '
                'WHERE r.result_id=?',(raw[6],)).fetchone()
            if (raw is None or head is None or applied_head is None or cash_link is None
                    or tuple(cash_link)!=(cash_record_id,window['completion']['native_uid_sha256'])):
                raise ValueError('actual closed Applied generation/cash/UID lineage missing')
            return item,tuple(raw)+(item['projection_body'],),None if previous is None else tuple(previous),tuple(head),applied_head[0]
        before=inventory._clean_read(conn,read,holds)
        item,raw,previous,head,head_generation=before
        if item is None:
            return dict(status='native_closed_applied_generation_pending',next_closed_generation=after_generation,
                financial_authority=False)
        available=item['witness_available_by_ms']
        if available is None or available>as_of_ms:
            return dict(status='native_closed_applied_witness_pending',next_closed_generation=after_generation,
                financial_authority=False)
        actual=closed.prepare_historical_native_closed_result_read_db(conn,raw[6],runtime_scope=runtime_scope,
            receipt_id=raw[9])
        if actual is None:raise ValueError('actual Applied historical allocation receipt missing')
        anchor=actual['anchor']
        baseline=applied.read_actual_native_closed_baseline(host,runtime_scope=runtime_scope,
            symbol=anchor['symbol'],entry_id=anchor['entry_id'],expected_anchor_sha256=anchor['anchor_payload_sha256'],
            native_event_id=event_id)
        if (anchor['anchor_id']!=anchor_id or anchor['position_id']!=cash['position_id']
                or actual['baseline_sha256']!=digest(baseline)
                or canonical(actual['baseline_data'])!=canonical(baseline)):
            raise ValueError('actual closed DAY baseline/source identity differs')
        validated=applied.validate_native_closed_applied_head_data(raw,baseline=baseline)
        if (actual['result_root']!=raw[7] or actual['result_sha256']!=raw[8]
                or actual['result_revision']!=raw[5] or actual['allocation_receipt_id']!=raw[9]
                or actual['available_by_ms']>raw[11] or item['projection_sha256']!=raw[14]):
            raise ValueError('actual closed DAY result/receipt generation differs')
        if previous is None:
            if raw[2]!=1 or raw[13] is not None:raise ValueError('actual first Applied generation differs')
            previous_result=baseline['original_result'];previous_available=baseline['source_available_by_ms']
        else:
            prior=closed.prepare_historical_native_closed_result_read_db(conn,previous[0],runtime_scope=runtime_scope,
                receipt_id=previous[1])
            if (prior is None or previous[2]!=raw[13] or prior['baseline_sha256']!=raw[12]
                    or canonical(prior['baseline_data'])!=canonical(baseline)):
                raise ValueError('actual previous Applied result/receipt differs')
            previous_result=prior['result'];previous_available=prior['available_by_ms']
        expected=settlement.project_native_closed_settlement_data(anchor=anchor,native=actual['native_payment'],
            current_result=actual['result'],previous_result=previous_result,original_member=baseline['original_member'],
            actual_consumer_ids=tuple(baseline['physical_consumer_ids']),
            source_available_by_ms=max(actual['available_by_ms'],baseline['source_available_by_ms'],previous_available))
        if canonical(expected,8388608)!=raw[15] or validated['projection']!=expected:
            raise ValueError('actual complete Closed25 Applied arithmetic differs')
        result=actual['result'];native=result['native_cash']
        if (native['event_id']!=event_id or native['position_id']!=cash['position_id']
                or native['settle_time_ms']!=cash['settle_time_ms'] or native['symbol']!=cash['symbol']
                or rational(native['exact_signed_cost'])!=rational(cash['signed_cost_exact'])):
            raise ValueError('actual Closed25 and observed native cash differ')
        available=max(available,window['available_by_ms'],cash_receipt[5],uid_receipt[7])
        if available>as_of_ms:
            return dict(status='native_closed_day_receipt_after_as_of',next_closed_generation=after_generation,
                financial_authority=False)
        components={row['consumer_id']:row for row in result['components']}
        if OPEN!='@open' or len(components)!=len(result['components']) or OPEN not in components:
            raise ValueError('actual Closed25 complete DAY vector differs')
        reasons=[]
        if result['budget']['exhaustive'] is not True:reasons.append('native_r1_budget_not_exhaustive')
        if result['unresolved']['members'] or rational(result['unresolved']['exact_cost'])!=0:
            reasons.append('native_r1_unresolved')
        if any(row['exact_cost'] is None for row in components.values()):reasons.append('native_r1_component_unknown')
        opened=components[OPEN]['exact_cost']
        if opened is None:reasons.append('native_r1_open_unknown')
        if result['status']!='computed_unique' or result['legacy_conflicts']:reasons.append('native_r1_not_unique')
        scope_projection=_day_r1_scope_projection_data(result,cash,runtime_scope)
        if inventory._clean_read(conn,read,holds)!=before:
            raise ValueError('actual Closed25 DAY generation changed across idle validation')
        return dict(schema=1,kind='actual_full_closed_r1_day_event_readback_v1',scope=runtime_scope,
            evidence_kind='native_closed_applied_v1',closed_result_id=raw[6],original_result_root=raw[7],
            closed_result_sha256=raw[8],allocation_receipt_id=raw[9],allocation_receipt_sha256=raw[10],
            applied_projection_sha256=raw[14],applied_source_available_by_ms=raw[11],
            native_uid_sha256=window['completion']['native_uid_sha256'],position_id=cash['position_id'],
            native_event_id=event_id,cash_record_id=cash_record_id,entry_id=result['entry_id'],
            economic_time_ms=cash['settle_time_ms'],source_epoch=source_epoch,components=result['components'],
            unresolved=result['unresolved'],exhaustive=result['budget']['exhaustive'],
            signed_native_cost_exact=cash['signed_cost_exact'],available_by_ms=available,
            pending_reasons=scope_projection['scope_pending_reasons'],allocation_pending_reasons=sorted(set(reasons)),
            coupled_scope_equation=scope_projection,source_operation_id=uid_receipt[0],
            closed_anchor_id=anchor_id,closed_generation=raw[2],
            has_more_closed_generations=raw[2]<head_generation,current_closed_head_pending=head[0]!=raw[5],
            source_refs=window['source_refs']+[uid_receipt[9],cash_receipt[7],raw[7],raw[8],raw[10],raw[14]],
            financial_authority=False,original_commit_ack_verified=False)
    except BaseException as error:
        primary=error
        raise
    finally:
        try:
            from core import futrend_cash_publication_sql_v1 as publication
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('closed DAY cleanup unconfirmed; full source POST skipped')
            domain._check_direct_owners(owners,fresh=True)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'Closed DAY original source POST: ',failure)


def read_actual_day_price_data(host,*,trade_id,as_of_ms,_source_profile_sink=None):
    """Original price receipt -> exact P+B, with native/legacy paths separate."""
    import json
    import sys
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_publication_sql_v1 as publication
    from core import native_cash_price_receipt_v4 as native_receipts
    from core import futrend_trade_receipt_sql_v1 as legacy_receipts
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import funding_evidence as evidence_owner
    from trading import position_cash_batch_evidence as legacy_evidence_owner
    from trading import funding_settlement_projection_v2 as projection_owner
    from trading.funding_allocation_v3_r1 import rational,pack
    from trading.funding_evidence import decode_funding_evidence
    from trading.futrend_cash_batch_plan import TRADE_FIELDS,canonical,digest
    _integer(trade_id);_integer(as_of_ms)
    conn,wrapper=inventory._actor(host)
    holds,source_witness,class_witness=inventory._bindings()
    scope,scope_sha=inventory._scope(host)
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owners=owner_factory((sys.modules[__name__],publication,native_receipts,legacy_receipts,
            evidence_owner,legacy_evidence_owner,projection_owner))
    _capture_day_reader_profile_v2(_source_profile_sink,owners)
    primary=None;cleanup_clear=True
    try:
        def read_start():
            publication.verify_schema23(conn);verify_day_coverage_schema_db(conn)
            size=conn.execute('SELECT '+','.join('typeof('+key+'),length(CAST('+key+' AS BLOB))'
                for key in TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
            if size is None:return None
            if (any(size[i] not in ('integer','real','text','null') for i in range(0,len(size),2))
                    or sum(0 if size[i] is None else size[i] for i in range(1,len(size),2))>16384):
                raise ValueError('actual DAY trade payload exceeds original byte bound')
            row=conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
            return tuple(row),read_day_source_epoch_db(conn),inventory._cookies(conn)
        initial=inventory._clean_read(conn,read_start,holds)
        if initial is None:return dict(status='original_trade_missing',financial_authority=False)
        row,epoch,cookies=initial;payload=dict(zip(TRADE_FIELDS,row))
        if payload['bot_name']!='FUTREND':
            return dict(status='other_original_trade_cohort',trade_id=trade_id,financial_authority=False)
        if payload['is_sim'] is not None and (type(payload['is_sim']) is not int or payload['is_sim'] not in (0,1)):
            raise ValueError('actual original simulation flag differs')
        if payload['is_sim']==1:
            return dict(status='other_original_trade_cohort',trade_id=trade_id,financial_authority=False)
        # A legacy debt retains its actual economic timestamp and original
        # payload identity. This is not a reconstructed historical receipt.
        stamp=datetime.fromisoformat(payload['sell_time'])
        if stamp.tzinfo is None:stamp=stamp.replace(tzinfo=timezone.utc)
        debt_data=dict(trade_id=trade_id,economic_time_ms=int(stamp.timestamp()*1000),
            source_epoch=epoch,payload_sha256=digest(payload),financial_authority=False)
        if type(payload['is_futures']) is not int or payload['is_futures']!=1:
            return dict(status='legacy_original_trade_mode_debt',**debt_data)
        canonical(payload,16384)
        evidence=decode_funding_evidence(payload['funding_evidence_json'])
        version=evidence.get('schema_version') if type(evidence) is dict else None
        if type(version) is not int or version not in (3,4):
            return dict(status='legacy_original_price_lineage_debt',**debt_data)
        def read_bound_scope():
            table=publication.TRADES if version==4 else legacy_receipts.FACTS
            actual=conn.execute('SELECT scope_sha256 FROM main.'+table+' WHERE trade_id=?',(trade_id,)).fetchone()
            if read_day_source_epoch_db(conn)!=epoch or inventory._cookies(conn)!=cookies:
                raise ValueError('actual DAY price scope changed')
            return None if actual is None else actual[0]
        actual_scope=inventory._clean_read(conn,read_bound_scope,holds)
        if actual_scope is not None and actual_scope!=scope_sha:
            return dict(status='other_original_trade_cohort',trade_id=trade_id,
                actual_scope_sha256=actual_scope,financial_authority=False)
        publication_prepared=(publication.prepare_retained_native_price_binding_db(conn,trade_id,scope)
            if version==4 else None)
        def read_receipt():
            if version==4:
                receipt=native_receipts.read_actual_native_v4_receipt(conn,runtime_scope=scope,
                    trade_id=trade_id,publication_prepared=publication_prepared,as_of_ms=as_of_ms)
                subject=conn.execute('SELECT entry_id,consumer_id,position_id,scope_sha256,payload_sha256 '
                    'FROM main.'+publication.TRADES+' WHERE trade_id=?',(trade_id,)).fetchone()
            else:
                receipt=legacy_receipts.read_actual_trade_receipt(conn,scope=scope,trade_id=trade_id,as_of_ms=as_of_ms)
                saved=conn.execute('SELECT payload FROM main.'+legacy_receipts.FACTS+' WHERE trade_id=?',(trade_id,)).fetchone()
                subject=None if saved is None else bytes(saved[0])
            actual=conn.execute('SELECT '+','.join(TRADE_FIELDS)+' FROM main.trades WHERE id=?',(trade_id,)).fetchone()
            if (actual is None or tuple(actual)!=row or read_day_source_epoch_db(conn)!=epoch
                    or inventory._cookies(conn)!=cookies):
                raise ValueError('actual DAY price/epoch/schema CAS changed')
            return receipt,None if subject is None else tuple(subject) if version==4 else subject
        receipt,subject=inventory._clean_read(conn,read_receipt,holds)
        if receipt is None:return dict(status='original_price_receipt_pending',**debt_data)
        projection=receipt['price_projection'] if version==4 else receipt['projection']
        price=projection['row']
        if (price is None or price['identity']!=['trade',str(trade_id)]
                or price['original_time_text']!=payload['sell_time']
                or receipt['available_by_ms']>as_of_ms
                or rational(price['pnl_exact'])!=Fraction.from_float(payload['profit_usdt'])+
                    Fraction.from_float(payload['funding_paid'])):
            raise ValueError('actual original P+B operands or receipt time differs')
        if version==4:
            if subject is None or subject[0]!=payload['entry_id'] or subject[3]!=scope_sha or subject[4]!=digest(payload):
                raise ValueError('actual native price consumer/scope binding differs')
            entry_id,consumer_id,position_id=subject[:3]
            refs=list(receipt['source_refs'].values())
        else:
            if type(subject) is not bytes or len(subject)>1048576:
                raise ValueError('actual legacy receipt body exceeds bound')
            original=json.loads(subject)
            if original['scope']!=scope or original['trade']['id']!=trade_id:
                raise ValueError('actual legacy original consumer receipt differs')
            entry_id=payload['entry_id'];consumer_id=original['consumer_id']
            # Evidence3 itself supplies its actual closed PID; no Native4
            # binding or missing legacy source is synthesized here.
            from trading.position_cash_batch_evidence import validate_position_cash_batch_evidence
            actual_evidence=validate_position_cash_batch_evidence(evidence)
            if (actual_evidence['batch']['consumer_id']!=consumer_id
                    or actual_evidence['batch']['scope_sha256']!=scope_sha
                    or actual_evidence['binding']['entry_id']!=entry_id):
                raise ValueError('actual original legacy price subject differs')
            position_id=actual_evidence['batch']['position_id'];refs=list(price['source_record_refs'])
        return dict(schema=1,kind='actual_original_price_day_readback_v1',trade_id=trade_id,
            scope=scope,entry_id=entry_id,consumer_id=consumer_id,position_id=position_id,
            evidence_version=version,economic_time_ms=price['economic_time_ms'],
            original_payload=payload,
            pnl_exact=price['pnl_exact'],actual_subtracted_B_exact=pack(Fraction.from_float(payload['funding_paid'])),
            available_by_ms=receipt['available_by_ms'],source_epoch=epoch,payload_sha256=digest(payload),
            source_refs=refs,financial_authority=False,original_commit_ack_verified=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            inventory._note(error,'DAY price child rollback: ',failure)
            try:cleanup_clear=inventory._retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:
                cleanup_clear=False;inventory._note(error,'DAY price child retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('DAY price cleanup unconfirmed; source POST skipped')
            domain._check_direct_owners(owners,fresh=True)
            inventory._post_sources(conn,holds,source_witness)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'DAY price source POST: ',failure)


def read_actual_day_producer_data(host,*,publication_sha256,as_of_ms,_source_profile_sink=None):
    """Original admitted private Activity -> real PID/physical producer DATA.

    A claim's declared PID is not used as an exchange inventory witness. This
    reads the actual Source20 roots and uses its original Activity/quantity
    validator, plus the genuine UID receipt and sealed publication coverage.
    The caller still must join the complete account position inventory and
    every local producer; one successful producer is not WholeDAY coverage.
    """
    import sys
    import hashlib
    from decimal import localcontext
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import funding_settlement_cash_sql_v2 as money
    from trading import futrend_cash_batch_plan as plan
    from trading import futrend_cash_allocation_plan_v3 as source
    from trading import position_activity_v2 as activity_owner
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.funding_allocation_v3_r1 import pack,decimal_fraction
    from trading.futrend_cash_batch_plan import digest
    from trading.futures_physical_close_pending import FIELD
    conn,wrapper=inventory._actor(host);holds,witness,classes=inventory._bindings()
    scope,scope_sha=inventory._scope(host)
    plan.hash_text(publication_sha256);_integer(as_of_ms)
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owners=owner_factory((sys.modules[__name__],publication,dag,money,plan,source,activity_owner))
    _capture_day_reader_profile_v2(_source_profile_sink,owners)
    primary=None;cleanup_clear=True
    try:
        try:prepared=publication._prepare_certified_totals_db(conn,publication_sha256)
        except publication.PublicationPending:
            # A header is published before its genuine final summary. Its
            # later summary mutation schedules a fresh read; absence is debt.
            if conn.in_transaction:raise
            return dict(status='actual_producer_completion_pending',publication_sha256=publication_sha256,
                financial_authority=False)
        data=prepared.data;header=data['header'];carrier=header['producer_row'][FIELD]
        if header['scope']!=scope or header['scope_sha256']!=scope_sha:
            raise ValueError('actual producer publication scope differs')
        def read():
            verify_day_coverage_schema_db(conn)
            publication._certified_totals_db(conn,data,prepared=prepared)
            roots=conn.execute('SELECT source_plan_version,header_root,source_facts_root,physical_set_sha256 '
                'FROM main.futrend_allocation_plans_v4 WHERE plan_sha256=?',
                (header['source_plan_sha256'],)).fetchone()
            uid=conn.execute('SELECT source_operation_id,uid_record_id,native_uid_sha256,scope_sha256,'
                'credential_scope_sha256,kind,available_lower_ms,available_by_ms,'
                "CASE WHEN typeof(receipt_body)='blob' AND length(receipt_body)<=16384 THEN receipt_body END,receipt_sha256 "
                'FROM main.'+money.UID_RECEIPT+' WHERE receipt_id=?',(header['uid_receipt_id'],)).fetchone()
            if roots is None or uid is None or uid[8] is None:
                raise ValueError('actual producer Source20/UID proof absent')
            return tuple(roots),tuple(uid),read_day_source_epoch_db(conn),inventory._cookies(conn)
        initial=inventory._clean_read(conn,read,holds)
        roots,uid,epoch,cookies=initial
        if roots[0]!=20 or roots[3]!=header['physical_set_sha256']:
            raise ValueError('actual native producer source generation differs')
        original,facts=dag._read_actual_replay_values_db(conn,(roots[1],roots[2]))
        if (original['schema']!=20 or original['scope']!=scope or original['entry_id']!=header['entry_id']
                or original['position_id']!=header['position_id']
                or original['physical_revision']!=header['physical_revision']
                or original['physical_set_sha256']!=header['physical_set_sha256']
                or original['source_windows']!=header['source_windows']):
            raise ValueError('actual original producer root/header binding differs')
        original_source={key:original[key] for key in plan.HEADER_FIELDS}
        original_source['schema']=2;original_source['header_abi_version']=original['header_abi_version']
        plan.validate_native_sequence_source_header(original_source)
        with localcontext() as context:
            context.prec=512
            plan._validate_source_common(facts,original_source,carrier['fragments'])
            native_inventory=source._native_inventory(facts['activity'],carrier,facts['entry_identity'])
        if (facts['activity']['facts_sha256']!=header['source_digests']['activity_facts_sha256']
                or facts['entry_identity']['identity_sha256']!=header['source_digests']['entry_identity_sha256']):
            raise ValueError('actual original producer Activity identity differs')
        body=publication._blob(uid[8],16384)
        fields=('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256',
            'credential_scope_sha256','kind','available_lower_ms','available_by_ms')
        if (tuple(body.get(key) for key in fields)!=uid[:8] or uid[0]!=header['source_operation_id']
                or uid[2]!=header['native_account_uid_sha256'] or uid[3]!=scope_sha
                or uid[4]!=scope['account_scope'] or uid[5]!='existing_read_ack_v2'
                or body.get('schema')!=2 or body.get('original_commit_ack_verified') is not False
                or uid[9]!=header['uid_receipt_sha256'] or hashlib.sha256(uid[8]).hexdigest()!=uid[9]
                or body['clock_before'][0]!=uid[6] or body['clock_after'][1]!=uid[7]):
            raise ValueError('actual producer UID read receipt differs')
        money._owner()._clock_pair(tuple(body['clock_before']),tuple(body['clock_after']))
        available=max(header['source_available_by_ms'],data['summary']['source_available_by_ms'],uid[7])
        if available>as_of_ms:
            return dict(status='actual_producer_receipt_after_as_of',financial_authority=False)
        if inventory._clean_read(conn,read,holds)!=initial:
            raise ValueError('actual producer publication/epoch/schema changed')
        identity=facts['entry_identity'];activity=facts['activity'];position=activity['position']
        # The complete original source and every native fill were validated
        # above. Cache only bounded consumer/physical projections and retain
        # their actual original hashes, not a second N-sized fill inventory.
        consumer_projection=[]
        deal_times={row['deal_id']:row['time_ms'][1] for row in native_inventory['deals']}
        for consumer in native_inventory['consumers']:
            projected={key:value for key,value in consumer.items() if key!='deal_ids'}
            projected['actual_native_consumer_sha256']=digest(consumer)
            projected['last_native_deal_ms']=max(deal_times[key] for key in consumer['deal_ids'])
            consumer_projection.append(projected)
        fragment_keys=('consumer_id','kind','order_id','cash_state','trade_key',
            'execution_evidence_sha256','native_fill_ms','execution_observed_interval_ms','observed_remaining_contracts')
        physical_projection=[{key:fragment[key] for key in fragment_keys} for fragment in carrier['fragments']]
        return dict(schema=1,kind='actual_source20_day_producer_readback_v1',scope=scope,
            native_uid_sha256=uid[2],entry_id=header['entry_id'],position_id=header['position_id'],
            native_symbol=identity['native_symbol'],position_type=1,publication_sha256=publication_sha256,
            physical_revision=header['physical_revision'],base_carrier_revision=header['base_carrier_revision'],
            admission_id=header['admission_id'],
            physical_set_sha256=header['physical_set_sha256'],entry_order_id=identity['order_id'],
            entry_client_order_id=identity['client_order_id'],position_created_ms=position['created_ms'],
            entry_open_ms=min(row['time_ms'][0] for row in native_inventory['deals'] if row['side']=='entry'),
            hold_contracts_exact=pack(decimal_fraction(position['hold_contracts'])),
            close_contracts_exact=pack(decimal_fraction(position['close_contracts'])),
            position_state=position['state'],position_drop=position['position_drop'],
            activity_since_ms=activity['since_ms'],activity_until_ms=activity['until_ms'],
            native_identity=native_inventory['identity'],consumers=consumer_projection,
            physical_fragments=physical_projection,source_epoch=epoch,available_by_ms=available,
            source_refs=[publication_sha256,header['source_plan_sha256'],roots[1],roots[2],uid[9]],
            financial_authority=False,original_commit_ack_verified=False)
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            inventory._note(error,'DAY producer child rollback: ',failure)
            try:cleanup_clear=inventory._retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:
                cleanup_clear=False;inventory._note(error,'DAY producer child retirement: ',cleanup)
        raise
    finally:
        try:
            if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('DAY producer cleanup unconfirmed; full source POST skipped')
            domain._check_direct_owners(owners,fresh=True);inventory._post_sources(conn,holds,witness)
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'DAY producer original source POST: ',failure)


class _ActualEntryAuditPIT:
    __slots__=('connection','thread','sources','pins','data','data_sha256','seal_owner')

    def __init__(self,connection,sources,pins,data,data_sha256,seal_owner):
        frame=sys._getframe(1)
        try:
            if (frame.f_code is not prepare_actual_entry_audit_pit_db.__code__
                    or frame.f_globals is not globals() or frame.f_locals.get('conn') is not connection):
                raise ValueError('actual original entry audit PRE required')
        finally:del frame
        for name,value in (('connection',connection),('thread',threading.current_thread()),('sources',sources),
                ('pins',pins),('data',data),('data_sha256',data_sha256),('seal_owner',seal_owner)):
            object.__setattr__(self,name,value)

    def __setattr__(self,name,value):
        raise AttributeError('actual prepared entry audit is immutable')


def read_next_actual_entry_audit_job_db(conn,*,runtime_scope):
    """One genuine existing DAY queue item, never a separate training job bank."""
    import sqlite3
    from core import futrend_day_inventory_sql_v1 as inventory
    if type(conn) is not sqlite3.Connection or not conn.in_transaction:
        raise ValueError('actual caller entry job Read-TX required')
    scope_sha=_scope_data(runtime_scope)
    row=conn.execute('SELECT fact_key,cause_epoch,body_sha256,'
        "CASE WHEN typeof(body)='blob' AND length(body)<=16384 THEN body END FROM main."+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='seal' ORDER BY fact_key LIMIT 1",(scope_sha,)).fetchone()
    if row is None:return None
    if inventory._unpack(row[3],row[2],16384)!=dict(entry_id=row[0]):
        raise ValueError('actual entry audit queue subject differs')
    return dict(entry_id=row[0],cause_epoch=row[1],job_sha256=row[2],financial_authority=False)


def prepare_actual_entry_audit_pit_db(conn,*,runtime_scope,entry_id,as_of_ms):
    """Idle real DB PRE for the one original Entry-seal/standalone PIT owner.

    This proves the current audit inventory only. It does not backdate a
    later audit, select historical R1 generations, or manufacture an ACK.
    """
    import sqlite3
    from core import database as db
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_day_schema26 as schema_owner
    from core import futrend_cash_publication_sql_v1 as publication
    from core.clock import availability_time_interval_ms
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.native_training_qualification import _origin
    if type(conn) is not sqlite3.Connection or conn.in_transaction or db.get_connection() is not conn:
        raise ValueError('actual idle original entry finance connection required')
    scope_sha=_scope_data(runtime_scope);_integer(as_of_ms)
    if type(entry_id) is not str or not 0<len(entry_id.encode('utf8'))<=256:
        raise ValueError('actual bounded entry identity required')
    sources=_prepare_day_audit_sources_data();holds=sources[0];primary=None
    seal_owner,seal_proof=_origin('core.futrend_entry_finance_seal_v1','advance_actual_entry_finance_seal_db')
    seal_identity=publication._prepare_recovery_function_identity_data(seal_owner)
    before=availability_time_interval_ms();inventory.validate_inventory_clock_data(before)
    try:
        def read():
            schema_owner.verify_futrend_day_schema26_db(conn)
            epoch=read_day_source_epoch_db(conn);cookies=inventory._cookies(conn)
            _,state=_read_day_audit_state_db(conn,scope_sha)
            entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
            pid=None if entry is None else entry.get('position_id')
            pid_row,position=(None,None) if pid is None else _read_day_audit_fact_db(conn,scope_sha,'position',pid)
            coverage=None if state is None else state['coverage']
            window=(None if coverage is None else inventory.read_actual_inventory_window_db(conn,
                runtime_scope=runtime_scope,operation_id=coverage['operation_id'],as_of_ms=as_of_ms))
            if window is not None:
                original=window['operation'];role=original['window_role']
                expected_start=window['available_by_ms'] if role=='baseline' else original['baseline_read_upper_ms']
                expected_end=(window['available_by_ms'] if role=='baseline' else original['until_ms']
                    if role=='forward' else original['forward_until_ms'])
                if (coverage['native_uid_sha256']!=window['completion']['native_uid_sha256']
                        or coverage['source_refs']!=window['source_refs']
                        or coverage['available_by_ms']!=window['available_by_ms']
                        or (coverage['covered_from_ms'],coverage['covered_until_ms'])!=(expected_start,expected_end)):
                    raise ValueError('actual baseline/UID/window witness differs from audit coverage')
                if position is not None and position['operation_id']==window['operation_id']:
                    for phase in ('history_second','open_second'):
                        member=conn.execute('SELECT CASE WHEN typeof(member_body)=\'blob\' '
                            'AND length(member_body)<=4096 THEN member_body END FROM main.'+inventory.MEMBERS+
                            ' WHERE operation_id=? AND phase=? AND member_key=?',
                            (window['operation_id'],phase,pid)).fetchone()
                        observation=position['observations'].get(phase)
                        if ((member is None)!=(observation is None)
                                or member is not None and inventory._pack(observation,4096)[0]!=member[0]):
                            raise ValueError('actual PID observation differs from its original inventory member')
            pending=any(conn.execute('SELECT 1 FROM main.'+DAY_AUDIT_WORK+
                ' WHERE scope_sha256=? AND fact_kind=? LIMIT 1',(scope_sha,kind)).fetchone() is not None
                for kind in ('entry','event','price','producer','seal_subjects'))
            high=None if pid is None else conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
                "AND fact_kind='event' ORDER BY fact_key DESC LIMIT 1",(scope_sha,pid)).fetchone()
            return epoch,cookies,state,entry_row,entry,pid_row,position,pending,None if high is None else high[0],window
        epoch,cookies,state,entry_row,entry,pid_row,position,pending,high,window=inventory._clean_read(conn,read,holds)
        after=availability_time_interval_ms();earlier=inventory.validate_inventory_clock_data(before)
        observed=inventory.validate_inventory_clock_data(after)
        if observed[0]<earlier[0] or observed[1]<earlier[1]:raise ValueError('actual entry audit read clock regressed')
        reasons=[];coverage=None if state is None else state['coverage']
        if state is None or state['change_cursor']!=epoch or pending:
            reasons.append('actual_entry_audit_source_pass_incomplete')
        if entry is None:reasons.append('actual_entry_price_quantity_projection_missing')
        elif not entry['price_quantity_complete']:reasons.extend(entry['pending_reasons'])
        if coverage is None:reasons.append('actual_uid_inventory_coverage_missing')
        elif window is None:reasons.append('actual_original_inventory_read_witness_unavailable')
        elif coverage['available_by_ms']>as_of_ms:reasons.append('actual_inventory_read_available_after_cutoff')
        elif not coverage['qualified']:reasons.extend(coverage['pending_reasons'])
        if position is None:reasons.append('actual_complete_native_pid_inventory_missing')
        elif coverage is not None:
            status=_day_pid_ownership_data(position,coverage['operation_id'],coverage['native_uid_sha256'])
            reasons.extend(status['pending_reasons'])
        count=None if position is None else position['event_count']
        if count is not None and ((count==0)!=(high is None)):
            raise ValueError('actual native event counter/keyset endpoint differs')
        if entry is not None:
            if entry['available_by_ms'] is None or entry['available_by_ms']>as_of_ms:
                reasons.append('actual_entry_projection_available_after_cutoff')
            if (coverage is not None and (entry['entry_open_ms'] is None or entry['terminal_fill_ms'] is None
                    or coverage['covered_from_ms']>entry['entry_open_ms']
                    or coverage['covered_until_ms']<entry['terminal_fill_ms'])):
                reasons.append('actual_entry_economic_window_not_fully_observed')
        data=dict(schema=1,kind='actual_entry_audit_pit_prepared_data_v1',scope=dict(runtime_scope),
            entry_id=entry_id,position_id=None if entry is None else entry['position_id'],as_of_ms=as_of_ms,
            audit_complete=not reasons,entry_inventory_complete=False,
            entry_projection=entry,position_projection=position,coverage=coverage,inventory_window=window,
            source_epoch=epoch,entry_projection_sha256=None if entry_row is None else entry_row[-2],
            event_revision=None if position is None else position['event_revision'],
            event_inventory=dict(order='native_event_id_lexicographic_v1',event_count=count,pass_highwater=high),
            economic_window=dict(entry_open_ms=None if entry is None else entry['entry_open_ms'],
                terminal_fill_ms=None if entry is None else entry['terminal_fill_ms'],
                covered_until_ms=None if coverage is None else coverage['covered_until_ms']),
            data_read_clock_before=before,data_read_clock_after=after,data_read_available_by_ms=observed[1],
            historical_generation_revalidation_required=True,pending_reasons=sorted(set(reasons)),
            financial_authority=False,original_commit_ack_verified=False)
        raw,sha=inventory._pack(data,262144)
        pins=(scope_sha,entry_id,data['position_id'],epoch,cookies,
            None if entry_row is None else (entry_row[0],entry_row[-2]),
            None if pid_row is None else (pid_row[0],pid_row[-2]),high,count)
        if not seal_proof.matches(seal_owner):raise ValueError('actual entry seal owner changed during PRE')
        result=_ActualEntryAuditPIT(conn,sources,pins,raw,sha,(seal_owner,seal_identity))
        inventory._clean_read(conn,lambda:assert_actual_entry_audit_pit_db(conn,prepared=result),holds)
        return result
    except BaseException as error:primary=error;raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('entry audit PRE cleanup unconfirmed; source POST skipped')
            _assert_day_audit_sources_data(sources);domain._check_direct_owners(sources[3],fresh=True)
            inventory._post_sources(conn,holds,sources[1])
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'Entry audit PRE source POST: ',failure)


def entry_audit_prepared_data(prepared):
    from core import futrend_day_inventory_sql_v1 as inventory
    if (type(prepared) is not _ActualEntryAuditPIT or prepared.thread is not threading.current_thread()
            or prepared.connection.in_transaction):
        raise ValueError('actual idle thread-bound entry audit PRE required')
    return inventory._unpack(prepared.data,prepared.data_sha256,262144)


def assert_actual_entry_audit_pit_db(conn,*,prepared):
    """Only actual PK/hash/revision/epoch/cookie comparisons in final Read/TX."""
    import sqlite3
    from core import futrend_day_inventory_sql_v1 as inventory
    if (type(conn) is not sqlite3.Connection or not conn.in_transaction
            or type(prepared) is not _ActualEntryAuditPIT or prepared.connection is not conn
            or prepared.thread is not threading.current_thread()):
        raise ValueError('actual prepared entry audit Read-TX required')
    _assert_day_audit_sources_data(prepared.sources)
    scope_sha,entry_id,pid,epoch,cookies,entry_pin,pid_pin,high,count=prepared.pins
    if inventory._cookies(conn)!=cookies or read_day_source_epoch_db(conn)!=epoch:
        raise ValueError('actual entry inventory schema/source epoch changed')
    for kind,key,expected in (('entry',entry_id,entry_pin),('position',pid,pid_pin)):
        row=None if key is None else conn.execute('SELECT revision,body_sha256 FROM main.'+DAY_AUDIT_FACTS+
            ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key)).fetchone()
        if (None if row is None else tuple(row))!=expected:
            raise ValueError('actual entry/whole-PID audit scalar CAS changed')
    return True


def read_actual_entry_audit_event_page_db(conn,*,prepared,after_event_id=None,limit=128):
    """All examined PID rows advance the cursor; no historical head substitution."""
    from core import futrend_day_inventory_sql_v1 as inventory
    if type(limit) is not int or not 1<=limit<=128:
        raise ValueError('actual bounded entry event page required')
    if after_event_id is not None and (type(after_event_id) is not str or not 0<len(after_event_id)<=256):
        raise ValueError('actual native event cursor required')
    assert_actual_entry_audit_pit_db(conn,prepared=prepared)
    scope_sha,entry_id,pid,epoch,cookies,entry_pin,pid_pin,high,count=prepared.pins
    rows=[] if high is None or pid is None else conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
        "AND fact_kind='event' AND fact_key>? AND fact_key<=? ORDER BY fact_key LIMIT ?",
        (scope_sha,pid,after_event_id or '',high,limit+1)).fetchall()
    values=[]
    for (event_id,) in rows[:limit]:
        row,value=_read_day_audit_fact_db(conn,scope_sha,'event',event_id)
        if value.get('position_id')!=pid or value.get('event_counted_pid')!=pid:
            raise ValueError('actual counted PID event membership differs')
        values.append(dict(event_id=event_id,cache_revision=row[0],cache_sha256=row[-2],
            evidence_kind=value.get('evidence_kind','unqualified_native_event'),
            available_by_ms=value.get('available_by_ms'),
            inventory_first_available_by_ms=value['inventory_first_available_by_ms'],
            first_inventory_operation_id=value['first_inventory_operation_id'],event=value))
    assert_actual_entry_audit_pit_db(conn,prepared=prepared)
    return dict(schema=1,kind='actual_entry_audit_event_page_v1',entry_id=entry_id,position_id=pid,
        source_epoch=epoch,pass_highwater=high,expected_event_count=count,rows=values,
        next_event_id=after_event_id if not values else values[-1]['event_id'],has_more=len(rows)>limit,
        entry_inventory_complete=False,financial_authority=False)


def clear_actual_entry_audit_job_db(conn,*,prepared,job_sha256):
    """Clear only this real queue item in the original seal's witness TX."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_entry_finance_seal_v1 as seal
    assert_actual_entry_audit_pit_db(conn,prepared=prepared)
    owner,identity=prepared.seal_owner
    inventory._identity(((sys.modules[owner.__module__],owner.__name__,owner,identity[1],identity[2],
        identity[3],identity[4],identity[5],None,identity),))
    if seal.advance_actual_entry_finance_seal_db is not owner:
        raise ValueError('actual entry seal controller identity changed')
    frame=sys._getframe(1)
    try:
        found=False
        for _ in range(8):
            if frame is None:break
            if frame.f_code is owner.__code__ and frame.f_globals is owner.__globals__:
                found=frame.f_locals.get('conn') is conn;break
            frame=frame.f_back
        if not found:raise ValueError('actual original entry witness controller required')
    finally:del frame
    scope_sha,entry_id=prepared.pins[:2]
    row=conn.execute('SELECT body_sha256 FROM main.'+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='seal' AND fact_key=?",(scope_sha,entry_id)).fetchone()
    if row is None or row[0]!=job_sha256:raise ValueError('actual entry audit completion job changed')
    conn.execute('DELETE FROM main.'+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='seal' AND fact_key=?",(scope_sha,entry_id))
    if conn.execute('SELECT changes()').fetchone()[0]!=1:raise ValueError('actual entry audit queue CAS failed')


def _prepare_day_audit_sources_data():
    """Whole original DAY source PRE, with finite identities for its SQL step."""
    import types
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_publication_sql_v1 as publication
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import funding_allocation_v3_r1 as r1_owner
    from trading import original_position_identity as identity_owner
    from core import futrend_day_schema26 as schema_owner
    holds,witness,cls=inventory._bindings()
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owner=owner_factory((sys.modules[__name__],r1_owner,identity_owner,schema_owner))
    functions=tuple((sys.modules[__name__],name,fn,fn.__code__,fn.__globals__,fn.__defaults__,
        fn.__kwdefaults__,fn.__closure__,None,publication._prepare_recovery_function_identity_data(fn))
        for name,fn in vars(sys.modules[__name__]).items()
        if type(fn) is types.FunctionType and fn.__module__==__name__)
    constants=tuple((name,value) for name,value in globals().items() if name.isupper())
    if any(type(value) not in (str,tuple) or type(value) is tuple and
            (len(value)>64 or any(type(item) is not str or len(item)>256 for item in value))
            or type(value) is str and len(value)>256 for name,value in constants):
        raise ValueError('actual bounded DAY SQL constant profile differs')
    return holds,witness,cls,owner,functions,constants


def _assert_day_audit_sources_data(prepared):
    """Only previously bound object/code/default/cell identities; no hashing."""
    from core import futrend_day_inventory_sql_v1 as inventory
    holds,witness,cls,owner,functions,constants=prepared
    inventory._identity(holds+functions,cls)
    for name,value in constants:
        if globals().get(name) is not value:
            raise ValueError('actual DAY SQL constant identity changed')


def _read_day_audit_state_db(conn,scope_sha):
    from core import futrend_day_inventory_sql_v1 as inventory
    size=conn.execute('SELECT typeof(body),length(body) FROM main.'+DAY_AUDIT_STATE+
        ' WHERE scope_sha256=?',(scope_sha,)).fetchone()
    if size is None:return None,None
    if size[0]!='blob' or not 0<size[1]<=16384:
        raise ValueError('actual DAY audit cursor exceeds bound')
    row=tuple(conn.execute('SELECT revision,body_sha256,body FROM main.'+DAY_AUDIT_STATE+
        ' WHERE scope_sha256=?',(scope_sha,)).fetchone())
    return row,inventory._unpack(row[2],row[1],16384)


def _read_day_audit_fact_db(conn,scope_sha,kind,key):
    from core import futrend_day_inventory_sql_v1 as inventory
    sizes=conn.execute('SELECT typeof(body),length(body) FROM main.'+DAY_AUDIT_FACTS+
        ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key)).fetchone()
    if sizes is None:return None,None
    if sizes[0]!='blob' or not 0<sizes[1]<=524288:
        raise ValueError('actual DAY retained source projection exceeds bound')
    row=tuple(conn.execute('SELECT revision,source_epoch,position_id,entry_id,consumer_id,economic_day,body_sha256,body '
        'FROM main.'+DAY_AUDIT_FACTS+' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',
        (scope_sha,kind,key)).fetchone())
    return row,_day_cached_projection_data(row[-1],row[-2])


def _commit_day_audit_step_db(host,conn,context):
    """One prepared bounded cache/cursor step, not a financial authority API."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_cash_publication_sql_v1 as publication
    frame=sys._getframe(1)
    try:
        if (frame.f_code not in (advance_actual_day_audit_db.__code__,_advance_actual_day_audit_v1_db.__code__)
                or frame.f_globals is not globals()
                or frame.f_locals.get('host') is not host or frame.f_locals.get('conn') is not conn
                or frame.f_locals.get('context') is not context):
            raise ValueError('actual original DAY audit controller required')
    finally:del frame
    if conn.in_transaction:raise ValueError('DAY cache step requires actual idle connection')
    scope_sha=context['scope_sha256'];state=context['state_row'];prepared=context['sources']
    holds=prepared[0];primary=None;cleanup_clear=True
    _day_turn_budget_v2_data(context)
    if any(len(context[key])>128 for key in ('work','facts','totals')):
        raise ValueError('bounded actual DAY cache step required')
    try:
        conn.execute('BEGIN IMMEDIATE');_assert_day_audit_sources_data(prepared)
        if context.get('catalog_owners') is not None:
            from trading import allocation_domain_equivalence_v1 as domain
            domain._check_direct_owners(context['catalog_owners'],fresh=True)
        current=conn.execute('SELECT revision,body_sha256 FROM main.'+DAY_AUDIT_STATE+
            ' WHERE scope_sha256=?',(scope_sha,)).fetchone()
        if (inventory._cookies(conn)!=context['cookies'] or read_day_source_epoch_db(conn)!=context['source_epoch']
                or (None if current is None else tuple(current))!=(None if state is None else state[:2])):
            raise ValueError('actual DAY audit cursor/source/schema CAS changed')
        for page in context.get('nodes',()):
            from core import futrend_allocation_dag_sql_v1 as dag
            dag._stage_replay_node_page_db(conn,page)
        for kind,key,old,new in context['facts']:
            current=conn.execute('SELECT revision,body_sha256 FROM main.'+DAY_AUDIT_FACTS+
                ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key)).fetchone()
            if (None if current is None else tuple(current))!=(None if old is None else (old[0],old[-2])):
                raise ValueError('actual DAY retained source cache CAS changed')
            columns='revision,source_epoch,position_id,entry_id,consumer_id,economic_day,body_sha256,body'
            values=new
            if context.get('v2') is True:
                projection=_day_cached_projection_data(new[-1],new[-2]);meta=projection['_day_component_v2']
                funding=meta['native_inputs'].get('funding_second') if kind=='event' else None
                extra=(None,None,None,None) if funding is None else (funding['native_uid_sha256'],
                    funding['economic_time_ms'],meta['ledger_generation'],funding['semantic_sha256'])
                columns+=',native_uid_sha256,native_economic_time_ms,native_input_generation,native_semantic_sha256'
                values+=extra
            if old is None:
                conn.execute('INSERT INTO main.'+DAY_AUDIT_FACTS+'(scope_sha256,fact_kind,fact_key,'+columns+
                    ') VALUES('+','.join('?' for _ in range(len(values)+3))+')',(scope_sha,kind,key)+values)
            else:
                conn.execute('UPDATE main.'+DAY_AUDIT_FACTS+' SET '+','.join(name+'=?' for name in columns.split(','))+
                    ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',values+(scope_sha,kind,key))
        for day,old,new in context['totals']:
            current=conn.execute('SELECT revision,body_sha256 FROM main.'+DAY_AUDIT_TOTALS+
                ' WHERE scope_sha256=? AND economic_day=?',(scope_sha,day)).fetchone()
            if (None if current is None else tuple(current))!=(None if old is None else old[:2]):
                raise ValueError('actual DAY incremental sum CAS changed')
            if old is None:conn.execute('INSERT INTO main.'+DAY_AUDIT_TOTALS+' VALUES(?,?,?,?,?)',(scope_sha,day)+new)
            else:conn.execute('UPDATE main.'+DAY_AUDIT_TOTALS+
                ' SET revision=?,body_sha256=?,body=? WHERE scope_sha256=? AND economic_day=?',new+(scope_sha,day))
        for kind,key,old,new in context['work']:
            current=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
                ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key)).fetchone()
            if (None if current is None else tuple(current))!=(None if old is None else old[:4]):
                raise ValueError('actual DAY dirty-work CAS changed')
            if new is None:
                conn.execute('DELETE FROM main.'+DAY_AUDIT_WORK+
                    ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(scope_sha,kind,key))
            elif old is None:conn.execute('INSERT INTO main.'+DAY_AUDIT_WORK+' VALUES(?,?,?,?,?,?,?)',(scope_sha,kind,key)+new)
            else:conn.execute('UPDATE main.'+DAY_AUDIT_WORK+
                ' SET cause_epoch=?,operation_id=?,body_sha256=?,body=? WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',
                new+(scope_sha,kind,key))
        snapshot=context.get('snapshot_insert')
        if snapshot is not None:
            present=conn.execute('SELECT snapshot_id FROM main.'+DAY_SNAPSHOTS+
                ' INDEXED BY idx_futrend_day_snapshot_identity_v1 WHERE scope_sha256=? AND economic_day=? '
                'AND source_epoch=? AND snapshot_sha256=?',(snapshot[0],snapshot[1],snapshot[2],snapshot[6])).fetchone()
            if present is None:
                conn.execute('INSERT INTO main.'+DAY_SNAPSHOTS+'(scope_sha256,economic_day,source_epoch,'
                    'covered_from_ms,covered_until_ms,source_available_by_ms,snapshot_sha256,snapshot_body) '
                    'VALUES(?,?,?,?,?,?,?,?)',snapshot)
        witness=context.get('snapshot_witness')
        if witness is not None:
            actual=conn.execute('SELECT scope_sha256,economic_day,source_epoch,snapshot_sha256 FROM main.'+
                DAY_SNAPSHOTS+' WHERE snapshot_id=?',(witness[0],)).fetchone()
            if actual is None or tuple(actual)!=(scope_sha,witness[2],context['source_epoch'],witness[3]):
                raise ValueError('actual DAY read witness snapshot CAS differs')
            present=conn.execute('SELECT snapshot_sha256 FROM main.'+DAY_SNAPSHOT_WITNESSES+
                ' WHERE snapshot_id=?',(witness[0],)).fetchone()
            if present is None:
                conn.execute('INSERT INTO main.'+DAY_SNAPSHOT_WITNESSES+' VALUES(?,?,?,?,?,?,?)',witness)
            elif present[0]!=witness[3]:raise ValueError('actual immutable DAY witness differs')
        new=context['next_state']
        if state is None:conn.execute('INSERT INTO main.'+DAY_AUDIT_STATE+' VALUES(?,?,?,?)',(scope_sha,)+new)
        else:conn.execute('UPDATE main.'+DAY_AUDIT_STATE+
            ' SET revision=?,body_sha256=?,body=? WHERE scope_sha256=?',new+(scope_sha,))
        _assert_day_audit_sources_data(prepared)
        if inventory._cookies(conn)!=context['cookies']:raise ValueError('actual DAY cache schema changed')
        if context.get('catalog_owners') is not None:
            domain._check_direct_owners(context['catalog_owners'],fresh=True)
        conn.commit()
    except BaseException as error:
        primary=error
        try:
            if conn.in_transaction:conn.rollback()
        except BaseException as failure:
            inventory._note(error,'DAY cache rollback: ',failure)
            try:cleanup_clear=inventory._retire_inventory_connection_db(conn,error,holds)
            except BaseException as cleanup:cleanup_clear=False;inventory._note(error,'DAY cache retirement: ',cleanup)
        raise
    finally:
        if not cleanup_clear or not publication._native_source_post_cleanup_clear(conn):
            failure=RuntimeError('DAY cache connection cleanup unconfirmed')
            if primary is None:raise failure
            inventory._note(primary,'DAY cache cleanup: ',failure)


def _day_audit_calendar_data(stamp_ms, *, requested_timezone=None):
    """Build the canonical calendar for the configured or recorded timezone."""
    from zoneinfo import ZoneInfo
    _integer(stamp_ms)
    requested=os.environ.get('BOT_TIMEZONE','UTC') if requested_timezone is None else requested_timezone
    effective=requested or 'UTC'
    zone=ZoneInfo(effective)
    stamp=datetime(1970,1,1,tzinfo=timezone.utc)+timedelta(milliseconds=stamp_ms)
    local=stamp.astimezone(zone)
    start=datetime(local.year,local.month,local.day,tzinfo=zone)
    end=start+timedelta(days=1)
    return dict(schema=1,kind='actual_economic_day_calendar_v1',requested_timezone=requested,
        effective_timezone=effective,economic_day=local.strftime('%Y-%m-%d'),
        start_utc=start.astimezone(timezone.utc).isoformat(),end_utc=end.astimezone(timezone.utc).isoformat())


def _queue_day_audit_work_data(conn,context,kind,key,body,operation=None):
    """Prepare one concrete original-source refresh before the cache writer."""
    from core import futrend_day_inventory_sql_v1 as inventory
    if kind not in ('price','event','producer','order','position','subject','entry','day','seal','seal_subjects'):
        raise ValueError('actual closed DAY source refresh kind required')
    if type(key) is not str or not 0<len(key.encode('utf8'))<=256:
        raise ValueError('actual bounded DAY source identity required')
    staged=next((item for item in context['work'] if item[0:2]==(kind,key)),None)
    if staged is not None:
        if context.get('v2') is not True:return
        raw,sha=inventory._pack(body,16384)
        context['work'].remove(staged)
        context['work'].append((kind,key,staged[2],(context['source_epoch'],operation,sha,raw)))
        _day_turn_budget_v2_data(context)
        return
    row=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
        ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(context['scope_sha256'],kind,key)).fetchone()
    old=None if row is None else tuple(row)
    if old is not None:inventory._unpack(old[3],old[2],16384)
    raw,sha=inventory._pack(body,16384)
    context['work'].append((kind,key,old,(context['source_epoch'],operation,sha,raw)))
    _day_turn_budget_v2_data(context)


def _prepare_day_audit_fact_data(conn,context,kind,key,value):
    """Retain the actual reader output, separately from eventual qualification."""
    from core import futrend_day_inventory_sql_v1 as inventory
    prior=next((item for item in context['facts'] if item[0:2]==(kind,key)),None)
    if prior is None:old,previous=_read_day_audit_fact_db(conn,context['scope_sha256'],kind,key)
    else:
        old=prior[2];previous=_day_cached_projection_data(prior[3][-1],prior[3][-2])
    if type(value) is not dict or value.get('financial_authority') is not False:
        raise ValueError('actual original reader DATA projection required')
    stamp=value.get('economic_time_ms')
    day=None if stamp is None else _day_audit_calendar_data(stamp)['economic_day']
    stored=(_prepare_day_component_envelope_v2(conn,context,kind,key,value,previous)
        if context.get('v2') is True else value)
    raw,sha=inventory._pack(stored,524288 if context.get('v2') is True else 262144)
    row=(0 if old is None else old[0]+1,context['source_epoch'],value.get('position_id'),
        value.get('entry_id'),value.get('consumer_id'),day,sha,raw)
    if prior is not None:context['facts'].remove(prior)
    context['facts'].append((kind,key,old,row))
    if kind in ('price','event','entry'):
        _prepare_day_total_delta_data(conn,context,kind,previous,value)
        if kind in ('price','event'):
            for sign,item in ((-1,previous),(1,value)):
                if (item is not None and item.get('economic_time_ms') is None
                        and item.get('status')!='other_original_trade_cohort'):
                    context['audit_state']['undated_financial_debt']+=sign
        if context['audit_state']['undated_financial_debt']<0:
            raise ValueError('actual undated financial debt count differs')
    _day_turn_budget_v2_data(context)
    return previous


def _day_fact_contribution_data(kind,value):
    """One already qualified component, or an explicit dated debt."""
    from trading.funding_allocation_v3_r1 import rational
    if value is None or value.get('status')=='other_original_trade_cohort':return None
    stamp=value.get('economic_time_ms')
    if stamp is None:return None
    day=_day_audit_calendar_data(stamp)['economic_day']
    if kind=='price':
        known=value.get('kind')=='actual_original_price_day_readback_v1'
        amount=rational(value['pnl_exact']) if known else None
    elif kind=='event':
        known=value.get('scope_cash_qualified') is True
        amount=-rational(value['signed_native_cost_exact']) if known else None
    elif kind=='entry':
        if value.get('position_count_eligible') is True:amount=Fraction(1)
        elif value.get('position_count_pending') is True:amount=None
        else:return None
    else:raise ValueError('actual DAY contribution kind differs')
    return day,amount


def _prepare_day_total_delta_data(conn,context,kind,previous,value):
    """Replace exactly one cached contribution; never rescan day history."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.funding_allocation_v3_r1 import rational,pack
    for direction,item in ((-1,previous),(1,value)):
        component=_day_fact_contribution_data(kind,item)
        if component is None:continue
        day,amount=component
        staged=next((row for row in context['totals'] if row[0]==day),None)
        if staged is None:
            size=conn.execute('SELECT typeof(body),length(body) FROM main.'+DAY_AUDIT_TOTALS+
                ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
            if size is not None and (size[0]!='blob' or not 0<size[1]<=16384):
                raise ValueError('actual DAY accumulator allocation bound differs')
            saved=conn.execute('SELECT revision,body_sha256,body FROM main.'+DAY_AUDIT_TOTALS+
                ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
            old=None if saved is None else tuple(saved)
            body=(dict(schema=1,kind='actual_incremental_day_components_v1',day=day,
                price_exact=pack(Fraction(0)),native_cash_exact=pack(Fraction(0)),
                trade_count=0,event_count=0,position_count=0,price_debt_count=0,event_debt_count=0,
                position_debt_count=0,source_available_by_ms=0,latest_economic_time_ms=0)
                if old is None else inventory._unpack(old[2],old[1],16384))
        else:
            old=staged[1];body=inventory._unpack(staged[2][2],staged[2][1],16384)
            context['totals'].remove(staged)
        if body.get('kind')!='actual_incremental_day_components_v1' or body.get('day')!=day:
            raise ValueError('actual DAY accumulator identity differs')
        count='trade_count' if kind=='price' else 'event_count' if kind=='event' else 'position_count'
        debt='price_debt_count' if kind=='price' else 'event_debt_count' if kind=='event' else 'position_debt_count'
        field='price_exact' if kind=='price' else 'native_cash_exact'
        if kind!='entry' or amount is not None:body[count]+=direction
        if amount is None:body[debt]+=direction
        elif kind!='entry':body[field]=pack(rational(body[field])+direction*amount)
        observed=item.get('available_by_ms')
        body['latest_economic_time_ms']=max(body['latest_economic_time_ms'],item['economic_time_ms'])
        if observed is not None:
            _integer(observed);body['source_available_by_ms']=max(body['source_available_by_ms'],observed)
        if any(type(body[key]) is not int or body[key]<0 for key in
                ('trade_count','event_count','position_count','price_debt_count','event_debt_count','position_debt_count')):
            raise ValueError('actual DAY accumulator conservation differs')
        raw,sha=inventory._pack(body,16384)
        context['totals'].append((day,old,(0 if old is None else old[0]+1,sha,raw)))
        _queue_day_audit_work_data(conn,context,'day',day,dict(day=day))


def _day_pid_ownership_data(value,operation_id,native_uid):
    """Entire real PID quantity, independent of ambiguous internal R1 splits."""
    from trading.funding_allocation_v3_r1 import rational
    reasons=[];actual=None
    if value is None:return dict(qualified=False,pending_reasons=['actual_native_pid_inventory_missing'])
    observations=value['observations']
    if value['operation_id']!=operation_id or value['native_uid_sha256']!=native_uid:
        reasons.append('actual_native_pid_window_or_uid_differs')
    for phase in ('history_second','open_second'):
        row=observations.get(phase)
        if row is None:continue
        if actual is not None and any(actual[key]!=row[key] for key in
                ('position_id','native_symbol','position_type','hold_contracts_exact','close_contracts_exact')):
            reasons.append('actual_native_pid_cross_endpoint_quantity_differs')
        actual=row
    if actual is None:reasons.append('actual_native_pid_observation_missing')
    else:
        if actual['position_type']!=1 or actual['position_drop'] is not False:
            reasons.append('actual_native_pid_long_or_airdrop_provenance_debt')
        total=rational(actual['hold_contracts_exact'])+rational(actual['close_contracts_exact'])
        if total<=0 or rational(value['scope_order_quantity_exact'])!=total:
            reasons.append('actual_pid_full_scope_order_quantity_unproved')
    return dict(qualified=not reasons,pending_reasons=sorted(set(reasons)))


def _day_pid_closed_before_baseline_data(value,operation_id,baseline_read_upper_ms):
    """A real old CLOSED observation isolates historical debt, not ownership.

    It cannot qualify a cash event: the event reader always demands the full
    actual PID ownership equation independently, even for this old PID.
    """
    from trading.funding_allocation_v3_r1 import rational
    if value is None or value['operation_id']!=operation_id:return False
    row=value['observations'].get('history_second')
    return (row is not None and 'open_second' not in value['observations'] and row['state']==3
        and rational(row['hold_contracts_exact'])==0 and row['updated_ms']<baseline_read_upper_ms)


def _qualify_day_event_scope_data(conn,context,value):
    """Do not turn within-scope allocation uncertainty into unknown account cash."""
    result=dict(value);reasons=list(value.get('pending_reasons',()))
    pid=value.get('position_id');operation=value.get('inventory_operation_id')
    if pid is None:reasons.append('actual_event_native_pid_unavailable')
    else:
        _,position=_read_day_audit_fact_db(conn,context['scope_sha256'],'position',pid)
        uid=value.get('native_uid_sha256')
        if uid is None and position is not None:uid=position['native_uid_sha256']
        status=_day_pid_ownership_data(position,operation,uid)
        reasons.extend(status['pending_reasons'])
    if value.get('coupled_scope_equation') is None:reasons.append('actual_coupled_scope_conservation_unavailable')
    if value.get('current_closed_head_pending') is True:reasons.append('actual_current_closed_generation_unwitnessed')
    if value.get('signed_native_cost_exact') is None:reasons.append('actual_signed_native_cash_unavailable')
    result['scope_cash_qualified']=not reasons
    result['scope_cash_pending_reasons']=sorted(set(reasons))
    return result


def _complete_entry_physical_quantity_data(members, original_quantity_exact):
    """Closed quantity DATA, never a producer/receipt/flat-anchor issuer.

    Full denotes the original exit intent; an underfilled full may precede the
    final full. Only the complete ordered positive set exhausting the original
    quantity is terminal. Margin/source/receipt/anchor gates remain with callers.
    """
    from trading.funding_allocation_v3_r1 import rational
    if type(members) is not list or not 1<=len(members)<=128:return False
    remaining=rational(original_quantity_exact)
    if remaining<=0:return False
    consumers=set();trades=set()
    for index,member in enumerate(members):
        if (type(member) is not dict or type(member.get('kind')) is not str
                or member['kind'] not in ('partial','full')
                or type(member.get('consumer_id')) is not str or not member['consumer_id']
                or type(member.get('trade_id')) is not int or member['trade_id']<=0
                or member['consumer_id'] in consumers or member['trade_id'] in trades):return False
        quantity=rational(member['quantity_exact'])
        if quantity<=0 or quantity>remaining:return False
        remaining-=quantity;consumers.add(member['consumer_id']);trades.add(member['trade_id'])
        if remaining==0 and index+1<len(members):return False
    return remaining==0 and members[-1]['kind']=='full'


def _prepare_day_entry_projection_db(conn,context,entry_id):
    """Bounded true producer/receipt join; event completeness remains separate."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.funding_allocation_v3_r1 import decimal_fraction,pack,rational
    from trading.futrend_cash_batch_plan import digest
    _,producer=_read_day_audit_fact_db(conn,context['scope_sha256'],'producer',entry_id)
    reasons=[];members=[];refs=[];available=0;pid=None;priced_quantity=Fraction(0);full=0
    physical_complete=False;terminal_fill=None
    if producer is None or producer.get('kind')!='actual_source20_day_producer_readback_v1':
        reasons.append('actual_entry_native_producer_pending')
    else:
        pid=producer['position_id'];available=producer['available_by_ms'];refs.extend(producer['source_refs'])
        consumers=producer['consumers'];fragments=producer['physical_fragments']
        if not 0<len(consumers)<=128 or len(consumers)!=len(fragments):
            raise ValueError('actual entry physical consumer bound differs')
        ids=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
            ' INDEXED BY idx_futrend_day_audit_entry_v1 WHERE scope_sha256=? AND entry_id=? '
            "AND fact_kind='price' ORDER BY fact_key LIMIT 129",(context['scope_sha256'],entry_id)).fetchall()
        if len(ids)>128:reasons.append('actual_entry_price_members_exceed_original_fragment_bound')
        prices={}
        for (key,) in ids[:128]:
            _,price=_read_day_audit_fact_db(conn,context['scope_sha256'],'price',key)
            consumer=price.get('consumer_id')
            if consumer in prices:raise ValueError('actual entry repeats a price consumer')
            prices[consumer]=price
        total=Fraction(0);full=0
        entry_quantity=decimal_fraction(producer['native_identity']['entry_quantity'],positive=True)
        for number,(consumer,fragment) in enumerate(zip(consumers,fragments)):
            cid=consumer['consumer_id'];quantity=decimal_fraction(consumer['quantity'],positive=True)
            if fragment['consumer_id']!=cid or consumer['entry_id']!=entry_id:
                raise ValueError('actual entry producer physical order differs')
            price=prices.pop(cid,None);total+=quantity;full+=int(fragment['kind']=='full')
            # Source20 already binds each native fill and the original carrier
            # residual/margin chain. Do not replace its float/decimal policy.
            if (fragment['kind'] not in ('partial','full') or total>entry_quantity
                    or total==entry_quantity and number+1<len(fragments)):
                raise ValueError('actual entry complete physical quantity chain differs')
            if price is None:
                reasons.append('actual_entry_original_price_receipt_pending');continue
            payload=price['original_payload']
            if (price['position_id']!=pid or price['scope']!=producer['scope']
                    or payload['entry_id']!=entry_id or payload['is_partial']!=int(fragment['kind']=='partial')
                    or payload['exchange_order_id']!=fragment['order_id']
                    or price['payload_sha256']!=digest(payload)):
                raise ValueError('actual entry original trade/physical subject differs')
            actual_key=fragment['trade_key']
            if actual_key is not None and actual_key!=dict(trade_id=price['trade_id'],payload_sha256=price['payload_sha256']):
                raise ValueError('actual physical BOOKED trade key differs')
            size=decimal_fraction(producer['native_identity']['contract_size'],positive=True)
            members.append(dict(trade_id=price['trade_id'],consumer_id=cid,kind=fragment['kind'],
                quantity_exact=pack(quantity),contract_size_exact=pack(size),base_quantity_exact=pack(quantity*size),
                actual_native_consumer_sha256=consumer['actual_native_consumer_sha256'],
                native_close_order_id=consumer['order_id'],publication_sha256=producer['publication_sha256'],
                invested_usdt_hex=float(payload['invested_usdt']).hex(),leverage=payload['leverage'],
                original_payload_sha256=price['payload_sha256'],price_exact=price['pnl_exact'],
                available_by_ms=price['available_by_ms'],economic_time_ms=price['economic_time_ms']))
            priced_quantity+=quantity
            available=max(available,price['available_by_ms']);refs.extend(price['source_refs'])
        if prices:reasons.append('actual_entry_price_outside_complete_physical_set')
        physical_complete=(fragments[-1]['kind']=='full' and total==entry_quantity
            and rational(producer['hold_contracts_exact'])==0
            and rational(producer['close_contracts_exact'])==entry_quantity)
        if physical_complete:
            terminal_fill=consumers[-1]['last_native_deal_ms']
            if terminal_fill!=max(row['last_native_deal_ms'] for row in consumers):
                raise ValueError('actual terminal fragment native fill order differs')
        if (not physical_complete or not _complete_entry_physical_quantity_data(members,pack(entry_quantity))):
            reasons.append('actual_entry_terminal_quantity_incomplete')
    return dict(schema=1,kind='actual_entry_price_quantity_projection_v1',entry_id=entry_id,position_id=pid,
        scope=context['scope'],source_epoch=context['source_epoch'],price_quantity_complete=not reasons,
        position_count_eligible=not reasons,position_count_pending=full>0 and bool(reasons),
        economic_time_ms=(members[-1]['economic_time_ms'] if physical_complete and members
            and members[-1]['consumer_id']==producer['consumers'][-1]['consumer_id'] else None),
        entry_open_ms=None if producer is None else producer.get('entry_open_ms'),
        terminal_fill_ms=terminal_fill,
        event_coverage_complete=False,members=members,available_by_ms=available or None,
        priced_close_quantity_exact=pack(priced_quantity),
        pending_reasons=sorted(set(reasons)),source_refs=list(dict.fromkeys(refs)),financial_authority=False)


def _prepare_day_order_ownership_data(conn,context,scope,window,subject,job):
    """Actual local issuer plus the same UID-bracketed native order, once/OID."""
    from trading.funding_allocation_v3_r1 import rational,pack
    from core import futrend_day_inventory_sql_v1 as inventory
    original=subject['subject'];source_kind=subject['subject_kind']
    native=None if job is None else job.get('native_order')
    reasons=[];foreign=False;entry=None;expected_oid=expected_cid=None
    if source_kind=='intent':
        values=original['values'];entry=values['intent_id']
        actual_scope=original['actual_episode_scope']
        foreign=actual_scope is not None and actual_scope!=scope
        if values['bot_name']!='FUTREND' or values['mode']=='SIM':
            raise ValueError('actual DAY issuer cohort differs')
        if actual_scope is None and values['mode']!='LIVE':
            reasons.append('actual_original_issuer_mode_or_scope_debt')
        fallback=subject['alias_kind']=='fallback'
        expected_oid=values['fallback_exchange_order_id' if fallback else 'exchange_order_id']
        expected_cid=values['fallback_client_order_id' if fallback else 'client_order_id']
        symbol=values['symbol']
    elif source_kind=='claim':
        from trading.original_position_identity import normalize_entry_position_identity
        projection=original['projection'];symbol=original['symbol']
        identity=None if projection is None else projection.get('entry_position_identity_v1')
        entry=None if projection is None else projection.get('entry_id')
        if type(identity) is dict:
            full=symbol if type(symbol) is str and '/' in symbol else str(symbol)+'/USDT:USDT'
            try:identity=normalize_entry_position_identity(identity,entry_id=entry,symbol=full,position_side='LONG')
            except (TypeError,ValueError):reasons.append('actual_claim_original_entry_identity_unqualified')
            else:
                expected_oid=identity['order_id'];expected_cid=identity['client_order_id']
        else:reasons.append('actual_claim_original_entry_identity_missing')
    else:raise ValueError('actual original DAY issuer kind differs')
    if foreign:
        return dict(ownership_status='actual_other_episode_scope',pending_reasons=[],entry_id=entry,
            position_id=None,financial_authority=False)
    if native is not None and native.get('kind')=='native_order_inventory_unresolved_v1':
        # This was a real successful native response. It completes the query,
        # but state pending/invalid proves neither fill nor a zero position.
        return dict(ownership_status='actual_issuer_ownership_pending',
            pending_reasons=['actual_native_order_state_unresolved'],entry_id=entry,
            position_id=native['native_position_id'],native_order_id=native['order_id'],
            observed_order_state=native['state'],financial_authority=False)
    if type(entry) is not str or not entry:reasons.append('actual_local_entry_identity_missing')
    if native is None:reasons.append('actual_native_order_readback_unavailable')
    else:
        if expected_oid is not None and str(expected_oid)!=native['order_id']:
            reasons.append('actual_issuer_order_id_differs')
        if (expected_cid is not None and native['external_client_order_id'] is not None
                and expected_cid!=native['external_client_order_id']):
            reasons.append('actual_issuer_client_order_id_differs')
        if native['side']!=1:reasons.append('actual_futrend_entry_order_side_differs')
        if native['filled_contracts_exact'] is None:reasons.append('actual_native_order_quantity_unknown')
        full=symbol if type(symbol) is str and '/' in symbol else str(symbol)+'/USDT:USDT'
        market=context['markets'].get(full)
        if (type(market) is not dict or market.get('symbol')!=full or market.get('swap') is not True
                or market.get('linear') is not True or market.get('inverse') is not False
                or market.get('quote')!='USDT' or market.get('settle')!='USDT'
                or market.get('id')!=native['native_symbol']):
            reasons.append('actual_issuer_native_order_symbol_differs')
    if reasons:return dict(ownership_status='actual_issuer_ownership_pending',pending_reasons=sorted(set(reasons)),
        entry_id=entry,position_id=None if native is None else native['native_position_id'],financial_authority=False)
    filled=rational(native['filled_contracts_exact']);pid=native['native_position_id']
    if filled<0 or (filled>0 and pid is None):raise ValueError('actual native order quantity/PID differs')
    key=native['order_id'];old,previous=_read_day_audit_fact_db(conn,context['scope_sha256'],'order',key)
    staged=next((item for item in context['facts'] if item[0:2]==('order',key)),None)
    if staged is not None:previous=_day_cached_projection_data(staged[3][-1],staged[3][-2])
    if previous is not None and previous.get('position_id') not in (None,pid):
        raise ValueError('actual immutable native order PID changed')
    old_qty=Fraction(0) if previous is None else rational(previous['native_order']['filled_contracts_exact'])
    if previous is not None and filled<old_qty:
        raise ValueError('actual native order cumulative fill decreased')
    value=dict(schema=1,kind='actual_day_scope_native_order_v1',scope=scope,entry_id=entry,position_id=pid,
        native_order=native,native_uid_sha256=window['completion']['native_uid_sha256'],
        available_by_ms=window['available_by_ms'],source_epoch=context['source_epoch'],
        entry_mapping_ambiguous=previous is not None and
            (previous['entry_id']!=entry or previous['entry_mapping_ambiguous']),
        source_refs=window['source_refs']+job['source_refs']+[subject['source_sha256']],financial_authority=False)
    if context.get('v2') is True:
        for phase in ('orders_first','orders_second'):
            _stage_day_native_input_v2(context,'order',key,phase,native)
    _prepare_day_audit_fact_data(conn,context,'order',key,value)
    if pid is not None:
        old_pid,pid_value=_read_day_audit_fact_db(conn,context['scope_sha256'],'position',pid)
        staged=next((item for item in context['facts'] if item[0:2]==('position',pid)),None)
        if staged is not None:pid_value=_day_cached_projection_data(staged[3][-1],staged[3][-2])
        if pid_value is None:
            pid_value=dict(schema=1,kind='actual_day_native_pid_inventory_readback_v1',scope=scope,
                position_id=pid,operation_id=None,observations={},native_uid_sha256=value['native_uid_sha256'],
                available_by_ms=value['available_by_ms'],source_epoch=context['source_epoch'],source_refs=[],
                scope_order_quantity_exact=pack(Fraction(0)),financial_authority=False)
            pid_value['scope_priced_close_quantity_exact']=pack(Fraction(0))
            pid_value['event_revision']=0;pid_value['event_available_by_ms']=value['available_by_ms']
            pid_value['event_count']=0
        else:pid_value=dict(pid_value)
        if pid_value['native_uid_sha256']!=value['native_uid_sha256']:
            raise ValueError('actual DAY PID credential-to-UID continuity differs')
        quantity=rational(pid_value['scope_order_quantity_exact'])+filled-old_qty
        pid_value['scope_order_quantity_exact']=pack(quantity)
        _prepare_day_audit_fact_data(conn,context,'position',pid,pid_value)
    return dict(ownership_status='actual_uid_scoped_native_order',pending_reasons=[],entry_id=entry,
        position_id=pid,native_order_id=key,financial_authority=False)


def _prepare_day_entry_quantity_delta_data(conn,context,previous,value):
    """Every real consumer price enters its PID close quantity exactly once."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.funding_allocation_v3_r1 import rational,pack
    for sign,item in ((-1,previous),(1,value)):
        if item is None or item.get('position_id') is None:continue
        pid=item['position_id']
        _,position=_read_day_audit_fact_db(conn,context['scope_sha256'],'position',pid)
        staged=next((row for row in context['facts'] if row[0:2]==('position',pid)),None)
        if staged is not None:position=_day_cached_projection_data(staged[3][-1],staged[3][-2])
        # A producer can precede the first actual account inventory. No PID
        # observation or order quantity is fabricated to make it joinable.
        if position is None:
            raise ValueError('actual entry price quantity requires its native PID inventory first')
        position=dict(position)
        quantity=rational(position['scope_priced_close_quantity_exact'])+sign*rational(item['priced_close_quantity_exact'])
        if quantity<0:raise ValueError('actual PID priced close quantity regressed below zero')
        position['scope_priced_close_quantity_exact']=pack(quantity)
        _prepare_day_audit_fact_data(conn,context,'position',pid,position)


def _prepare_day_event_revision_data(conn,context,previous,value):
    from core import futrend_day_inventory_sql_v1 as inventory
    pid=value.get('position_id')
    if pid is None:return value
    _,position=_read_day_audit_fact_db(conn,context['scope_sha256'],'position',pid)
    if position is None:return value
    position=dict(position)
    position['event_revision']+=1
    counted=None if previous is None else previous.get('event_counted_pid')
    if counted not in (None,pid):raise ValueError('actual native event cannot change its counted PID')
    if counted is None:position['event_count']+=1
    position['event_available_by_ms']=max(position['event_available_by_ms'],context['observed_upper'])
    _prepare_day_audit_fact_data(conn,context,'position',pid,position)
    _queue_day_audit_work_data(conn,context,'seal_subjects',pid,dict(position_id=pid,after_entry=''))
    return dict(value,event_counted_pid=pid)


def _prepare_measured_day_components_data(totals,accumulator_sha256,state):
    """Preserve actual qualified accumulator components, never absent zeros."""
    from trading.funding_allocation_v3_r1 import rational,pack
    for name in ('trade_count','event_count','price_debt_count','event_debt_count',
            'position_debt_count','source_available_by_ms'):
        _integer(totals[name],0)
    if totals['price_debt_count']>totals['trade_count'] or totals['event_debt_count']>totals['event_count']:
        raise ValueError('actual DAY component debt exceeds its population')
    prices=totals['trade_count']-totals['price_debt_count']
    events=totals['event_count']-totals['event_debt_count']
    price=rational(totals['price_exact']);cash=rational(totals['native_cash_exact'])
    if (not prices and price) or (not events and cash):
        raise ValueError('actual empty DAY component has a nonzero accumulator')
    value=dict(schema=1,kind='actual_futrend_measured_day_components_v1',
        status='observed_subset' if prices+events else 'no_observed_components',
        price_exact=pack(price) if prices else None,native_cash_exact=pack(cash) if events else None,
        known_total_exact=pack(price+cash) if prices+events else None,
        known_price_count=prices,known_native_event_count=events,price_debt_count=totals['price_debt_count'],
        native_event_debt_count=totals['event_debt_count'],position_debt_count=totals['position_debt_count'],
        pid_debt_count=state['qualified_pid_debt'],undated_financial_debt_count=state['undated_financial_debt'],
        accumulator_sha256=accumulator_sha256,source_available_by_ms=totals['source_available_by_ms'])
    return _validate_measured_day_components_data(value)


def _prepare_actual_day_snapshot_db(conn,context,state,day):
    """One complete cached day plus actual finite account-coverage proof."""
    from zoneinfo import ZoneInfo
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.funding_allocation_v3_r1 import rational,pack
    coverage=state['coverage'];scope=context['scope'];epoch=context['source_epoch']
    if state['qualification_epoch']!=epoch or state['change_cursor']!=epoch:
        raise ValueError('actual DAY complete source pass changed')
    local=datetime.fromisoformat(day).replace(tzinfo=ZoneInfo(state['calendar_policy'] or 'UTC'))
    calendar=_day_audit_calendar_data(int(local.timestamp()*1000))
    start=int(datetime.fromisoformat(calendar['start_utc']).timestamp()*1000)
    end=int(datetime.fromisoformat(calendar['end_utc']).timestamp()*1000)
    size=conn.execute('SELECT typeof(body),length(body) FROM main.'+DAY_AUDIT_TOTALS+
        ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
    if size is not None and (size[0]!='blob' or not 0<size[1]<=16384):
        raise ValueError('actual DAY total allocation bound differs')
    saved=conn.execute('SELECT body_sha256,body FROM main.'+DAY_AUDIT_TOTALS+
        ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
    totals=(dict(price_exact=pack(Fraction(0)),native_cash_exact=pack(Fraction(0)),trade_count=0,
        event_count=0,position_count=0,price_debt_count=0,event_debt_count=0,position_debt_count=0,
        source_available_by_ms=0,latest_economic_time_ms=0)
        if saved is None else inventory._unpack(saved[1],saved[0],16384))
    reasons=list(coverage['pending_reasons'])
    if state['qualified_pid_debt']:reasons.append('actual_complete_pid_or_closed_price_quantity_debt')
    if state['undated_financial_debt']:reasons.append('actual_unlocated_financial_source_debt')
    if coverage['covered_from_ms']>start:reasons.append('actual_day_precedes_observed_inventory_epoch')
    if coverage['covered_until_ms']<=start:reasons.append('actual_day_forward_window_uncovered')
    if totals['latest_economic_time_ms']>coverage['covered_until_ms']:
        reasons.append('actual_day_components_after_inventory_frontier')
    if totals['price_debt_count']:reasons.append('actual_day_original_price_receipt_debt')
    if totals['event_debt_count']:reasons.append('actual_day_native_event_scope_or_receipt_debt')
    position_reasons=[reason for reason in reasons if reason!='actual_day_native_event_scope_or_receipt_debt']
    if totals['position_debt_count']:position_reasons.append('actual_complete_entry_terminal_position_debt')
    # Counted authenticated pages prove the response population observed at
    # those reads. Neither repeated pages nor R1 exhaustiveness proves that
    # no other funding event can arrive for this economic interval. Preserve
    # the actual component facts, but do not publish their sum as WholeDAY.
    reasons.append('actual_native_event_window_completeness_unproven')
    qualified=not reasons
    available=max(coverage['available_by_ms'],totals['source_available_by_ms'])
    body=dict(schema=2,kind='actual_whole_futrend_day_snapshot_v2',scope=scope,day=day,calendar=calendar,
        source_epoch=epoch,covered_from_ms=coverage['covered_from_ms'],
        covered_until_ms=max(coverage['covered_from_ms'],min(end,coverage['covered_until_ms'])),source_available_by_ms=available,
        qualified=qualified,price_exact=totals['price_exact'] if qualified else None,
        native_cash_exact=totals['native_cash_exact'] if qualified else None,
        profit_exact=pack(rational(totals['price_exact'])+rational(totals['native_cash_exact'])) if qualified else None,
        trade_count=totals['trade_count'] if qualified else None,event_count=totals['event_count'] if qualified else None,
        positions_qualified=not position_reasons,position_count=totals['position_count'] if not position_reasons else None,
        position_pending_reasons=sorted(set(position_reasons)),
        pending_reasons=sorted(set(reasons)),source_refs=coverage['source_refs']+[state['cache_chain_sha256']],
        coverage=dict(coverage,complete_source_epoch=epoch,pid_inventory_debt_count=state['qualified_pid_debt'],
            undated_financial_debt_count=state['undated_financial_debt']),
        measured_components=_prepare_measured_day_components_data(totals,None if saved is None else saved[0],state))
    raw,sha=inventory._pack(body,262144)
    return (context['scope_sha256'],day,epoch,body['covered_from_ms'],body['covered_until_ms'],available,sha,raw)


def _queue_retained_day_event_data(conn,context,event_id):
    from core import futrend_day_inventory_sql_v1 as inventory
    old,value=_read_day_audit_fact_db(conn,context['scope_sha256'],'event',event_id)
    operation=context.get('inventory_operation_id') if value is None else value.get('inventory_operation_id')
    if operation is None:
        # There is no authenticated inventory baseline yet. A cache snapshot
        # cannot qualify before the ordinary inventory phase establishes it.
        return
    member=conn.execute('SELECT semantic_sha256 FROM main.'+inventory.MEMBERS+
        " WHERE operation_id=? AND phase='funding_second' AND member_key=?",(operation,event_id)).fetchone()
    job=dict(event_id=event_id,inventory_semantic_sha256=None if member is None else member[0])
    uid=conn.execute('SELECT native_uid_sha256 FROM main.'+inventory.COMPLETIONS+
        ' WHERE operation_id=?',(operation,)).fetchone()
    if uid is not None:
        cash=conn.execute('SELECT economic_time_ms FROM main.futrend_native_settlement_cash_v2 '
            'INDEXED BY '+DAY_CASH_EVENT_INDEX+' WHERE native_account_uid_sha256=? AND venue=? AND event_id=? '
            'ORDER BY record_id LIMIT 2',(uid[0],'mexc',event_id)).fetchall()
        if len(cash)==1:job['unqualified_economic_time_ms']=cash[0][0]
    if value is not None and type(value.get('closed_generation')) is int and value['closed_generation']>0:
        job['after_closed_generation']=value['closed_generation']-1
    _queue_day_audit_work_data(conn,context,'event',event_id,job,operation)


def _prepare_day_mutation_refresh_data(conn,context,row,after_key):
    """One actual mutation -> at most sixteen indexed native event refreshes."""
    revision,table,operation,key1,key2,key3,old1,old2,old3=row
    scope=context['scope_sha256'];direct=None;rows=[]
    if table in ('futrend_native_closed_allocation_heads_v1','futrend_native_closed_applied_heads_v1',
            'futrend_native_closed_applied_witnesses_v1'):
        direct=key2
    elif table=='futrend_native_closed_allocation_read_receipts_v1':
        found=conn.execute('SELECT native_event_id FROM main.futrend_native_closed_allocation_results_v1 '
            'WHERE result_id=?',(int(key1),)).fetchone()
        direct=None if found is None else found[0]
    elif table=='futrend_settlement_allocation_read_receipts_v2':
        found=conn.execute('SELECT scope_sha256,native_event_id FROM main.futrend_settlement_allocation_read_receipts_v2 '
            'WHERE receipt_id=?',(int(key1),)).fetchone()
        direct=None if found is None or found[0]!=scope else found[1]
    elif table=='futrend_native_settlement_cash_v2':
        found=conn.execute('SELECT event_id FROM main.futrend_native_settlement_cash_v2 WHERE record_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_wire_admissions_v2':
        found=conn.execute('SELECT native_event_id FROM main.futrend_settlement_wire_admissions_v2 WHERE admission_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_cash_receipts_v2':
        found=conn.execute('SELECT c.event_id FROM main.futrend_settlement_cash_receipts_v2 r '
            'JOIN main.futrend_native_settlement_cash_v2 c ON c.record_id=r.cash_record_id WHERE r.receipt_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_uid_read_receipts_v2':
        cursor='' if after_key is None else after_key
        rows=conn.execute('SELECT native_event_id FROM main.futrend_settlement_wire_admissions_v2 '
            'WHERE source_operation_id=? AND native_event_id>? ORDER BY native_event_id LIMIT 17',
            (int(key1),cursor)).fetchall()
    elif table=='futrend_allocation_head_epochs_v2' and key1==scope:
        cursor='' if after_key is None else after_key
        rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
            ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
            "AND fact_kind='event' AND fact_key>? ORDER BY fact_key LIMIT 17",(scope,key2,cursor)).fetchall()
    elif table=='futrend_position_cash_events_v1':
        original=conn.execute('SELECT scope_sha256,position_id FROM main.futrend_position_cash_events_v1 '
            'WHERE committed_record_id=?',(int(key1),)).fetchone()
        if original is not None and original[0]==scope:
            cursor='' if after_key is None else after_key
            rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
                "AND fact_kind='event' AND fact_key>? ORDER BY fact_key LIMIT 17",(scope,original[1],cursor)).fetchall()
    if direct is not None:_queue_retained_day_event_data(conn,context,direct)
    for (key,) in rows[:16]:_queue_retained_day_event_data(conn,context,key)
    return (rows[15][0],False) if len(rows)>16 else (None,True)


def _advance_actual_day_audit_v1_db(host):
    """One actual source/cursor step in the existing original cash worker.

    Historical price/producer inventories are bootstrapped once. Thereafter
    original mutation PKs and native window members drive bounded refreshes.
    These caches are not exposed as qualified DAY snapshots.
    """
    from copy import deepcopy
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_day_schema26 as schema_owner
    from core import futrend_cash_publication_sql_v1 as publication
    from core.clock import availability_time_interval_ms
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import pack
    conn,wrapper=inventory._actor(host)
    sources=_prepare_day_audit_sources_data();holds=sources[0]
    scope,scope_sha=inventory._scope(host)
    now=inventory.validate_inventory_clock_data(availability_time_interval_ms())
    primary=None;context=None
    try:
        def begin():
            schema_owner.verify_futrend_day_schema26_db(conn)
            row,state=_read_day_audit_state_db(conn,scope_sha)
            return row,state,read_day_source_epoch_db(conn),inventory._cookies(conn)
        state_row,state,epoch,cookies=inventory._clean_read(conn,begin,holds)
        if state is None:
            def bounds():
                trade=conn.execute('SELECT id FROM main.trades ORDER BY id DESC LIMIT 1').fetchone()
                producer=conn.execute('SELECT publication_sha256 FROM main.'+PUBLICATIONS+
                    ' INDEXED BY idx_futrend_day_publication_scope_v1 WHERE scope_sha256=? '
                    'ORDER BY publication_sha256 DESC LIMIT 1',(scope_sha,)).fetchone()
                return 0 if trade is None else trade[0],None if producer is None else producer[0]
            price_high,producer_high=inventory._clean_read(conn,bounds,holds)
            state=dict(schema=1,kind='actual_original_day_audit_cursor_v1',scope=scope,
                phase='bootstrap_prices',price_cursor=0,price_highwater=price_high,
                producer_cursor='',producer_highwater=producer_high,change_cursor=0,change_highwater=None,
                inventory_sequence=0,inventory_operation_id=None,inventory_phase=None,inventory_cursor=None,
                cache_chain_sha256=digest([]),coverage=None,dirty_row=None,dirty_cursor=None,
                undated_financial_debt=0,
                calendar_policy=os.environ.get('BOT_TIMEZONE','UTC'))
        if (state.get('schema')!=1 or state.get('kind')!='actual_original_day_audit_cursor_v1'
                or state.get('scope')!=scope):raise ValueError('actual DAY audit scope/cursor differs')
        next_state=deepcopy(state)
        context=dict(scope=scope,scope_sha256=scope_sha,state_row=state_row,sources=sources,cookies=cookies,
            source_epoch=epoch,inventory_operation_id=state['inventory_operation_id'],
            observed_upper=now[1],
            markets=wrapper.base.markets,
            work=[],facts=[],totals=[],next_state=None,audit_state=next_state)
        phase=state['phase'];result_status='day_audit_progressed'
        if phase=='bootstrap_prices':
            def read():
                ids=conn.execute('SELECT id FROM main.trades WHERE id>? AND id<=? ORDER BY id LIMIT 17',
                    (state['price_cursor'],state['price_highwater'])).fetchall()
                for (trade_id,) in ids[:16]:
                    _queue_day_audit_work_data(conn,context,'price',str(trade_id),dict(trade_id=trade_id))
                return ids
            ids=inventory._clean_read(conn,read,holds)
            if ids:next_state['price_cursor']=ids[min(len(ids),16)-1][0]
            if len(ids)<=16:next_state['phase']='bootstrap_producers'
        elif phase=='bootstrap_producers':
            def read():
                rows=[] if state['producer_highwater'] is None else conn.execute(
                    'SELECT publication_sha256 FROM main.'+PUBLICATIONS+
                    ' INDEXED BY idx_futrend_day_publication_scope_v1 WHERE scope_sha256=? '
                    'AND publication_sha256>? AND publication_sha256<=? ORDER BY publication_sha256 LIMIT 17',
                    (scope_sha,state['producer_cursor'],state['producer_highwater'])).fetchall()
                for (key,) in rows[:16]:_queue_day_audit_work_data(conn,context,'producer',key,dict(publication_sha256=key))
                return rows
            rows=inventory._clean_read(conn,read,holds)
            if rows:next_state['producer_cursor']=rows[min(len(rows),16)-1][0]
            if len(rows)<=16:next_state['phase']='changes'
        elif phase=='changes':
            def read():
                page=read_actual_day_change_page_db(conn,after_revision=state['change_cursor'],
                    pass_highwater=state['change_highwater'],limit=1)
                for revision,table,operation,key1,key2,key3,old1,old2,old3 in page['rows']:
                    if table=='trades' or table in ('futrend_native_price_receipt_facts_v4',
                            'futrend_native_price_receipt_witnesses_v4','futrend_trade_receipt_facts_v1',
                            'futrend_trade_receipt_witnesses_v1','futrend_cash_publication_trade_bindings_v4',
                            'futrend_cash_publication_price_days_v4'):
                        trade_id=int(key1)
                        _queue_day_audit_work_data(conn,context,'price',str(trade_id),dict(trade_id=trade_id))
                    elif table in (PUBLICATIONS,'futrend_cash_publication_summaries_v4',
                            'futrend_cash_publication_completions_v4'):
                        actual=conn.execute('SELECT scope_sha256 FROM main.'+PUBLICATIONS+
                            ' WHERE publication_sha256=?',(key1,)).fetchone()
                        if actual is not None and actual[0]==scope_sha:
                            _queue_day_audit_work_data(conn,context,'producer',key1,dict(publication_sha256=key1))
                    else:
                        # Native/issuer invalidation is resolved against actual
                        # finite event/position/subject indexes below, not by
                        # restarting the historical trade/producer bootstrap.
                        next_state['coverage']=None
                    row=page['rows'][0]
                    cursor=state.get('dirty_cursor')
                    if state.get('dirty_row') is not None and list(row)!=state['dirty_row']:
                        raise ValueError('actual immutable DAY mutation continuation differs')
                    next_key,done=_prepare_day_mutation_refresh_data(conn,context,row,cursor)
                    next_state['dirty_row']=None if done else list(row)
                    next_state['dirty_cursor']=next_key
                    if not done:
                        page=dict(page,next_revision=state['change_cursor'],complete=False)
                return page
            page=inventory._clean_read(conn,read,holds)
            next_state['change_cursor']=page['next_revision'];next_state['change_highwater']=page['pass_highwater']
            if page['complete']:
                next_state['change_highwater']=None;next_state['phase']='inventory'
        elif phase=='inventory':
            def read():
                row=conn.execute('SELECT operation_id,sequence FROM main.'+inventory.OPERATIONS+
                    ' WHERE scope_sha256=? AND sequence>? ORDER BY sequence LIMIT 1',
                    (scope_sha,state['inventory_sequence'])).fetchone()
                if row is None:return None,None,False
                progress=inventory._progress(conn,row[0])
                rejected=progress is not None and progress[1]=='rejected'
                window=inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,operation_id=row[0],as_of_ms=now[1])
                return tuple(row),window,rejected
            selected,window,rejected=inventory._clean_read(conn,read,holds)
            if rejected:
                next_state['inventory_sequence']=selected[1]
                result_status='day_audit_rejected_window_skipped'
            elif selected is None or window is None:
                next_state['phase']='work';result_status='day_audit_inventory_pending'
            else:
                next_state.update(inventory_operation_id=selected[0],inventory_phase='subjects',inventory_cursor=None,
                    pending_inventory_sequence=selected[1],pending_inventory_window=window['source_refs'],
                    inventory_subject_debt=0,inventory_pid_debt=0)
                next_state['phase']='inventory_members'
        elif phase=='inventory_members':
            operation=state['inventory_operation_id'];part=state['inventory_phase']
            def read_window():
                return inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,operation_id=operation,as_of_ms=now[1])
            window=inventory._clean_read(conn,read_window,holds)
            if window is None or window['source_refs']!=state['pending_inventory_window']:
                raise ValueError('actual retained DAY inventory window changed')
            if part=='subjects':
                def read():
                    cursor=None if state['inventory_cursor'] is None else tuple(state['inventory_cursor'])
                    page=inventory.read_actual_inventory_subject_page_db(conn,operation_id=operation,
                        after_subject=cursor,limit=16)
                    for subject in page['rows']:
                        key=digest([subject['subject_kind'],subject['subject_key'],subject['alias_kind']])
                        job=None if subject['job_number'] is None else inventory.read_actual_inventory_order_job_db(conn,
                            operation_id=operation,job_number=subject['job_number'])
                        item=dict(schema=1,kind='actual_day_issuer_inventory_readback_v1',scope=scope,
                            operation_id=operation,subject=subject,order_readback=job,
                            native_uid_sha256=window['completion']['native_uid_sha256'],
                            available_by_ms=window['available_by_ms'],source_epoch=epoch,
                            source_refs=window['source_refs']+[subject['source_sha256']],financial_authority=False)
                        item['ownership']=_prepare_day_order_ownership_data(conn,context,scope,window,subject,job)
                        if item['ownership']['pending_reasons']:next_state['inventory_subject_debt']+=1
                        item['entry_id']=item['ownership']['entry_id'];item['position_id']=item['ownership']['position_id']
                        _prepare_day_audit_fact_data(conn,context,'subject',key,item)
                    return page
                page=inventory._clean_read(conn,read,holds)
                next_state['inventory_cursor']=page['next_subject']
                if not page['has_more']:
                    next_state['inventory_phase']='history_second';next_state['inventory_cursor']=None
            else:
                def read():
                    page=inventory.read_actual_inventory_member_page_db(conn,operation_id=operation,phase=part,
                        after_member_key=state['inventory_cursor'],limit=16)
                    for item in page['rows']:
                        member=item['member'];key=item['member_key']
                        if part=='funding_second':
                            old,previous=_read_day_audit_fact_db(conn,scope_sha,'event',key)
                            # A repeated HTTP event alone does not invalidate a
                            # retained R1 result. The mutation pass supplies its
                            # actual result/receipt changes independently.
                            if (old is None or previous.get('inventory_semantic_sha256')!=member['semantic_sha256']
                                    or previous.get('scope_cash_qualified') is not True):
                                _queue_day_audit_work_data(conn,context,'event',key,
                                    dict(event_id=key,inventory_semantic_sha256=member['semantic_sha256']),operation)
                        else:
                            old,previous=_read_day_audit_fact_db(conn,scope_sha,'position',key)
                            observations={} if previous is None or previous.get('operation_id')!=operation else dict(previous['observations'])
                            observations[part]=member
                            value=dict(schema=1,kind='actual_day_native_pid_inventory_readback_v1',scope=scope,
                                position_id=key,operation_id=operation,observations=observations,
                                native_uid_sha256=window['completion']['native_uid_sha256'],
                                available_by_ms=window['available_by_ms'],source_epoch=epoch,
                                source_refs=window['source_refs'],scope_order_quantity_exact=(
                                    pack(Fraction(0)) if previous is None else previous['scope_order_quantity_exact']),
                                scope_priced_close_quantity_exact=(pack(Fraction(0)) if previous is None
                                    else previous['scope_priced_close_quantity_exact']),
                                event_revision=0 if previous is None else previous['event_revision'],
                                event_count=0 if previous is None else previous['event_count'],
                                event_available_by_ms=window['available_by_ms'] if previous is None
                                    else previous['event_available_by_ms'],
                                financial_authority=False)
                            _prepare_day_audit_fact_data(conn,context,'position',key,value)
                            ownership=_day_pid_ownership_data(value,operation,window['completion']['native_uid_sha256'])
                            baseline=(window['available_by_ms'] if window['operation']['window_role']=='baseline'
                                else window['operation']['baseline_read_upper_ms'])
                            if not ownership['qualified'] and not _day_pid_closed_before_baseline_data(value,operation,baseline):
                                next_state['inventory_pid_debt']+=1
                    return page
                page=inventory._clean_read(conn,read,holds)
                next_state['inventory_cursor']=page['next_member_key']
                if not page['has_more']:
                    next_state['inventory_cursor']=None
                    if part=='history_second':next_state['inventory_phase']='open_second'
                    elif part=='open_second':next_state['inventory_phase']='funding_second'
                    elif part=='funding_second':
                        next_state['inventory_sequence']=state['pending_inventory_sequence']
                        next_state['inventory_phase']=None;next_state['phase']='work'
                        observed=window['operation'];role=observed['window_role']
                        start=(window['available_by_ms'] if role=='baseline'
                            else observed['baseline_read_upper_ms'])
                        until=(window['available_by_ms'] if role=='baseline' else
                            observed['until_ms'] if role=='forward' else observed['forward_until_ms'])
                        _integer(start);_integer(until)
                        if until<start:raise ValueError('actual DAY observed coverage frontier regressed')
                        debts=[]
                        if next_state['inventory_subject_debt']:debts.append('actual_original_issuer_readback_debt')
                        if next_state['inventory_pid_debt']:debts.append('actual_entire_pid_scope_inventory_debt')
                        next_state['coverage']=dict(schema=1,kind='actual_forward_scope_inventory_coverage_v1',
                            operation_id=operation,native_uid_sha256=window['completion']['native_uid_sha256'],
                            baseline_operation_id=operation if role=='baseline' else observed['baseline_operation_id'],
                            covered_from_ms=start,covered_until_ms=until,available_by_ms=window['available_by_ms'],
                            qualified=not debts,pending_reasons=debts,source_refs=window['source_refs'],
                            qualification_scope='observed_authenticated_response_windows',
                            event_inventory_completeness='not_established_by_repeated_pages',
                            server_snapshot_atomicity_verified=False,historical_retention_verified=False,
                            revisit_after_ms=observed['revisit_after_ms'],financial_authority=False)
                        def dirty_days():
                            for stamp in (observed['since_ms'],until):
                                day=_day_audit_calendar_data(stamp)['economic_day']
                                _queue_day_audit_work_data(conn,context,'day',day,dict(day=day))
                        inventory._clean_read(conn,dirty_days,holds)
                    else:raise ValueError('actual DAY inventory phase differs')
        elif phase=='work':
            def read():
                rows=[conn.execute('SELECT fact_kind,fact_key,cause_epoch,operation_id,body_sha256,body '
                    'FROM main.'+DAY_AUDIT_WORK+' WHERE scope_sha256=? AND fact_kind=? ORDER BY fact_key LIMIT 1',
                    (scope_sha,kind)).fetchone() for kind in ('entry','event','price','producer','seal_subjects')]
                row=min((tuple(row) for row in rows if row is not None),
                    key=lambda item:item[:2],default=None)
                return None if row is None else tuple(row)
            work=inventory._clean_read(conn,read,holds)
            if work is None:
                if state['coverage'] is not None and state['change_cursor']==epoch:
                    next_state.update(phase='qualify_pids',qualification_epoch=epoch,
                        qualified_pid_debt=0,qualification_cursor='')
                    def dirty_current_day():
                        day=_day_audit_calendar_data(state['coverage']['covered_until_ms'])['economic_day']
                        _queue_day_audit_work_data(conn,context,'day',day,dict(day=day))
                    inventory._clean_read(conn,dirty_current_day,holds)
                else:next_state['phase']='changes';result_status='day_audit_inventory_qualification_pending'
            else:
                kind,key,cause_epoch,operation,sha,raw=work
                job=inventory._unpack(raw,sha,16384)
                if kind=='price':value=read_actual_day_price_data(host,trade_id=job['trade_id'],as_of_ms=now[1])
                elif kind=='producer':value=read_actual_day_producer_data(host,publication_sha256=job['publication_sha256'],as_of_ms=now[1])
                elif kind=='event':
                    def event_inventory():
                        window=inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,
                            operation_id=operation,as_of_ms=now[1])
                        if window is None:raise ValueError('actual event inventory read witness disappeared')
                        _,previous=_read_day_audit_fact_db(conn,scope_sha,'event',key)
                        return window,previous
                    actual_window,previous_event=inventory._clean_read(conn,event_inventory,holds)
                    value=read_actual_day_native_event_data(host,operation_id=operation,event_id=key,
                        as_of_ms=now[1],after_admission_id=job.get('after_admission_id',0),
                        after_closed_generation=job.get('after_closed_generation',0),
                        admission_highwater=job.get('admission_highwater'))
                    value=dict(value,inventory_semantic_sha256=job.get('inventory_semantic_sha256'),
                        inventory_operation_id=operation,inventory_first_available_by_ms=(actual_window['available_by_ms']
                            if previous_event is None else previous_event['inventory_first_available_by_ms']),
                        first_inventory_operation_id=(operation if previous_event is None
                            else previous_event['first_inventory_operation_id']))
                    if previous_event is not None:
                        if previous_event.get('native_uid_sha256') not in (None,actual_window['completion']['native_uid_sha256']):
                            raise ValueError('actual retained event UID changed')
                        for field in ('position_id','economic_time_ms'):
                            if field not in value and previous_event.get(field) is not None:
                                value[field]=previous_event[field]
                    if 'economic_time_ms' not in value and 'unqualified_economic_time_ms' in job:
                        # Date-only placement of a real missing-source debt;
                        # no amount or receipt is supplied by this metadata.
                        value['economic_time_ms']=job['unqualified_economic_time_ms']
                    value=inventory._clean_read(conn,
                        lambda:_qualify_day_event_scope_data(conn,context,value),holds)
                elif kind=='entry':
                    value=inventory._clean_read(conn,
                        lambda:_prepare_day_entry_projection_db(conn,context,job['entry_id']),holds)
                elif kind=='seal_subjects':
                    def entry_subjects():
                        rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                            ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
                            "AND fact_kind='entry' AND fact_key>? ORDER BY fact_key LIMIT 17",
                            (scope_sha,job['position_id'],job['after_entry'])).fetchall()
                        for (entry,) in rows[:16]:
                            _queue_day_audit_work_data(conn,context,'seal',entry,dict(entry_id=entry))
                        return rows
                    entry_rows=inventory._clean_read(conn,entry_subjects,holds)
                    value=dict(status='actual_entry_seal_subjects_queued',financial_authority=False)
                else:raise ValueError('actual DAY source work kind awaits its genuine inventory reader')
                context['observed_upper']=inventory.validate_inventory_clock_data(availability_time_interval_ms())[1]
                def retain():
                    nonlocal value
                    cache_key=key;keep=kind!='seal_subjects'
                    if kind=='producer' and value.get('entry_id') is not None:
                        cache_key=value['entry_id']
                        _,previous=_read_day_audit_fact_db(conn,scope_sha,kind,cache_key)
                        rank=lambda item:tuple(item[field] for field in
                            ('physical_revision','base_carrier_revision','admission_id'))
                        if previous is not None and rank(previous)>rank(value):keep=False
                    if kind=='entry' and value.get('position_id') is not None:
                        _,position=_read_day_audit_fact_db(conn,scope_sha,'position',value['position_id'])
                        if position is None:keep=False;context['retry_work']=True
                    if keep:
                        if kind=='event':
                            _,previous=_read_day_audit_fact_db(conn,scope_sha,kind,cache_key)
                            value=_prepare_day_event_revision_data(conn,context,previous,value)
                        previous=_prepare_day_audit_fact_data(conn,context,kind,cache_key,value)
                        if kind=='entry':_prepare_day_entry_quantity_delta_data(conn,context,previous,value)
                        if kind=='entry':_queue_day_audit_work_data(conn,context,'seal',key,dict(entry_id=key))
                    if keep and kind in ('price','producer'):
                        # Both subjects must lose or gain the actual cached contribution.
                        entries=dict.fromkeys(item.get('entry_id') for item in (previous,value)
                            if item is not None)
                        for entry in entries:
                            if entry is not None:
                                _queue_day_audit_work_data(conn,context,'entry',entry,dict(entry_id=entry))
                inventory._clean_read(conn,retain,holds)
                remaining=None
                if kind=='seal_subjects' and len(entry_rows)>16:
                    next_job=dict(job,after_entry=entry_rows[15][0]);raw_job,sha_job=inventory._pack(next_job,16384)
                    remaining=(epoch,operation,sha_job,raw_job)
                if context.get('retry_work') is True:
                    remaining=work[2:];next_state['phase']='changes'
                if kind=='event' and (value.get('has_more') is True or value.get('has_more_closed_generations') is True):
                    next_job=dict(job,admission_highwater=value['admission_highwater'])
                    if value.get('has_more') is True:
                        next_job['after_admission_id']=value['next_admission_id'];next_job['after_closed_generation']=0
                    if value.get('has_more_closed_generations') is True:next_job['after_closed_generation']=value['closed_generation']
                    raw_job,sha_job=inventory._pack(next_job,16384)
                    remaining=(epoch,operation,sha_job,raw_job)
                context['work'].append((kind,key,work[2:],remaining))
                next_state['cache_chain_sha256']=digest(dict(previous=state['cache_chain_sha256'],
                    kind=kind,key=key,source_epoch=epoch,value_sha256=digest(value)))
        elif phase=='qualify_pids':
            if state['qualification_epoch']!=epoch:
                next_state['phase']='changes';result_status='day_audit_source_changed'
            else:
                def qualify():
                    keys=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                        " WHERE scope_sha256=? AND fact_kind='position' AND fact_key>? ORDER BY fact_key LIMIT 17",
                        (scope_sha,state['qualification_cursor'])).fetchall()
                    debt=0
                    for (pid,) in keys[:16]:
                        _,value=_read_day_audit_fact_db(conn,scope_sha,'position',pid)
                        if _day_pid_closed_before_baseline_data(value,state['inventory_operation_id'],
                                state['coverage']['covered_from_ms']):continue
                        if (value['operation_id']!=state['inventory_operation_id']
                                and value['native_uid_sha256']==state['coverage']['native_uid_sha256']
                                and _day_pid_closed_before_baseline_data(value,value['operation_id'],
                                    state['coverage']['covered_from_ms'])):
                            # An expired history row is not an OPEN row. Its
                            # old authenticated CLOSED evidence may isolate
                            # pre-baseline debt only after a fresh completed
                            # UID-bracketed OPEN inventory proves absence now.
                            present=conn.execute('SELECT 1 FROM main.'+inventory.MEMBERS+
                                ' WHERE operation_id=? AND phase=? AND member_key=?',
                                (state['inventory_operation_id'],'open_second',pid)).fetchone()
                            if present is None:continue
                        status=_day_pid_ownership_data(value,state['inventory_operation_id'],
                            state['coverage']['native_uid_sha256'])
                        if not status['qualified']:debt+=1;continue
                        from trading.funding_allocation_v3_r1 import rational
                        actual=value['observations'].get('open_second',value['observations'].get('history_second'))
                        if rational(value['scope_priced_close_quantity_exact'])!=rational(actual['close_contracts_exact']):
                            debt+=1
                    return keys,debt
                keys,debt=inventory._clean_read(conn,qualify,holds)
                next_state['qualified_pid_debt']+=debt
                if keys:next_state['qualification_cursor']=keys[min(len(keys),16)-1][0]
                if len(keys)<=16:next_state['phase']='publish_day'
        elif phase=='publish_day':
            if state['qualification_epoch']!=epoch:
                next_state['phase']='changes';result_status='day_audit_source_changed'
            else:
                def prepare():
                    row=conn.execute('SELECT fact_kind,fact_key,cause_epoch,operation_id,body_sha256,body '
                        'FROM main.'+DAY_AUDIT_WORK+" WHERE scope_sha256=? AND fact_kind='day' ORDER BY fact_key LIMIT 1",
                        (scope_sha,)).fetchone()
                    if row is None:return None,None
                    job=inventory._unpack(row[5],row[4],16384)
                    if job!=dict(day=row[1]):raise ValueError('actual DAY publication work differs')
                    return tuple(row),_prepare_actual_day_snapshot_db(conn,context,state,row[1])
                work,snapshot=inventory._clean_read(conn,prepare,holds)
                if work is None:
                    next_state['phase']='changes';result_status='day_audit_current'
                else:
                    context['snapshot_insert']=snapshot
                    next_state.update(phase='witness_day',snapshot_day=work[1],snapshot_sha256=snapshot[6],
                        snapshot_work=list(work[2:5]))
                    result_status='day_snapshot_committed_pending_read'
        elif phase=='witness_day':
            if state['qualification_epoch']!=epoch:
                next_state['phase']='changes';result_status='day_audit_source_changed'
            else:
                before=availability_time_interval_ms();inventory.validate_inventory_clock_data(before)
                def observe():
                    row=conn.execute('SELECT snapshot_id,scope_sha256,economic_day,source_epoch,source_available_by_ms,'
                        'snapshot_sha256,CASE WHEN typeof(snapshot_body)=\'blob\' AND length(snapshot_body)<=262144 '
                        'THEN snapshot_body END FROM main.'+DAY_SNAPSHOTS+
                        ' INDEXED BY idx_futrend_day_snapshot_identity_v1 WHERE scope_sha256=? AND economic_day=? '
                        'AND source_epoch=? AND snapshot_sha256=?',
                        (scope_sha,state['snapshot_day'],epoch,state['snapshot_sha256'])).fetchone()
                    if row is None or row[6] is None:raise ValueError('actual retained DAY snapshot read unavailable')
                    body=inventory._unpack(row[6],row[5],262144)
                    if (body['scope']!=scope or body['day']!=row[2] or body['source_epoch']!=epoch
                            or body['source_available_by_ms']!=row[4] or read_day_source_epoch_db(conn)!=epoch):
                        raise ValueError('actual DAY existing read snapshot differs')
                    work=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
                        " WHERE scope_sha256=? AND fact_kind='day' AND fact_key=?",(scope_sha,row[2])).fetchone()
                    if work is None or list(work[:3])!=state['snapshot_work']:
                        raise ValueError('actual DAY readback dirty work changed')
                    return tuple(row),tuple(work)
                observed,work=inventory._clean_read(conn,observe,holds)
                after=availability_time_interval_ms();pair=inventory.validate_inventory_clock_data(after)
                earlier=inventory.validate_inventory_clock_data(before)
                if pair[0]<earlier[0] or pair[1]<earlier[1]:raise ValueError('actual DAY read witness clock regressed')
                upper=max(observed[4],pair[1])
                body=dict(schema=1,kind='actual_day_snapshot_existing_read_ack_v1',snapshot_id=observed[0],
                    snapshot_sha256=observed[5],clock_before=before,clock_after=after,available_by_ms=upper)
                raw,sha=inventory._pack(body,4096)
                context['snapshot_witness']=(observed[0],scope_sha,observed[2],observed[5],upper,sha,raw)
                context['work'].append(('day',observed[2],work,None))
                next_state['phase']='publish_day';result_status='day_snapshot_read_witnessed'
        else:
            raise ValueError('actual original DAY audit phase differs')
        state_raw,state_sha=inventory._pack(next_state,16384)
        context['next_state']=(0 if state_row is None else state_row[0]+1,state_sha,state_raw)
        if os.environ.get('BOT_TIMEZONE','UTC')!=state['calendar_policy']:
            raise ValueError('actual DAY calendar changed; explicit cache requalification required')
        _commit_day_audit_step_db(host,conn,context)
        return dict(status=result_status,financial_authority=False)
    except BaseException as error:
        primary=error
        raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('DAY audit cleanup unconfirmed; source POST skipped')
            _assert_day_audit_sources_data(sources)
            domain._check_direct_owners(sources[3],fresh=True)
            inventory._post_sources(conn,holds,sources[1])
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'DAY audit source POST: ',failure)



def advance_actual_day_audit_db(host):
    """One actual source/cursor step in the existing original cash worker.

    Historical price/producer inventories are bootstrapped once. Thereafter
    original mutation PKs and native window members drive bounded refreshes.
    These caches are not exposed as qualified DAY snapshots.
    """
    from copy import deepcopy
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_day_schema26 as schema_owner
    from core import futrend_cash_publication_sql_v1 as publication
    from core.clock import availability_time_interval_ms
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import pack
    conn,wrapper=inventory._actor(host)
    probe_holds=inventory._bindings()[0]
    if not inventory._clean_read(conn,lambda:_actual_day_schema27_db(conn),probe_holds):
        return _advance_actual_day_audit_v1_db(host)
    sources=_prepare_day_audit_sources_data();holds=sources[0]
    scope,scope_sha=inventory._scope(host)
    now=inventory.validate_inventory_clock_data(availability_time_interval_ms())
    primary=None;context=None
    try:
        def begin():
            schema_owner.verify_futrend_day_schema26_db(conn)
            row,state=_read_day_audit_state_db(conn,scope_sha)
            return row,state,read_day_source_epoch_db(conn),inventory._cookies(conn)
        state_row,state,epoch,cookies=inventory._clean_read(conn,begin,holds)
        if state is None or state.get('schema')!=2:
            def bounds():
                trade=conn.execute('SELECT id FROM main.trades ORDER BY id DESC LIMIT 1').fetchone()
                producer=conn.execute('SELECT publication_sha256 FROM main.'+PUBLICATIONS+
                    ' INDEXED BY idx_futrend_day_publication_scope_v1 WHERE scope_sha256=? '
                    'ORDER BY publication_sha256 DESC LIMIT 1',(scope_sha,)).fetchone()
                return 0 if trade is None else trade[0],None if producer is None else producer[0]
            price_high,producer_high=inventory._clean_read(conn,bounds,holds)
            state=dict(schema=2,kind='actual_original_day_audit_cursor_v2',scope=scope,
                phase='bootstrap_prices',price_cursor=0,price_highwater=price_high,
                producer_cursor='',producer_highwater=producer_high,change_cursor=0,change_highwater=None,
                inventory_sequence=0,inventory_operation_id=None,inventory_phase=None,inventory_cursor=None,
                cache_chain_sha256=digest([]),coverage=None,dirty_row=None,dirty_cursor=None,
                undated_financial_debt=0,
                calendar_policy=os.environ.get('BOT_TIMEZONE','UTC'))
            state.update(_new_day_v2_state_fields(state_row,sources,scope))
        if (state.get('schema')!=2 or state.get('kind')!='actual_original_day_audit_cursor_v2'
                or state.get('scope')!=scope):raise ValueError('actual DAY audit scope/cursor differs')
        next_state=deepcopy(state)
        context=dict(scope=scope,scope_sha256=scope_sha,state_row=state_row,sources=sources,cookies=cookies,
            source_epoch=epoch,inventory_operation_id=state['inventory_operation_id'],
            observed_upper=now[1],
            markets=wrapper.base.markets,
            work=[],facts=[],totals=[],next_state=None,audit_state=next_state,
            v2=True,budget_error=RuntimeError('actual bounded DAY turn deferred'),write_limit=128,child_limit=16,component_profile=_day_component_profile_v2(sources),native_input_updates={},nodes=[])
        reserved_children=inventory._clean_read(conn,
            lambda:_primary_child_reservation_v2_db(conn,context,next_state),holds)
        # Reserve a conservative primary-unit upper bound and the cursor write.
        # Reconciliation subjects are limited to eight; all other primary units
        # already have a smaller fixed row bound. The final guard counts actual
        # staged rows/edges/seals, not this reservation estimate.
        context.update(write_limit=32,child_limit=max(0,16-reserved_children))
        inventory._clean_read(conn,lambda:_refresh_component_sources_v2_db(conn,context,next_state),holds)
        inventory._clean_read(conn,lambda:_consume_day_changes_v2_db(conn,context,next_state),holds)
        context['financial_pending']=inventory._clean_read(conn,
            lambda:_entry_pending_financial_work_v2_db(conn,scope_sha),holds)
        inventory._clean_read(conn,lambda:_handoff_entry_calculations_v2_db(conn,context,next_state),holds)
        inventory._clean_read(conn,lambda:_advance_day_prefix_v2_db(conn,context,next_state,now[1]),holds)
        inventory._clean_read(conn,lambda:_backfill_day_components_v2_db(conn,context,next_state),holds)
        phase=state['phase'];result_status='day_audit_progressed'
        context.update(write_limit=128,child_limit=16)
        def run_primary_unit():
            nonlocal result_status
            if phase=='bootstrap_prices':
                def read():
                    ids=conn.execute('SELECT id FROM main.trades WHERE id>? AND id<=? ORDER BY id LIMIT 17',
                        (state['price_cursor'],state['price_highwater'])).fetchall()
                    for (trade_id,) in ids[:16]:
                        _queue_day_audit_work_data(conn,context,'price',str(trade_id),dict(trade_id=trade_id))
                    return ids
                ids=inventory._clean_read(conn,read,holds)
                if ids:next_state['price_cursor']=ids[min(len(ids),16)-1][0]
                if len(ids)<=16:next_state['phase']='bootstrap_producers'
            elif phase=='bootstrap_producers':
                def read():
                    rows=[] if state['producer_highwater'] is None else conn.execute(
                        'SELECT publication_sha256 FROM main.'+PUBLICATIONS+
                        ' INDEXED BY idx_futrend_day_publication_scope_v1 WHERE scope_sha256=? '
                        'AND publication_sha256>? AND publication_sha256<=? ORDER BY publication_sha256 LIMIT 17',
                        (scope_sha,state['producer_cursor'],state['producer_highwater'])).fetchall()
                    for (key,) in rows[:16]:_queue_day_audit_work_data(conn,context,'producer',key,dict(publication_sha256=key))
                    return rows
                rows=inventory._clean_read(conn,read,holds)
                if rows:next_state['producer_cursor']=rows[min(len(rows),16)-1][0]
                if len(rows)<=16:next_state['phase']='changes'
            elif phase=='changes':
                next_state['phase']='inventory' if next_state.get('native_reconcile_due') else 'work'
            elif phase=='inventory':
                def read():
                    # Own original sequence/phase/PK, independent of latest.
                    # A window's ORIGINAL current match proves every observed
                    # member already exists in the independent local map. Only
                    # that window may skip takeover; later empty sets prove
                    # nothing about earlier unconsumed observations.
                    for _ in range(16):
                        row=conn.execute('SELECT operation_id,sequence FROM main.'+inventory.OPERATIONS+
                            ' WHERE scope_sha256=? AND sequence>? ORDER BY sequence LIMIT 1',
                            (scope_sha,next_state['inventory_sequence'])).fetchone()
                        if row is None:return None,None,False
                        progress=inventory._progress(conn,row[0])
                        if progress is not None and progress[1]=='rejected':
                            next_state['inventory_sequence']=row[1]
                            continue
                        window=inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,
                            operation_id=row[0],as_of_ms=now[1])
                        if window is None:return tuple(row),None,False
                        matched=inventory.read_actual_inventory_match_v2_db(conn,runtime_scope=scope,
                            operation_id=row[0],as_of_ms=now[1])
                        if (matched is not None and matched['matched'] is True
                                and matched['input_revision']==next_state['native_input_revision']):
                            next_state['inventory_sequence']=row[1]
                            continue
                        return tuple(row),window,False
                    return None,None,False
                selected,window,rejected=inventory._clean_read(conn,read,holds)
                if rejected:
                    next_state['inventory_sequence']=selected[1]
                    result_status='day_audit_rejected_window_skipped'
                elif selected is None or window is None:
                    next_state['phase']='work';result_status='day_audit_inventory_pending'
                else:
                    next_state.update(inventory_operation_id=selected[0],inventory_phase='subjects',inventory_cursor=None,
                        pending_inventory_sequence=selected[1],pending_inventory_window=window['source_refs'],
                        inventory_subject_debt=0,inventory_pid_debt=0)
                    next_state['phase']='inventory_members'
            elif phase=='inventory_members':
                operation=state['inventory_operation_id'];part=state['inventory_phase']
                def read_window():
                    return inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,operation_id=operation,as_of_ms=now[1])
                window=inventory._clean_read(conn,read_window,holds)
                if window is None or window['source_refs']!=state['pending_inventory_window']:
                    raise ValueError('actual retained DAY inventory window changed')
                if part=='subjects':
                    def read():
                        cursor=None if state['inventory_cursor'] is None else tuple(state['inventory_cursor'])
                        page=inventory.read_actual_inventory_subject_page_db(conn,operation_id=operation,
                            after_subject=cursor,limit=8)
                        for subject in page['rows']:
                            key=digest([subject['subject_kind'],subject['subject_key'],subject['alias_kind']])
                            job=None if subject['job_number'] is None else inventory.read_actual_inventory_order_job_db(conn,
                                operation_id=operation,job_number=subject['job_number'])
                            item=dict(schema=1,kind='actual_day_issuer_inventory_readback_v1',scope=scope,
                                operation_id=operation,subject=subject,order_readback=job,
                                native_uid_sha256=window['completion']['native_uid_sha256'],
                                available_by_ms=window['available_by_ms'],source_epoch=epoch,
                                source_refs=window['source_refs']+[subject['source_sha256']],financial_authority=False)
                            item['ownership']=_prepare_day_order_ownership_data(conn,context,scope,window,subject,job)
                            if item['ownership']['pending_reasons']:next_state['inventory_subject_debt']+=1
                            item['entry_id']=item['ownership']['entry_id'];item['position_id']=item['ownership']['position_id']
                            subject_input=dict(subject_kind=subject['subject_kind'],subject_key=subject['subject_key'],
                                alias_kind=subject['alias_kind'],subject=subject['subject'])
                            _stage_day_native_input_v2(context,'subject',key,'subjects',subject_input)
                            _prepare_day_audit_fact_data(conn,context,'subject',key,item)
                        return page
                    page=inventory._clean_read(conn,read,holds)
                    next_state['inventory_cursor']=page['next_subject']
                    if not page['has_more']:
                        next_state['inventory_phase']='history_second';next_state['inventory_cursor']=None
                else:
                    def read():
                        page=inventory.read_actual_inventory_member_page_db(conn,operation_id=operation,phase=part,
                            after_member_key=state['inventory_cursor'],limit=16)
                        for item in page['rows']:
                            member=item['member'];key=item['member_key']
                            if part=='funding_second':
                                old,previous=_read_day_audit_fact_db(conn,scope_sha,'event',key)
                                context['native_uid_sha256']=window['completion']['native_uid_sha256']
                                for native_phase in ('funding_first','funding_second'):
                                    _stage_day_native_input_v2(context,'event',key,native_phase,member)
                                # A repeated HTTP event alone does not invalidate a
                                # retained R1 result. The mutation pass supplies its
                                # actual result/receipt changes independently.
                                if old is None or previous.get('inventory_semantic_sha256')!=member['semantic_sha256']:
                                    _queue_day_audit_work_data(conn,context,'event',key,
                                        dict(event_id=key,inventory_semantic_sha256=member['semantic_sha256'],
                                             unqualified_economic_time_ms=member['settle_time_ms']),operation)
                            else:
                                old,previous=_read_day_audit_fact_db(conn,scope_sha,'position',key)
                                observations={} if previous is None or previous.get('operation_id')!=operation else dict(previous['observations'])
                                observations[part]=member
                                value=dict(schema=1,kind='actual_day_native_pid_inventory_readback_v1',scope=scope,
                                    position_id=key,operation_id=operation,observations=observations,
                                    native_uid_sha256=window['completion']['native_uid_sha256'],
                                    available_by_ms=window['available_by_ms'],source_epoch=epoch,
                                    source_refs=window['source_refs'],scope_order_quantity_exact=(
                                        pack(Fraction(0)) if previous is None else previous['scope_order_quantity_exact']),
                                    scope_priced_close_quantity_exact=(pack(Fraction(0)) if previous is None
                                        else previous['scope_priced_close_quantity_exact']),
                                    event_revision=0 if previous is None else previous['event_revision'],
                                    event_count=0 if previous is None else previous['event_count'],
                                    event_available_by_ms=window['available_by_ms'] if previous is None
                                        else previous['event_available_by_ms'],
                                    financial_authority=False)
                                for native_phase in (part.replace('_second','_first'),part):
                                    _stage_day_native_input_v2(context,'position',key,native_phase,member)
                                _prepare_day_audit_fact_data(conn,context,'position',key,value)
                                ownership=_day_pid_ownership_data(value,operation,window['completion']['native_uid_sha256'])
                                baseline=(window['available_by_ms'] if window['operation']['window_role']=='baseline'
                                    else window['operation']['baseline_read_upper_ms'])
                                if not ownership['qualified'] and not _day_pid_closed_before_baseline_data(value,operation,baseline):
                                    next_state['inventory_pid_debt']+=1
                        return page
                    page=inventory._clean_read(conn,read,holds)
                    next_state['inventory_cursor']=page['next_member_key']
                    if not page['has_more']:
                        next_state['inventory_cursor']=None
                        if part=='history_second':next_state['inventory_phase']='open_second'
                        elif part=='open_second':next_state['inventory_phase']='funding_second'
                        elif part=='funding_second':
                            # Sequence advances only after post-Work member readback.
                            next_state['inventory_phase']=None;next_state['phase']='work'
                            observed=window['operation'];role=observed['window_role']
                            start=(window['available_by_ms'] if role=='baseline'
                                else observed['baseline_read_upper_ms'])
                            until=(window['available_by_ms'] if role=='baseline' else
                                observed['until_ms'] if role=='forward' else observed['forward_until_ms'])
                            _integer(start);_integer(until)
                            if until<start:raise ValueError('actual DAY observed coverage frontier regressed')
                            debts=[]
                            if next_state['inventory_subject_debt']:debts.append('actual_original_issuer_readback_debt')
                            if next_state['inventory_pid_debt']:debts.append('actual_entire_pid_scope_inventory_debt')
                            next_state['native_retirement_due']=True
                            next_state['native_retirement_kind']=0
                            next_state['native_retirement_cursor']=''
                            next_state['phase']='retire_native_membership'
                            next_state['native_reconcile_due']=True
                            next_state['coverage']=dict(schema=1,kind='actual_forward_scope_inventory_coverage_v1',
                                operation_id=operation,native_uid_sha256=window['completion']['native_uid_sha256'],
                                baseline_operation_id=operation if role=='baseline' else observed['baseline_operation_id'],
                                covered_from_ms=start,covered_until_ms=until,available_by_ms=window['available_by_ms'],
                                qualified=not debts,pending_reasons=debts,source_refs=window['source_refs'],
                                qualification_scope='observed_authenticated_response_windows',
                                event_inventory_completeness='not_established_by_repeated_pages',
                                server_snapshot_atomicity_verified=False,historical_retention_verified=False,
                                revisit_after_ms=observed['revisit_after_ms'],financial_authority=False)
                            def dirty_days():
                                for stamp in (observed['since_ms'],until):
                                    day=_day_audit_calendar_data(stamp)['economic_day']
                                    _queue_day_audit_work_data(conn,context,'day',day,dict(day=day))
                            inventory._clean_read(conn,dirty_days,holds)
                        else:raise ValueError('actual DAY inventory phase differs')
            elif phase=='work':
                def read():
                    rows=[None if next_state['last_work_key'] is not None and kind<next_state['last_work_key'][0]
                        else conn.execute('SELECT fact_kind,fact_key,cause_epoch,operation_id,body_sha256,body '
                        'FROM main.'+DAY_AUDIT_WORK+' WHERE scope_sha256=? AND fact_kind=? AND fact_key>? ORDER BY fact_key LIMIT 1',
                        (scope_sha,kind,'' if next_state['last_work_key'] is None or kind!=next_state['last_work_key'][0]
                            else next_state['last_work_key'][1])).fetchone() for kind in ('entry','event','price','producer','seal_subjects')]
                    if not any(row is not None for row in rows) and next_state['last_work_key'] is not None:
                        next_state['last_work_key']=None
                        return read()
                    row=min((tuple(row) for row in rows if row is not None),
                        key=lambda item:item[:2],default=None)
                    return None if row is None else tuple(row)
                work=inventory._clean_read(conn,read,holds)
                if work is None:
                    if (next_state.get('pending_inventory_sequence',0)>next_state['inventory_sequence']
                            and next_state.get('inventory_operation_id') is not None):
                        next_state.update(phase='verify_observed_takeover',takeover_phase='subjects',
                            takeover_cursor=None,takeover_input_revision=next_state['native_input_revision'])
                        result_status='day_observed_takeover_readback_pending'
                        return
                    ready=_ready_day_v2_state(context,next_state)
                    if ready and not context['facts'] and not context['totals']:
                        next_state.update(phase='publish_day',qualification_epoch=epoch)
                        def dirty_current_day():
                            day=_day_audit_calendar_data(now[0])['economic_day']
                            _queue_day_audit_work_data(conn,context,'day',day,dict(day=day))
                        inventory._clean_read(conn,dirty_current_day,holds)
                    else:
                        next_state['phase']='inventory' if next_state.get('native_reconcile_due') else 'changes'
                        result_status='day_audit_inventory_qualification_pending'
                else:
                    kind,key,cause_epoch,operation,sha,raw=work
                    if any(item[0:2]==(kind,key) for item in context['work']):
                        result_status='day_audit_staged_work_wait_poll'
                        return
                    next_state['last_work_key']=[kind,key]
                    job=inventory._unpack(raw,sha,16384)
                    reader_profile={}
                    if kind=='price':value=read_actual_day_price_data(host,trade_id=job['trade_id'],as_of_ms=now[1],
                        _source_profile_sink=reader_profile)
                    elif kind=='producer':value=read_actual_day_producer_data(host,publication_sha256=job['publication_sha256'],as_of_ms=now[1],
                        _source_profile_sink=reader_profile)
                    elif kind=='event':
                        def event_inventory():
                            window=inventory.read_actual_inventory_window_db(conn,runtime_scope=scope,
                                operation_id=operation,as_of_ms=now[1])
                            if window is None:raise ValueError('actual event inventory read witness disappeared')
                            _,previous=_read_day_audit_fact_db(conn,scope_sha,'event',key)
                            return window,previous
                        actual_window,previous_event=inventory._clean_read(conn,event_inventory,holds)
                        inventory._clean_read(conn,lambda:_stage_day_event_native_inputs_v2_db(conn,context,operation,key),holds)
                        value=read_actual_day_native_event_data(host,operation_id=operation,event_id=key,
                            as_of_ms=now[1],after_admission_id=job.get('after_admission_id',0),
                            after_closed_generation=job.get('after_closed_generation',0),
                            admission_highwater=job.get('admission_highwater'),_source_profile_sink=reader_profile)
                        value=dict(value,inventory_semantic_sha256=job.get('inventory_semantic_sha256'),
                            inventory_operation_id=operation,inventory_first_available_by_ms=(actual_window['available_by_ms']
                                if previous_event is None else previous_event['inventory_first_available_by_ms']),
                            first_inventory_operation_id=(operation if previous_event is None
                                else previous_event['first_inventory_operation_id']))
                        if previous_event is not None:
                            if previous_event.get('native_uid_sha256') not in (None,actual_window['completion']['native_uid_sha256']):
                                raise ValueError('actual retained event UID changed')
                            for field in ('position_id','economic_time_ms'):
                                if field not in value and previous_event.get(field) is not None:
                                    value[field]=previous_event[field]
                        if 'economic_time_ms' not in value and 'unqualified_economic_time_ms' in job:
                            # Date-only placement of a real missing-source debt;
                            # no amount or receipt is supplied by this metadata.
                            value['economic_time_ms']=job['unqualified_economic_time_ms']
                        value=inventory._clean_read(conn,
                            lambda:_qualify_day_event_scope_data(conn,context,value),holds)
                    elif kind=='entry':
                        value=inventory._clean_read(conn,
                            lambda:_prepare_day_entry_projection_db(conn,context,job['entry_id']),holds)
                    elif kind=='seal_subjects':
                        def entry_subjects():
                            rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                                ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
                                "AND fact_kind='entry' AND fact_key>? ORDER BY fact_key LIMIT 17",
                                (scope_sha,job['position_id'],job['after_entry'])).fetchall()
                            for (entry,) in rows[:16]:
                                _queue_day_audit_work_data(conn,context,'seal',entry,dict(entry_id=entry))
                            return rows
                        entry_rows=inventory._clean_read(conn,entry_subjects,holds)
                        value=dict(status='actual_entry_seal_subjects_queued',financial_authority=False)
                    else:raise ValueError('actual DAY source work kind awaits its genuine inventory reader')
                    context['current_reader_profiles']=reader_profile.get('profiles',[])
                    _retain_day_reader_catalog_v2(next_state,context['current_reader_profiles'])
                    context['observed_upper']=inventory.validate_inventory_clock_data(availability_time_interval_ms())[1]
                    def retain():
                        nonlocal value
                        cache_key=key;keep=kind!='seal_subjects'
                        if kind=='producer' and value.get('entry_id') is not None:
                            cache_key=value['entry_id']
                            _,previous=_read_day_audit_fact_db(conn,scope_sha,kind,cache_key)
                            rank=lambda item:tuple(item[field] for field in
                                ('physical_revision','base_carrier_revision','admission_id'))
                            if previous is not None and rank(previous)>rank(value):keep=False
                        if kind=='entry' and value.get('position_id') is not None:
                            _,position=_read_day_audit_fact_db(conn,scope_sha,'position',value['position_id'])
                            if position is None:keep=False;context['retry_work']=True
                        if keep:
                            if kind=='event':
                                _,previous=_read_day_audit_fact_db(conn,scope_sha,kind,cache_key)
                                value=_prepare_day_event_revision_data(conn,context,previous,value)
                            previous=_prepare_day_audit_fact_data(conn,context,kind,cache_key,value)
                            if kind=='entry':_prepare_day_entry_quantity_delta_data(conn,context,previous,value)
                            if kind=='entry':_queue_day_audit_work_data(conn,context,'seal',key,dict(entry_id=key))
                        if keep and kind in ('price','producer'):
                            # Both subjects must lose or gain the actual cached contribution.
                            entries=dict.fromkeys(item.get('entry_id') for item in (previous,value)
                                if item is not None)
                            for entry in entries:
                                if entry is not None:
                                    _queue_day_audit_work_data(conn,context,'entry',entry,dict(entry_id=entry))
                    inventory._clean_read(conn,retain,holds)
                    remaining=None
                    if kind=='seal_subjects' and len(entry_rows)>16:
                        next_job=dict(job,after_entry=entry_rows[15][0]);raw_job,sha_job=inventory._pack(next_job,16384)
                        remaining=(epoch,operation,sha_job,raw_job)
                    if context.get('retry_work') is True:
                        remaining=work[2:];next_state['phase']='changes'
                    if kind=='event' and (value.get('has_more') is True or value.get('has_more_closed_generations') is True):
                        next_job=dict(job,admission_highwater=value['admission_highwater'])
                        if value.get('has_more') is True:
                            next_job['after_admission_id']=value['next_admission_id'];next_job['after_closed_generation']=0
                        if value.get('has_more_closed_generations') is True:next_job['after_closed_generation']=value['closed_generation']
                        raw_job,sha_job=inventory._pack(next_job,16384)
                        remaining=(epoch,operation,sha_job,raw_job)
                    context['work'].append((kind,key,work[2:],remaining))
                    next_state['cache_chain_sha256']=digest(dict(previous=state['cache_chain_sha256'],
                        kind=kind,key=key,source_epoch=epoch,value_sha256=digest(value)))
            elif phase=='retire_native_membership':
                inventory._clean_read(conn,lambda:_retire_native_membership_v2_db(conn,context,next_state),holds)
            elif phase=='verify_observed_takeover':
                inventory._clean_read(conn,lambda:_verify_observed_window_takeover_v2_db(conn,context,next_state),holds)
            elif phase=='qualify_pids':
                next_state.update(phase='work')
            elif phase=='publish_day':
                if not _ready_day_v2_state(context,next_state):
                    next_state['phase']='changes';result_status='day_audit_source_changed'
                else:
                    # A NEW snapshot is issued from this turn's actual current
                    # inputs/CAS. An already prepared snapshot is never re-epoched.
                    next_state['qualification_epoch']=epoch
                    def prepare():
                        row=conn.execute('SELECT fact_kind,fact_key,cause_epoch,operation_id,body_sha256,body '
                            'FROM main.'+DAY_AUDIT_WORK+" WHERE scope_sha256=? AND fact_kind='day' ORDER BY fact_key LIMIT 1",
                            (scope_sha,)).fetchone()
                        if row is None:return None,None
                        job=inventory._unpack(row[5],row[4],16384)
                        if job!=dict(day=row[1]):raise ValueError('actual DAY publication work differs')
                        return tuple(row),_prepare_actual_day_snapshot_v2_db(conn,context,next_state,row[1])
                    work,snapshot=inventory._clean_read(conn,prepare,holds)
                    if work is None:
                        next_state['phase']='changes';result_status='day_audit_current'
                    else:
                        context['snapshot_insert']=snapshot
                        next_state.update(phase='witness_day',snapshot_day=work[1],snapshot_sha256=snapshot[6],
                            snapshot_work=list(work[2:5]))
                        result_status='day_snapshot_committed_pending_read'
            elif phase=='witness_day':
                if state['qualification_epoch']!=epoch or not _ready_day_v2_state(context,next_state):
                    next_state['phase']='changes';result_status='day_audit_source_changed'
                else:
                    before=availability_time_interval_ms();inventory.validate_inventory_clock_data(before)
                    def observe():
                        row=conn.execute('SELECT snapshot_id,scope_sha256,economic_day,source_epoch,source_available_by_ms,'
                            'snapshot_sha256,CASE WHEN typeof(snapshot_body)=\'blob\' AND length(snapshot_body)<=262144 '
                            'THEN snapshot_body END FROM main.'+DAY_SNAPSHOTS+
                            ' INDEXED BY idx_futrend_day_snapshot_identity_v1 WHERE scope_sha256=? AND economic_day=? '
                            'AND source_epoch=? AND snapshot_sha256=?',
                            (scope_sha,state['snapshot_day'],epoch,state['snapshot_sha256'])).fetchone()
                        if row is None or row[6] is None:raise ValueError('actual retained DAY snapshot read unavailable')
                        body=inventory._unpack(row[6],row[5],262144)
                        if (body['scope']!=scope or body['day']!=row[2] or body['source_epoch']!=epoch
                                or body['source_available_by_ms']!=row[4] or read_day_source_epoch_db(conn)!=epoch):
                            raise ValueError('actual DAY existing read snapshot differs')
                        work=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
                            " WHERE scope_sha256=? AND fact_kind='day' AND fact_key=?",(scope_sha,row[2])).fetchone()
                        if work is None or list(work[:3])!=state['snapshot_work']:
                            raise ValueError('actual DAY readback dirty work changed')
                        return tuple(row),tuple(work)
                    observed,work=inventory._clean_read(conn,observe,holds)
                    after=availability_time_interval_ms();pair=inventory.validate_inventory_clock_data(after)
                    earlier=inventory.validate_inventory_clock_data(before)
                    if pair[0]<earlier[0] or pair[1]<earlier[1]:raise ValueError('actual DAY read witness clock regressed')
                    upper=max(observed[4],pair[1])
                    body=dict(schema=1,kind='actual_day_snapshot_existing_read_ack_v1',snapshot_id=observed[0],
                        snapshot_sha256=observed[5],clock_before=before,clock_after=after,available_by_ms=upper)
                    raw,sha=inventory._pack(body,4096)
                    context['snapshot_witness']=(observed[0],scope_sha,observed[2],observed[5],upper,sha,raw)
                    context['work'].append(('day',observed[2],work,None))
                    next_state['phase']='publish_day';result_status='day_snapshot_read_witnessed'
            else:
                raise ValueError('actual original DAY audit phase differs')
        phase_advanced,_=_day_turn_unit_v2_data(context,next_state,run_primary_unit)
        if not phase_advanced:result_status='day_audit_budget_wait_poll'
        _day_turn_unit_v2_data(context,next_state,
            lambda:inventory._clean_read(conn,lambda:_refresh_entry_binding_cursor_v2_db(conn,context,next_state),holds))
        if result_status=='day_audit_progressed' and (context.get('refresh_only') is True
                or not context['facts'] and not context['totals'] and not context.get('nodes')
                and not any(kind!='binding' for kind,key,old,new in context['work'])):
            result_status='day_binding_refresh_wait_poll'
        state_raw,state_sha=inventory._pack(next_state,16384)
        context['next_state']=(0 if state_row is None else state_row[0]+1,state_sha,state_raw)
        if os.environ.get('BOT_TIMEZONE','UTC')!=state['calendar_policy']:
            raise ValueError('actual DAY calendar changed; explicit cache requalification required')
        _commit_day_audit_step_db(host,conn,context)
        return dict(status=result_status,financial_authority=False)
    except BaseException as error:
        primary=error
        raise
    finally:
        try:
            if not publication._native_source_post_cleanup_clear(conn):
                raise RuntimeError('DAY audit cleanup unconfirmed; source POST skipped')
            _assert_day_audit_sources_data(sources)
            domain._check_direct_owners(sources[3],fresh=True)
            inventory._post_sources(conn,holds,sources[1])
        except BaseException as failure:
            if primary is None:raise
            inventory._note(primary,'DAY audit source POST: ',failure)


def _integer(value, minimum=1):
    if type(value) is not int or not minimum <= value < 2**63:
        raise ValueError('bounded exact economic DAY integer required')
    return value


def _position(value):
    if (type(value) is not str or not value.isascii() or not value.isdigit()
            or value.startswith('0') or len(value) > 20):
        raise ValueError('actual positive native position ID required')
    return value


def _calendar_at_ms(value, day_turn_owner, role):
    # Reuse the actual application's local calendar; this is event time,
    # never a receipt timestamp or the later time of posting a late event.
    from core import database
    from trading.futrend_cash_batch_plan import canonical
    _integer(value)
    turn_frame, turn_function = _actual_day_turn(role, day_turn_owner)
    requested = os.environ.get('BOT_TIMEZONE', 'UTC')
    if len(requested) > 128 or any(ord(character) < 32 for character in requested):
        raise DayDataUnavailable('actual DAY timezone identity is unsupported')
    date_function = database.utc_to_local_date_str
    bounds_function = database.local_day_utc_bounds
    date_code, bounds_code = date_function.__code__, bounds_function.__code__
    try:
        observed = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=value)
        day = date_function(observed)
        if type(day) is not str or len(day) != 10:
            raise DayDataUnavailable('actual economic local calendar unavailable')
        start, end = bounds_function(day)
        lower = datetime.strptime(start, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
        upper = datetime.strptime(end, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError) as error:
        raise DayDataUnavailable('economic timestamp outside supported calendar') from error
    if (not lower <= observed < upper or date_function.__code__ is not date_code
            or bounds_function.__code__ is not bounds_code):
        raise DayDataUnavailable('actual calendar bounds or source changed during preparation')
    calendar = dict(schema=1, kind='actual_economic_day_calendar_v1',
        requested_timezone=requested, effective_timezone=requested or 'UTC',
        economic_day=day, start_utc=start, end_utc=end)
    prepared = _DayCalendarPreparation(requested, date_function, bounds_function, canonical(calendar, 4096),
        turn_frame, day_turn_owner, turn_function)
    if not _matches_calendar_origin(prepared):
        raise DayDataUnavailable('actual calendar changed during preparation')
    return calendar, prepared


def _float_hex(value):
    if type(value) is not str or len(value) > 64:
        raise ValueError('bounded original binary64 hex operand required')
    try:
        parsed = float.fromhex(value)
    except (ValueError, OverflowError) as error:
        raise ValueError('original binary64 hex operand malformed') from error
    if not math.isfinite(parsed) or parsed.hex() != value:
        raise ValueError('canonical finite original binary64 hex operand required')
    return parsed


def prepare_native_day_data(*, runtime_scope, entry_id, publication_sha256,
        native_index, native_event_body, economic_owner, day_turn_owner):
    """Prepare one account-cash -F row, with no bot-allocation/commit claim.

    The original writer must independently bind this candidate to its real
    R7 cash record, complete member/R1/UID receipts and original transaction.
    Retained legacy events cannot create another native payment.
    """
    from trading.futrend_cash_batch_plan import canonical, digest, hash_text, token
    from trading.funding_settlement_cash_v2 import validate_settlement_event_body
    from trading.funding_settlement_projection_v2 import project_native_settlement_data
    from trading.funding_money_bridge_v3 import binary64_candidate_data
    from trading.funding_allocation_v3_r1 import authority_flags, rational
    scope_sha = _scope_data(runtime_scope)
    token(entry_id, 64); hash_text(publication_sha256)
    _integer(native_index, 0)
    if economic_owner != 'native_cash_v2':
        raise DayDataUnavailable('retained legacy or unknown cash has no new native DAY payment')
    body = validate_settlement_event_body(native_event_body)
    _position(body['position_id'])
    projection = project_native_settlement_data(body, source_record_refs=[digest(body), publication_sha256])
    exact = rational(projection['pnl_exact'])
    if exact != -rational(body['signed_cost_exact']):
        raise ValueError('actual native DAY sign conservation differs')
    conversion = binary64_candidate_data(projection['pnl_exact'])
    if conversion['candidate'] is None:
        raise DayDataUnavailable('native DAY SQL operand not representable')
    calendar, calendar_prepared = _calendar_at_ms(body['settle_time_ms'], day_turn_owner,
        'advance_actual_native_publication_db')
    day = calendar['economic_day']
    remainder = conversion['exact_remainder']
    data = dict(schema=4, kind='native_account_day_candidate_v4',
        observing_scope_sha256=scope_sha, observing_entry_id=entry_id,
        publication_sha256=publication_sha256,
        native_index=native_index, native_event_sha256=digest(body),
        economic_day=day, calendar=calendar, projection=projection, sql_conversion=conversion,
        authority_flags=authority_flags())
    packed = canonical(data, 16384)
    calendar_prepared = _bind_projection_calendar(calendar_prepared, packed)
    row = dict(zip(NATIVE_COLUMNS[1:], (publication_sha256, native_index,
        entry_id, scope_sha, body['position_id'], day, projection['pnl_exact']['num'],
        projection['pnl_exact']['den'], conversion['candidate']['hex'],
        remainder['num'], remainder['den'], packed)))
    # The genuine writer attaches its actual R7 cash_record_id after its real
    # SQL insert/read. No invented SQL identity enters precomputed DATA.
    return dict(row_without_id=row, projection=data, calendar_prepared=calendar_prepared)


def prepare_price_day_data(*, runtime_scope, position_id,
        original_payload, actual_B_hex, day_turn_owner):
    """Prepare exact P+B from the original proposed tuple, without fake readback.

    This function deliberately creates no original_sql_readback_matches or
    receipt fields. Only the original writer/reader can prove actual storage.
    """
    from core.database import validate_futrend_normalized_trade_payload
    from trading.futrend_cash_batch_plan import canonical, digest, token
    from trading.funding_allocation_v3_r1 import authority_flags, pack
    from trading.funding_money_bridge_v3 import binary64_candidate_data
    from trading.native_cash_price_evidence_v4 import validate_native_cash_price_evidence
    from trading.funding_evidence import decode_funding_evidence
    scope_sha = _scope_data(runtime_scope)
    _position(position_id)
    payload = validate_futrend_normalized_trade_payload(original_payload)
    evidence = validate_native_cash_price_evidence(decode_funding_evidence(payload['funding_evidence_json']))
    token(payload['entry_id'], 64)
    b = _float_hex(actual_B_hex)
    if (type(payload['profit_usdt']) is not float or not math.isfinite(payload['profit_usdt'])
            or type(payload['funding_paid']) is not float or payload['funding_paid'].hex() != actual_B_hex):
        raise DayDataUnavailable('actual original net profit and subtracted B operand required')
    if (evidence['actual_subtracted_B']['hex'] != actual_B_hex
            or evidence['scope'] != runtime_scope or evidence['position_id'] != position_id):
        raise ValueError('actual price evidence B operand differs')
    stored = Fraction.from_float(payload['profit_usdt'])
    funding = Fraction.from_float(b)
    price = stored + funding
    stamp = datetime.fromisoformat(payload['sell_time'])
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    utc_stamp = stamp.astimezone(timezone.utc)
    delta = utc_stamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
    milliseconds = (delta.days * 86400 + delta.seconds) * 1000 + delta.microseconds // 1000
    calendar, calendar_prepared = _calendar_at_ms(milliseconds, day_turn_owner, 'commit_native_cash_trade_db')
    day = calendar['economic_day']
    conversion = binary64_candidate_data(pack(price))
    if conversion['candidate'] is None:
        raise DayDataUnavailable('price DAY SQL operand not representable')
    data = dict(schema=4, kind='original_price_day_candidate_v4', scope_sha256=scope_sha,
        entry_id=payload['entry_id'], position_id=position_id,
        payload_sha256=digest(payload), economic_time_ms=milliseconds, economic_day=day, calendar=calendar,
        stored_net_profit_exact=pack(stored), actual_B_hex=actual_B_hex,
        actual_B_exact=pack(funding), pnl_exact=pack(price), sql_conversion=conversion,
        authority_flags=authority_flags())
    packed = canonical(data, 16384)
    calendar_prepared = _bind_projection_calendar(calendar_prepared, packed)
    row = dict(zip(PRICE_COLUMNS[1:], (payload['entry_id'], scope_sha,
        position_id, day, actual_B_hex, packed)))
    # Bind the actual assigned trade_id only in the original writer. Preparing
    # this tuple before SQL reservation never fabricates a post-insert read.
    return dict(row_without_id=row, projection=data, calendar_prepared=calendar_prepared)


def _read_no_send_subject_rows_db(conn, symbol, entry_id, *, old_entry_id=None):
    """Bounded full pre/postimages for one actual entry, never scope from PK."""
    import json
    size=conn.execute("SELECT typeof(extra_json),length(CAST(extra_json AS BLOB)) "
        "FROM main.bot_open_positions WHERE bot_name='FUTREND' AND symbol=?",(symbol,)).fetchone()
    if size is not None and size[0]!='null' and (size[0]!='text' or not 0<size[1]<=131072):
        raise ValueError('bounded actual no-send claim required')
    def row(sql,args):
        cursor=conn.execute(sql,args)
        value=cursor.fetchone()
        if value is None:return None
        names=tuple(item[0] for item in cursor.description)
        if len(names)>64:raise ValueError('bounded original no-send row required')
        return dict(zip(names,tuple(value)))
    claim=row("SELECT * FROM main.bot_open_positions WHERE bot_name='FUTREND' AND symbol=?",(symbol,))
    reservation=row('SELECT * FROM main.portfolio_reservations WHERE intent_id=?',(entry_id,))
    intent=row('SELECT * FROM main.order_intents WHERE intent_id=?',(entry_id,))
    episode=row('SELECT * FROM main.futrend_episode_intents_v1 WHERE intent_id=?',(entry_id,))
    old_reservation=(None if old_entry_id is None else
        row('SELECT * FROM main.portfolio_reservations WHERE intent_id=?',(old_entry_id,)))
    return claim,reservation,intent,episode,old_reservation


def _read_no_send_reclaim_pins_db(conn, *, scope, symbol, old_claim, as_of_ms):
    """Read existing generation membership; issue no seal, anchor or ACK."""
    import json
    from core import futrend_entry_finance_seal_v1 as seal
    from core import futrend_native_terminal_v1 as terminal
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import rational
    from trading.funding_allocation_v3_r1 import decimal_fraction
    if old_claim is None:return None
    if _actual_day_schema27_db(conn):
        return _read_no_send_reclaim_pins_v2_db(conn,scope=scope,symbol=symbol,old_claim=old_claim,as_of_ms=as_of_ms)
    if str(old_claim['state']).strip().upper() not in ('CLOSED','FLAT'):
        raise ValueError('existing active claim is not a fresh no-send generation')
    extra=json.loads(old_claim['extra_json'])
    old_entry=extra.get('entry_id')
    identity=normalize_entry_position_identity(extra.get('entry_position_identity_v1'),
        entry_id=old_entry,symbol=symbol+'/USDT:USDT')
    retained=seal.read_actual_entry_finance_header_db(conn,runtime_scope=scope,
        entry_id=old_entry,as_of_ms=as_of_ms)
    if retained is None:raise ValueError('retained prior entry seal pending')
    header=retained['header'];scope_sha=_scope_data(scope)
    entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',old_entry)
    if (entry_row is None or header['entry_projection_sha256']!=entry_row[-2]
            or entry is None or entry.get('entry_id')!=old_entry or entry.get('scope')!=scope
            or entry.get('position_id')!=identity['position_id']
            or entry.get('price_quantity_complete') is not True):
        raise ValueError('retained old entry projection changed')
    fields=('schema','kind','entry_id','position_id','scope','source_epoch','price_quantity_complete',
        'entry_open_ms','terminal_fill_ms','members','available_by_ms','priced_close_quantity_exact')
    if header.get('entry_projection')!={key:entry[key] for key in fields}:
        raise ValueError('retained old entry member projection differs')
    pid=identity['position_id']
    pid_row,position=_read_day_audit_fact_db(conn,scope_sha,'position',pid)
    high=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
        "AND fact_kind='event' ORDER BY fact_key DESC LIMIT 1",(scope_sha,pid)).fetchone()
    inventory=dict(order='native_event_id_lexicographic_v1',
        event_count=None if position is None else position['event_count'],
        pass_highwater=None if high is None else high[0])
    if (position is None or header.get('position_id')!=pid
            or header.get('event_revision')!=position['event_revision']
            or header.get('event_inventory')!=inventory
            or retained['seal']['event_count']!=inventory['event_count']):
        raise ValueError('retained old PID event revision changed')
    members=entry['members']
    if not _complete_entry_physical_quantity_data(members,entry['priced_close_quantity_exact']):
        raise ValueError('bounded complete old physical members required')
    keys=tuple((m['consumer_id'],m['trade_id'],m['original_payload_sha256']) for m in members)
    if (len(set(keys))!=len(keys) or len({m['consumer_id'] for m in members})!=len(keys)
            or len({m['trade_id'] for m in members})!=len(keys)
            or sum((rational(m['quantity_exact']) for m in members),Fraction(0))
                !=rational(entry['priced_close_quantity_exact'])
            or rational(entry['priced_close_quantity_exact'])!=decimal_fraction(identity['filled_contracts'],positive=True)):
        raise ValueError('old complete physical quantity differs')
    prices=[]
    for member in members:
        price_row,price=_read_day_audit_fact_db(conn,scope_sha,'price',str(member['trade_id']))
        if (price_row is None or price is None or price.get('scope')!=scope
                or price.get('entry_id')!=old_entry or price.get('position_id')!=pid
                or price.get('consumer_id')!=member['consumer_id']
                or price.get('payload_sha256')!=member['original_payload_sha256']
                or price.get('pnl_exact')!=member['price_exact']):
            raise ValueError('old retained financial member differs')
        prices.append((member['trade_id'],price_row[0],price_row[-2]))
    anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=scope,
        symbol=symbol,entry_id=old_entry)
    reference=header.get('anchor')
    if (anchor is None or type(reference) is not dict or anchor['entry_identity']!=identity
            or anchor['position_id']!=pid or anchor['final_native_fill_ms']!=entry['terminal_fill_ms']
            or anchor['funding_until_ms']<entry['terminal_fill_ms']
            or any(reference.get(name)!=anchor[name] for name in ('anchor_id','anchor_payload_sha256',
                'symbol','publication_sha256','completion_root','checkpoint_sha256','totals_root',
                'funding_until_ms','final_native_fill_ms','source_available_by_ms'))):
        raise ValueError('retained old terminal generation differs')
    completion=conn.execute('SELECT completion_root,checkpoint_sha256 '
        'FROM main.futrend_cash_publication_completions_v4 WHERE publication_sha256=?',
        (anchor['publication_sha256'],)).fetchone()
    if completion is None or tuple(completion)!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('retained terminal completion changed')
    return dict(old_entry_id=old_entry,position_id=pid,header=retained,
        entry_pin=(entry_row[0],entry_row[-2]),pid_pin=(pid_row[0],pid_row[-2]),
        event_inventory=inventory,price_pins=prices,anchor=anchor,physical_keys=keys,
        projection_sha256=digest(dict(entry_sha256=entry_row[-2],pid_sha256=pid_row[-2],
            price_pins=prices,run_sha256=retained['run_sha256'],seal=retained['seal'],
            witness=retained['witness'],anchor_sha256=anchor['anchor_payload_sha256'],
            physical_keys=keys,event_inventory=inventory)))


def prepare_actual_no_send_baseline(host, symbol, *, entry_id):
    """Actual strict baseline plus bounded old-generation retention, before locks.

    The existing immutable DAG readers require idle SQLite. Their results are
    joined only after a second full epoch/schema/subject CAS, never by borrowing
    a transaction or the cash worker's frame. Missing legacy evidence stays None.
    """
    import sqlite3,json
    from core import database, futrend_cash_publication_sql_v1 as publication
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import futrend_entry_finance_seal_v1 as seal
    from core import futrend_native_terminal_v1 as terminal
    from core.clock import availability_time_interval_ms
    from trading.native_training_qualification import _origin
    from trading.futures_reduce_fill_ledger import runtime_scope
    from trading.futrend_cash_batch_plan import digest
    scope=runtime_scope(host);conn=database.get_connection();day=database.get_local_today_str()
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('idle actual no-send baseline connection required')
    specs=[(__name__,name) for name in ('_read_no_send_subject_rows_db','_read_no_send_reclaim_pins_db','_read_no_send_reclaim_pins_v2_db','_actual_day_schema27_db',
        '_read_day_audit_fact_db','read_actual_futrend_day_v4','read_day_source_epoch_db')]
    specs += [(seal.__name__,'read_actual_entry_finance_header_v2_db'),(seal.__name__,'read_actual_entry_finance_header_db'),(seal.__name__,'verify_schema_v1'),
        (terminal.__name__,'read_actual_native_terminal_anchor_db'),(terminal.__name__,'validate_native_terminal_anchor_data'),
        (publication.__name__,'_prepare_certified_totals_db'),(publication.__name__,'_certified_totals_db'),
        (dag.__name__,'_read_actual_replay_values_db'),
        ('trading.original_position_identity','normalize_entry_position_identity'),
        ('core.clock','availability_time_interval_ms')]
    holds=[]
    for module,name in specs:
        fn,proof=_origin(module,name)
        if not proof.matches(fn):raise ValueError('actual no-send baseline source differs')
        holds.append((module,name,fn,proof))
    def source_post():
        for module,name,fn,proof in holds:
            if getattr(sys.modules[module],name) is not fn or not proof.matches(fn):
                raise ValueError('actual no-send baseline source changed')
    clock=availability_time_interval_ms()
    if (type(clock) not in (tuple,list) or len(clock)!=2
            or any(type(v) is not int for v in clock) or not 0<clock[0]<=clock[1]):
        raise ValueError('actual no-send observation clock required')
    def read():
        current=read_day_source_epoch_db(conn)
        cookies=(conn.execute('PRAGMA main.schema_version').fetchone()[0],
            conn.execute('PRAGMA temp.schema_version').fetchone()[0])
        actual=read_actual_futrend_day_v4(scope,day,connection=conn,as_of_ms=clock[0],require_current=True)
        if actual['qualified'] is not True:return None
        rows=_read_no_send_subject_rows_db(conn,symbol,entry_id)
        if any(value is not None for value in rows[1:4]):return None
        reclaim=_read_no_send_reclaim_pins_db(conn,scope=scope,symbol=symbol,
            old_claim=rows[0],as_of_ms=clock[0])
        old_entry=None if reclaim is None else reclaim['old_entry_id']
        if old_entry==entry_id:raise ValueError('no-send requires a fresh entry identity')
        rows=_read_no_send_subject_rows_db(conn,symbol,entry_id,old_entry_id=old_entry)
        if database.get_local_today_str()!=day:raise ValueError('no-send baseline crossed calendar')
        return dict(epoch=current,cookies=cookies,day=day,scope_sha256=_scope_data(scope),
            actual=actual,rows=rows,old_entry_id=old_entry,reclaim=reclaim)
    def transaction_read():
        try:
            conn.execute('BEGIN');result=read();conn.commit();return result
        except BaseException:
            if conn.in_transaction:conn.rollback()
            raise
    first=transaction_read()
    if first is None:
        source_post();return None
    reclaim=first['reclaim'];certified=None;completion=None
    if reclaim is not None:
        anchor=reclaim['anchor']
        certified=publication._prepare_certified_totals_db(conn,anchor['publication_sha256'])
        data=certified.data
        if (data['header']['scope']!=scope or data['header']['entry_id']!=reclaim['old_entry_id']
                or data['header']['position_id']!=reclaim['position_id']
                or data['header']['native_account_uid_sha256']!=reclaim['header']['header']['coverage']['native_uid_sha256']
                or data['summary']['totals_root']!=anchor['totals_root']):
            raise ValueError('retained old publication membership differs')
        completion=dag._read_actual_replay_values_db(conn,(anchor['completion_root'],))[0]
        if (type(completion) is not dict or set(completion)!={'schema','kind','publication_sha256',
                'publication_root','totals_root','physical_trade_keys','checkpoint_sha256'}
                or type(completion['schema']) is not int or completion['schema']!=4
                or completion['kind']!='actual_physical_price_completion_v4'
                or completion['publication_sha256']!=anchor['publication_sha256']
                or completion['publication_root']!=data['summary']['publication_root']
                or completion['totals_root']!=anchor['totals_root']
                or completion['checkpoint_sha256']!=anchor['checkpoint_sha256']):
            raise ValueError('retained old completion root differs')
        keys=completion['physical_trade_keys']
        if type(keys) is not list or not 1<=len(keys)<=128:
            raise ValueError('bounded old completion members required')
        if any(type(k) is not dict or set(k)!={'consumer_id','trade_key'}
                or type(k['trade_key']) is not dict or set(k['trade_key'])!={'trade_id','payload_sha256'} for k in keys):
            raise ValueError('old completion member shape differs')
        actual=tuple((k['consumer_id'],k['trade_key']['trade_id'],k['trade_key']['payload_sha256']) for k in keys)
        if actual!=reclaim['physical_keys']:raise ValueError('retained old complete trade membership differs')
    try:
        conn.execute('BEGIN')
        final=read()
        if final!=first:raise ValueError('actual no-send baseline revision changed')
        if certified is not None:publication._certified_totals_db(conn,certified.data,prepared=certified)
        conn.commit()
    except BaseException:
        if conn.in_transaction:conn.rollback()
        raise
    source_post()
    actual=first['actual']
    return dict(epoch=first['epoch'],cookies=first['cookies'],day=day,scope_sha256=first['scope_sha256'],
        rows=first['rows'],old_entry_id=first['old_entry_id'],
        snapshot_sha256=actual['source_refs'][0],witness_sha256=actual['source_refs'][1],
        finance_projected_sha256=digest(dict(snapshot=actual['source_refs'],
            old_projection_sha256=None if reclaim is None else reclaim['projection_sha256'],
            completion=completion)),reclaim=reclaim)


def day_coverage_schema_records_v2():
    """Schema27 records; legacy Schema26 SQL remains a separate exact profile."""
    records=day_coverage_schema_records_v1()
    old="'day','seal','seal_subjects'))"
    changed=[]
    for kind,name,owner,sql in records:
        if kind=='table' and name==DAY_AUDIT_WORK:
            if sql.count(old)!=1:raise ValueError('original DAY Work SQL profile differs')
            sql=sql.replace(old,"'day','seal','seal_subjects','binding'))")
        if kind=='table' and name==DAY_AUDIT_FACTS:
            sql=sql.replace('length(body)<=262144','length(body)<=524288')
            sql=sql.replace('PRIMARY KEY(scope_sha256,fact_kind,fact_key)',"native_uid_sha256 TEXT CHECK(native_uid_sha256 IS NULL OR length(native_uid_sha256)=64), native_economic_time_ms INTEGER CHECK(native_economic_time_ms IS NULL OR (typeof(native_economic_time_ms)='integer' AND native_economic_time_ms BETWEEN 1 AND 9223372036854775807)), native_input_generation TEXT CHECK(native_input_generation IS NULL OR length(native_input_generation)=64), native_semantic_sha256 TEXT CHECK(native_semantic_sha256 IS NULL OR length(native_semantic_sha256)=64), PRIMARY KEY(scope_sha256,fact_kind,fact_key)")
        changed.append((kind,name,owner,sql))
    changed.append(('index','idx_futrend_day_native_event_time_v2',DAY_AUDIT_FACTS,
        'CREATE INDEX idx_futrend_day_native_event_time_v2 ON '+DAY_AUDIT_FACTS+
        '(scope_sha256,fact_kind,native_input_generation,native_uid_sha256,native_economic_time_ms,fact_key)'))
    return tuple(changed)


def _actual_day_schema_records_db(conn):
    marker=tuple(tuple(row) for row in conn.execute(
        'SELECT version FROM main.schema_versions WHERE version=27 LIMIT 2'))
    if marker not in ((),((27,),)):raise ValueError('ambiguous original Schema27 marker')
    return day_coverage_schema_records_v2() if marker else day_coverage_schema_records_v1()


def _actual_day_schema27_db(conn):
    marker=tuple(tuple(row) for row in conn.execute(
        'SELECT version FROM main.schema_versions WHERE version=27 LIMIT 2'))
    if marker not in ((),((27,),)):raise ValueError('ambiguous original Schema27 marker')
    return bool(marker)


def _day_source_owners_data(extra):
    """Original Domain prefix plus actual direct owners, held before helper calls."""
    from types import ModuleType
    from trading import allocation_domain_equivalence_v1 as domain, allocation_replay_basis_v1 as replay
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.native_training_qualification import _origin
    def qualified(module,name):
        fn,pin=_origin(module.__name__,name)
        if getattr(module,name) is not fn or not pin.matches(fn):
            raise ValueError('actual DAY DirectOwner bootstrap role differs')
        return fn,pin
    owner_fn,owner_pin=qualified(domain,'_owner')
    codec_fn,codec_pin=qualified(domain,'_codec')
    witness_fn,witness_pin=qualified(domain,'_direct_owner_witness')
    check_fn,check_pin=qualified(domain,'_check_direct_owners')
    owner=owner_fn();codec=codec_fn()
    modules=[domain,owner,replay,codec,dag]
    for module in extra:
        if type(module) is not ModuleType:raise ValueError('actual DAY direct module required')
        if module not in modules:modules.append(module)
        if module.__name__=='core.funding_settlement_cash_sql_v2':
            fn,pin=qualified(module,'_owner');value=fn()
            if not pin.matches(fn) or getattr(module,'_owner') is not fn:
                raise ValueError('actual cash direct owner changed')
            if value not in modules:modules.append(value)
    owners=tuple(witness_fn(module) for module in modules)
    if (domain._owner is not owner_fn or domain._codec is not codec_fn
            or domain._direct_owner_witness is not witness_fn or domain._check_direct_owners is not check_fn
            or not owner_pin.matches(owner_fn) or not codec_pin.matches(codec_fn)
            or not witness_pin.matches(witness_fn) or not check_pin.matches(check_fn)):
        raise ValueError('actual DAY DirectOwner bootstrap changed')
    check_fn(owners)
    return owners


def _day_component_profile_v2(sources):
    """Whole original source digests already held by this real actor turn."""
    from trading.futrend_cash_batch_plan import digest
    return digest(dict(schema=2,kind='original_day_component_source_profile_v2',
        direct_owners=[dict(module=row[0].__name__,source_sha256=row[2]) for row in sources[3]]))


def _capture_day_reader_profile_v2(sink,owners):
    """Plain source DATA from the real reader; it is not an admission/ACK."""
    if sink is None:return
    frame=sys._getframe(1)
    try:
        allowed=(read_actual_day_native_event_data,_read_actual_day_closed_event_data,
            read_actual_day_price_data,read_actual_day_producer_data)
        if (not any(frame.f_code is fn.__code__ and frame.f_globals is fn.__globals__ for fn in allowed)
                or frame.f_locals.get('_source_profile_sink') is not sink or type(sink) is not dict
                or set(sink)-{'profiles'}):
            raise ValueError('actual original DAY reader source DATA caller required')
    finally:del frame
    profiles=sink.setdefault('profiles',[])
    if type(profiles) is not list or len(profiles)>=4:
        raise ValueError('bounded actual DAY reader profile list required')
    profiles.append([dict(module=row[0].__name__,source_sha256=row[2]) for row in owners])


def _day_component_vector_v2(kind,key,value):
    """Closed operands of the seven original readers; fresh validation is separate."""
    # Lists correspond to actual original return operands. Missing operands and
    # explicit debt are retained as None/status, never replaced by zero.
    fields={
        'price':('schema','kind','status','trade_id','scope','entry_id','consumer_id','position_id',
            'evidence_version','economic_time_ms','original_payload','pnl_exact','actual_subtracted_B_exact',
            'payload_sha256','pending_reasons'),
        'event':('schema','kind','status','scope','evidence_kind','native_uid_sha256','position_id',
            'native_event_id','cash_record_id','entry_id','economic_time_ms','components','unresolved',
            'exhaustive','signed_native_cost_exact','original_result_seal','allocation_receipt_id',
            'allocation_receipt_sha256','closed_generation','applied_generation','coupled_scope_equation',
            'scope_cash_qualified','pending_reasons','allocation_pending_reasons','inventory_semantic_sha256',
            'inventory_first_available_by_ms','first_inventory_operation_id','event_counted_pid'),
        'producer':('schema','kind','status','scope','native_uid_sha256','entry_id','position_id',
            'native_symbol','position_type','physical_revision','base_carrier_revision','physical_set_sha256',
            'entry_order_id','entry_client_order_id','position_created_ms','entry_open_ms','hold_contracts_exact',
            'close_contracts_exact','position_state','position_drop','activity_since_ms','activity_until_ms',
            'native_identity','consumers','physical_fragments','pending_reasons'),
        'subject':('schema','kind','scope','subject','ownership','entry_id','position_id','native_uid_sha256'),
        'order':('schema','kind','scope','entry_id','position_id','native_order','native_uid_sha256',
            'entry_mapping_ambiguous','pending_reasons'),
        'position':('schema','kind','scope','position_id','observations','native_uid_sha256',
            'scope_order_quantity_exact','scope_priced_close_quantity_exact','event_revision','event_count'),
        'entry':('schema','kind','scope','entry_id','position_id','price_quantity_complete',
            'position_count_eligible','position_count_pending','economic_time_ms','entry_open_ms','terminal_fill_ms',
            'event_coverage_complete','members','priced_close_quantity_exact','pending_reasons')}
    if kind not in fields or type(value) is not dict or value.get('financial_authority') is not False:
        raise ValueError('actual original component DATA required')
    operands={name:value.get(name) for name in fields[kind]}
    # Native parser semantics exclude only the already-defined raw wire digest;
    # their actual validated semantic hash and every typed native operand stay.
    if kind=='position' and type(operands['observations']) is dict:
        operands['observations']={phase:{name:item for name,item in row.items()
            if name!='native_row_sha256'} for phase,row in operands['observations'].items()}
    if kind=='subject' and type(operands['subject']) is dict:
        subject=operands['subject']
        operands['subject']={name:subject.get(name) for name in
            ('subject_kind','subject_key','alias_kind','subject')}
    return dict(schema=2,kind='original_day_calculation_inputs_v2',fact_kind=kind,fact_key=key,operands=operands)


def _prepare_day_json_node_v2(value):
    """One bounded canonical DATA node; no public source or financial authority."""
    from trading.allocation_replay_basis_v1 import NodeWriter
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.futrend_cash_batch_plan import canonical
    raw=canonical(value,524288)
    writer=NodeWriter();handle=writer.encode(dict(canonical_data_utf8=raw.decode('utf-8')))
    records=[dict(sha256=key,body=body) for key,body in writer.nodes.items()]
    prepared=dag._prepare_replay_node_page(records)
    return handle['ref'],prepared[0]


def _read_day_json_node_v2_db(conn,root):
    """Read one sealed source DATA node on the caller's actual read snapshot."""
    import json
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.allocation_replay_basis_v1 import node_bytes,node_key,NodeReader
    from trading.futrend_cash_batch_plan import canonical
    rows=dag._read_replay_node_page_db(conn,(root,))
    row=rows[0];body=json.loads(row['body'])
    if node_key(body)!=root or node_bytes(body)!=row['body'] or row['children']:
        raise ValueError('actual one-node canonical DAY DATA differs')
    data=NodeReader(lambda key:body if key==root else None).value(dict(ref=root))
    if type(data) is not dict or set(data)!={'canonical_data_utf8'} or type(data['canonical_data_utf8']) is not str:
        raise ValueError('actual closed DAY DATA node required')
    value=json.loads(data['canonical_data_utf8'])
    if canonical(value,524288).decode('utf-8')!=data['canonical_data_utf8']:
        raise ValueError('actual DAY DATA canonical projection differs')
    return value


def _day_cached_projection_data(raw,sha):
    """Legacy projection stays exact; DATA2 envelope has its own bounded schema."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import hash_text
    value=inventory._unpack(raw,sha,524288)
    if type(value) is dict and value.get('kind')=='actual_source_bound_day_component_v2':
        fields={'schema','kind','fact_kind','fact_key','projection','calc_root','inputs_root',
            'validation_root','source_profile','profile_vector','native_inputs','ledger_generation','pid_debt','subject_debt','completed_entry','financial_authority'}
        if (set(value)!=fields or type(value['schema']) is not int or value['schema']!=2
                or value['financial_authority'] is not False or type(value['projection']) is not dict
                or value['projection'].get('financial_authority') is not False):
            raise ValueError('actual source-bound DAY component differs')
        inventory._pack(value['projection'],262144)
        for name in ('calc_root','inputs_root','validation_root','source_profile','ledger_generation'):
            hash_text(value[name])
        if (any(type(value[name]) is not int or value[name] not in (0,1) for name in ('pid_debt','subject_debt'))
                or type(value['native_inputs']) is not dict):raise ValueError('actual typed component debt/input map required')
        phases=('subjects','history_first','history_second','open_first','open_second',
            'funding_first','funding_second','orders_first','orders_second')
        if any(phase not in phases for phase in value['native_inputs']):raise ValueError('actual native input phase differs')
        for phase,item in value['native_inputs'].items():
            expected={'member_key','semantic_sha256'}|({'native_uid_sha256','economic_time_ms'} if phase.startswith('funding_') else set())
            if type(item) is not dict or set(item)!=expected or type(item['member_key']) is not str:
                raise ValueError('actual native input member shape differs')
            hash_text(item['semantic_sha256'])
            if phase.startswith('funding_'):
                hash_text(item['native_uid_sha256']);_integer(item['economic_time_ms'])
        meta={name:value[name] for name in fields if name not in ('projection','financial_authority')}
        inventory._pack(meta,16384)
        return dict(value['projection'],_day_component_v2=meta)
    inventory._pack(value,262144)
    return value


def _prepare_day_component_envelope_v2(conn,context,kind,key,value,previous):
    from copy import deepcopy
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    value=dict(value);value.pop('_day_component_v2',None)
    vector=_day_component_vector_v2(kind,key,value)
    profile_vector=dict(controller=context['component_profile'],
        dependency_profile=digest(context['audit_state']['dependency_profile']),
        reader_profiles=context.get('current_reader_profiles',[]))
    profile=digest(profile_vector)
    calc_root=digest(dict(profile=profile,inputs=vector))
    root,nodes=_prepare_day_json_node_v2(vector)
    context.setdefault('nodes',[]).append(nodes)
    old=None if previous is None else previous.get('_day_component_v2')
    if old is not None and old.get('ledger_generation')!=context['audit_state']['ledger_generation']:old=None
    native={} if old is None else deepcopy(old['native_inputs'])
    for phase,item in context.get('native_input_updates',{}).get((kind,key),{}).items():
        if item is None:native.pop(phase,None)
        else:native[phase]=item
    if old is None:context['audit_state']['component_fact_counts'][kind]+=1
    if kind=='event':
        count=lambda item:int(item is not None and bool(item.get('allocation_pending_reasons')))
        context['audit_state']['individual_allocation_unknown_count']+=count(value)-(count(previous) if old is not None else 0)
    before_native={} if old is None else old['native_inputs']
    if native!=before_native:
        counters=context['audit_state']['native_input_counts']
        before={} if old is None else old['native_inputs']
        for phase in set(before)|set(native):
            counters[phase]=counters.get(phase,0)+int(phase in native)-int(phase in before)
            if counters[phase]<0:raise ValueError('actual native component cardinality regressed')
        context['audit_state']['native_input_revision']+=1
    if old is None or old['calc_root']!=calc_root or old['source_profile']!=profile:
        context['audit_state']['calculation_revision']+=1
        if kind=='entry':context['audit_state']['entry_catalog_revision']+=1
    pid_debt=_day_pid_component_debt_v2(value,native,context['audit_state']) if kind=='position' else 0
    subject_debt=int(bool(native.get('subjects') and value.get('ownership',{}).get('pending_reasons'))) if kind=='subject' else 0
    context['audit_state']['qualified_pid_debt']+=pid_debt-(0 if old is None else old['pid_debt'])
    context['audit_state']['qualified_subject_debt']+=subject_debt-(0 if old is None else old['subject_debt'])
    if min(context['audit_state']['qualified_pid_debt'],context['audit_state']['qualified_subject_debt'])<0:
        raise ValueError('actual component debt counter regressed')
    return dict(schema=2,kind='actual_source_bound_day_component_v2',fact_kind=kind,fact_key=key,
        projection=value,calc_root=calc_root,inputs_root=root,validation_root=digest(value),
        source_profile=profile,profile_vector=profile_vector,native_inputs=native,ledger_generation=context['audit_state']['ledger_generation'],
        pid_debt=pid_debt,subject_debt=subject_debt,
        completed_entry=(old.get('completed_entry') if old is not None and old['calc_root']==calc_root
            and old['source_profile']==profile else None),financial_authority=False)


def _day_pid_component_debt_v2(value,native,state):
    from trading.funding_allocation_v3_r1 import rational
    if value.get('kind')!='actual_day_native_pid_inventory_readback_v1':return 1
    status=_day_pid_ownership_data(value,value['operation_id'],value['native_uid_sha256'])
    if not status['qualified']:
        coverage=state.get('coverage')
        return int(coverage is None or not _day_pid_closed_before_baseline_data(value,value['operation_id'],coverage['covered_from_ms']))
    observed=value['observations'].get('open_second',value['observations'].get('history_second'))
    return int(observed is None or rational(value['scope_priced_close_quantity_exact'])!=rational(observed['close_contracts_exact']))


def _read_day_native_match_state_v2_db(conn,scope_sha):
    """Local input-map CAS only. No UID, allocation, source or financial grant."""
    row,state=_read_day_audit_state_db(conn,scope_sha)
    phases=('subjects','history_first','history_second','open_first','open_second',
        'funding_first','funding_second','orders_first','orders_second')
    if state is None or state.get('schema')!=2:
        return dict(revision=None,generation=None,counts={name:0 for name in phases},profile=None,available=False)
    revision=state.get('native_input_revision');counts=state.get('native_input_counts')
    if (type(revision) is not int or revision<0 or type(counts) is not dict or set(counts)!=set(phases)
            or any(type(value) is not int or value<0 for value in counts.values())):
        raise ValueError('actual native input-map counters differ')
    return dict(revision=revision,generation=state['ledger_generation'],counts=dict(counts),profile=state['component_profile'],available=True)


def _native_member_input_v2(phase,key,item,native_uid_sha256=None):
    """Reuse the ORIGINAL parser's complete typed semantic projection."""
    from trading.futrend_cash_batch_plan import digest,hash_text
    if phase=='subjects':
        if type(item) is not dict or set(item)!={'subject_kind','subject_key','alias_kind','subject'}:
            raise ValueError('actual closed local issuer input required')
        return dict(member_key=key,semantic_sha256=digest(item))
    if type(item) is not dict:raise ValueError('actual native member input required')
    semantic={name:value for name,value in item.items() if name not in ('native_row_sha256','semantic_sha256')}
    claimed=hash_text(item.get('semantic_sha256'))
    if digest(semantic)!=claimed:raise ValueError('original native parser semantic digest differs')
    member=item.get('event_id') if phase.startswith('funding_') else (
        item.get('order_id') if phase.startswith('orders_') else item.get('position_id'))
    if member!=key:raise ValueError('original native member PK differs')
    result=dict(member_key=key,semantic_sha256=claimed)
    if phase.startswith('funding_'):
        hash_text(native_uid_sha256);_integer(item.get('settle_time_ms'))
        result.update(native_uid_sha256=native_uid_sha256,economic_time_ms=item['settle_time_ms'])
    return result


def _read_day_native_input_match_v2_db(conn,scope_sha,phase,key,item,native_uid_sha256=None):
    kind=('subject' if phase=='subjects' else 'event' if phase.startswith('funding_')
        else 'order' if phase.startswith('orders_') else 'position')
    _,value=_read_day_audit_fact_db(conn,scope_sha,kind,key)
    meta=None if value is None else value.get('_day_component_v2')
    expected=_native_member_input_v2(phase,key,item,native_uid_sha256)
    return bool(meta is not None and meta['native_inputs'].get(phase)==expected)


def _new_day_v2_state_fields(state_row,sources,scope):
    from trading.futrend_cash_batch_plan import digest
    profile=_day_component_profile_v2(sources)
    return dict(component_profile=profile,ledger_generation=digest(dict(scope=scope,profile=profile,
        state_revision=0 if state_row is None else state_row[0]+1)),calculation_revision=0,
        dependency_profile={},native_retirement_due=False,native_retirement_kind=0,native_retirement_cursor='',component_schema_cookies=None,calc_schedule_after='',calc_selected_entry=None,handoff_after_entry='',last_work_key=None,component_fact_counts={name:0 for name in ('price','event','producer','order','position','subject','entry')},
        individual_allocation_unknown_count=0,native_input_revision=0,native_input_counts={phase:0 for phase in ('subjects','history_first',
            'history_second','open_first','open_second','funding_first','funding_second','orders_first','orders_second')},
        qualified_pid_debt=0,qualified_subject_debt=0,entry_catalog_revision=0,
        fact_backfill_kind=0,fact_backfill_cursor='',fact_backfill_complete=False,
        source_catalog={},prefix_sequence=0,coverage_prefix=None,pending_latest_operation=None,
        native_reconcile_due=True,current_inventory_match=None,binding_refresh=dict(after_entry_id='',
            pass_highwater_entry_id=None,active_entry_id=None,active_request_root=None,
            phase='SCAN_WAIT_POLL',last_quiet_epoch=None,last_quiet_catalog_revision=None))


def _stage_day_native_input_v2(context,kind,key,phase,item):
    context['native_input_updates'].setdefault((kind,key),{})[phase]=_native_member_input_v2(phase,key,item,
        context.get('native_uid_sha256'))


def _stage_day_event_native_inputs_v2_db(conn,context,operation,key):
    from core import futrend_day_inventory_sql_v1 as inventory
    row=conn.execute('SELECT semantic_sha256,member_body FROM main.'+inventory.MEMBERS+
        ' WHERE operation_id=? AND phase=? AND member_key=?',(operation,'funding_second',key)).fetchone()
    if row is None:raise ValueError('actual source event native member disappeared')
    member=inventory._unpack(row[1],hashlib.sha256(row[1]).hexdigest(),4096)
    if member['semantic_sha256']!=row[0]:raise ValueError('actual source event native semantic differs')
    uid=conn.execute('SELECT native_uid_sha256 FROM main.'+inventory.COMPLETIONS+' WHERE operation_id=?',(operation,)).fetchone()
    if uid is None:raise ValueError('actual source event UID witness disappeared')
    context['native_uid_sha256']=uid[0]
    for phase in ('funding_first','funding_second'):_stage_day_native_input_v2(context,'event',key,phase,member)


def _retain_day_reader_catalog_v2(state,profiles):
    for profile in profiles:
        for record in profile:
            name,sha=record['module'],record['source_sha256']
            if type(name) is not str or type(sha) is not str:raise ValueError('actual reader source catalog differs')
            if name in state['source_catalog'] and state['source_catalog'][name]!=sha:
                raise ValueError('actual reader source changed during component turn')
            state['source_catalog'][name]=sha
    if len(state['source_catalog'])>64:raise ValueError('actual finite DAY source catalog exceeds profile')


def _consume_day_changes_v2_db(conn,context,state):
    """One aggregate child budget, with persistent source-row/side/PK progress."""
    page=read_actual_day_change_page_db(conn,after_revision=state['change_cursor'],
        pass_highwater=state['change_highwater'],limit=16)
    for row in page['rows']:
        if state.get('dirty_row') is not None and state['dirty_row']!=list(row):
            raise ValueError('actual fixed financial change continuation differs')
        revision,table,operation,key1,key2,key3,old1,old2,old3=row
        sides=[tuple(row)]
        if operation=='UPDATE' and old1 is not None and (old1,old2,old3)!=(key1,key2,key3):
            sides.append((revision,table,operation,old1,old2,old3,None,None,None))
        side=state.get('dirty_side',0)
        while side<len(sides):
            remaining=context['child_limit']-_day_turn_cost_v2_data(context)[1]
            if remaining<=0:
                state['dirty_row']=list(row);state['dirty_side']=side
                break
            selected=sides[side]
            def prepare_side():
                key=selected[3]
                if table in ('trades','futrend_native_price_receipt_facts_v4','futrend_native_price_receipt_witnesses_v4',
                        'futrend_trade_receipt_facts_v1','futrend_trade_receipt_witnesses_v1',
                        'futrend_cash_publication_trade_bindings_v4','futrend_cash_publication_price_days_v4'):
                    _queue_day_audit_work_data(conn,context,'price',key,dict(trade_id=int(key)))
                elif table in (PUBLICATIONS,'futrend_cash_publication_summaries_v4','futrend_cash_publication_completions_v4'):
                    actual=conn.execute('SELECT scope_sha256 FROM main.'+PUBLICATIONS+' WHERE publication_sha256=?',(key,)).fetchone()
                    if actual is not None and actual[0]==context['scope_sha256']:
                        _queue_day_audit_work_data(conn,context,'producer',key,dict(publication_sha256=key))
                if table in ('order_intents','futrend_episode_intents_v1','bot_open_positions'):
                    state['native_reconcile_due']=True
                capacity=context['child_limit']-_day_turn_cost_v2_data(context)[1]
                if capacity<=0 and table not in ('trades','futrend_native_price_receipt_facts_v4',
                        'futrend_native_price_receipt_witnesses_v4','futrend_trade_receipt_facts_v1',
                        'futrend_trade_receipt_witnesses_v1','futrend_cash_publication_trade_bindings_v4',
                        'futrend_cash_publication_price_days_v4',PUBLICATIONS,
                        'futrend_cash_publication_summaries_v4','futrend_cash_publication_completions_v4'):
                    raise context['budget_error']
                cursor,done=_prepare_day_mutation_refresh_v2_db(conn,context,selected,state.get('dirty_cursor'),max(1,capacity))
                state['dirty_cursor']=cursor
                return done
            prepared,done=_day_turn_unit_v2_data(context,state,prepare_side)
            if not prepared or not done:
                state['dirty_row']=list(row);state['dirty_side']=side
                break
            side+=1;state['dirty_side']=side;state['dirty_cursor']=None
        if side<len(sides):break
        state.update(change_cursor=revision,dirty_row=None,dirty_cursor=None,dirty_side=0)
    state['change_highwater']=None if state['change_cursor']==page['pass_highwater'] else page['pass_highwater']

def _advance_day_prefix_v2_db(conn,context,state,as_of_ms):
    """One bounded metadata prefix: immutable actual windows, never fake finality."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    rows=conn.execute('SELECT operation_id,sequence FROM main.'+inventory.OPERATIONS+
        ' WHERE scope_sha256=? AND sequence>? ORDER BY sequence LIMIT 16',
        (context['scope_sha256'],state['prefix_sequence'])).fetchall()
    for operation,sequence in rows:
        progress=inventory._progress(conn,operation)
        if progress is not None and progress[1]=='rejected':
            state['prefix_sequence']=sequence
            continue
        window=inventory.read_actual_inventory_window_db(conn,runtime_scope=context['scope'],
            operation_id=operation,as_of_ms=as_of_ms)
        if window is None:break
        observed=window['operation'];uid=window['completion']['native_uid_sha256'];prior=state['coverage_prefix']
        role=observed['window_role'];start=(window['available_by_ms'] if role=='baseline' else observed['baseline_read_upper_ms'])
        until=(window['available_by_ms'] if role=='baseline' else observed['until_ms']
            if role=='forward' else observed['forward_until_ms'])
        if role=='baseline':
            if prior is not None:raise ValueError('actual DAY baseline cannot be replaced')
        elif (prior is None or prior['uid']!=uid or start!=prior['covered_from_ms']
                or until<prior['covered_until_ms'] or observed['until_ms']-observed['since_ms']>86400000):
            raise ValueError('actual contiguous UID/window prefix differs')
        root=digest(dict(schema=2,previous=None if prior is None else prior['root'],
            operation_id=operation,sequence=sequence,uid=uid,actual_refs=window['source_refs'],
            covered_from_ms=start,covered_until_ms=until,calendar=state['calendar_policy']))
        state['coverage_prefix']=dict(root=root,uid=uid,covered_from_ms=start,covered_until_ms=until,
            window_count=1 if prior is None else prior['window_count']+1,
            baseline_operation_id=operation if prior is None else prior['baseline_operation_id'],
            baseline_witness_sha256=window['source_refs'][2] if prior is None else prior['baseline_witness_sha256'],
            available_by_ms=window['available_by_ms'],operation_id=operation,sequence=sequence,
            source_refs=window['source_refs'])
        state['prefix_sequence']=sequence
        state['pending_latest_operation']=dict(operation_id=operation,sequence=sequence)
    latest=state.get('pending_latest_operation')
    if latest is None:return
    if state['inventory_sequence']<state['prefix_sequence']:
        state['current_inventory_match']=None;state['native_reconcile_due']=True
        return
    matched=inventory.read_actual_inventory_match_v2_db(conn,runtime_scope=context['scope'],
        operation_id=latest['operation_id'],as_of_ms=as_of_ms)
    if matched is None or not matched['matched']:
        state['current_inventory_match']=None
        state['native_reconcile_due']=True
        return
    if matched['input_revision']!=state['native_input_revision']:return
    window=matched['window'];prefix=state['coverage_prefix']
    debts=[]
    if state['qualified_subject_debt']:debts.append('actual_original_issuer_readback_debt')
    if state['qualified_pid_debt']:debts.append('actual_entire_pid_scope_inventory_debt')
    state['current_inventory_match']=dict(operation_id=latest['operation_id'],input_revision=matched['input_revision'],
        prefix_root=prefix['root'],actual_refs=window['source_refs'])
    state['coverage']=dict(schema=1,kind='actual_forward_scope_inventory_coverage_v1',operation_id=latest['operation_id'],
        native_uid_sha256=prefix['uid'],baseline_operation_id=prefix['baseline_operation_id'],
        covered_from_ms=prefix['covered_from_ms'],covered_until_ms=prefix['covered_until_ms'],
        available_by_ms=window['available_by_ms'],qualified=not debts,pending_reasons=debts,source_refs=window['source_refs']+[prefix['root']],
        qualification_scope='observed_authenticated_response_windows',event_inventory_completeness='as_observed_source_bound_v2',
        server_snapshot_atomicity_verified=False,historical_retention_verified=False,
        revisit_after_ms=window['operation']['revisit_after_ms'],financial_authority=False)
    if not state.get('native_reconcile_due'):return
    # Matching the current real issuer/native set retires only native reconciliation,
    # never missing financial receipts, charged quantities or R1/source debt.
    state['native_reconcile_due']=False


def _backfill_day_components_v2_db(conn,context,state):
    """Finite cache PK backfill; source-invalid cached positives become debt first."""
    if state['fact_backfill_complete']:return
    from core import futrend_day_inventory_sql_v1 as inventory
    kinds=('price','event','producer','order','position','subject','entry')
    kind=kinds[state['fact_backfill_kind']]
    rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' WHERE scope_sha256=? AND fact_kind=? AND fact_key>? ORDER BY fact_key LIMIT 17',
        (context['scope_sha256'],kind,state['fact_backfill_cursor'])).fetchall()
    examined=0
    for (key,) in rows[:16]:
        def prepare_one():
            _,value=_read_day_audit_fact_db(conn,context['scope_sha256'],kind,key)
            meta=value.get('_day_component_v2')
            if meta is None or meta.get('ledger_generation')!=state['ledger_generation']:
                retained=dict(value);retained.pop('_day_component_v2',None)
                retained.update(kind='original_cached_source_revalidation_pending_v2',financial_authority=False,
                    scope_cash_qualified=False,price_quantity_complete=False,position_count_eligible=False,
                    position_count_pending=kind=='entry',pending_reasons=['actual_original_source_revalidation_pending'])
                _prepare_day_audit_fact_data(conn,context,kind,key,retained)
                if kind=='price':_queue_day_audit_work_data(conn,context,'price',key,dict(trade_id=int(key)))
                elif kind=='producer' and type(value.get('publication_sha256')) is str:
                    _queue_day_audit_work_data(conn,context,'producer',value['publication_sha256'],
                        dict(publication_sha256=value['publication_sha256']))
                elif kind=='entry':_queue_day_audit_work_data(conn,context,'entry',key,dict(entry_id=key))
                elif kind=='event' and type(value.get('inventory_operation_id')) is str:
                    _queue_day_audit_work_data(conn,context,'event',key,dict(event_id=key,
                        inventory_semantic_sha256=value.get('inventory_semantic_sha256')),
                        value['inventory_operation_id'])
            state['fact_backfill_cursor']=key
        prepared,_=_day_turn_unit_v2_data(context,state,prepare_one)
        if not prepared:break
        examined+=1
    if examined==len(rows) and len(rows)<=16:
        state['fact_backfill_kind']+=1;state['fact_backfill_cursor']=''
        state['fact_backfill_complete']=state['fact_backfill_kind']==len(kinds)


def _ready_day_v2_state(context,state):
    return (not context.get('financial_pending',False)
        and not context.get('facts') and not any(kind not in ('day','binding') for kind,key,old,new in context.get('work',()))
        and state['fact_backfill_complete'] and state['change_cursor']==context['source_epoch']
        and state.get('dirty_row') is None and state.get('current_inventory_match') is not None
        and state['current_inventory_match']['input_revision']==state['native_input_revision']
        and state['inventory_sequence']>=state['prefix_sequence']
        and state.get('pending_inventory_sequence',0)<=state['inventory_sequence']
        and not state.get('native_reconcile_due') and not state['native_retirement_due'] and state.get('coverage') is not None)


class _ActualEntryAuditPITV2:
    """Factory-owned read DATA; the producer accepts no caller-created PIT."""
    __slots__=('connection','thread','data','data_sha256','pins','sources','factory','factory_code')
    def __init__(self,connection,data,pins,sources):
        frame=sys._getframe(1)
        try:
            if (frame.f_code is not prepare_actual_entry_audit_pit_v2_db.__code__
                    or frame.f_globals is not globals() or frame.f_locals.get('conn') is not connection
                    or frame.f_locals.get('data') is not data or frame.f_locals.get('pins') is not pins):
                raise ValueError('actual source-owned entry PIT2 factory required')
        finally:del frame
        from core import futrend_day_inventory_sql_v1 as inventory
        raw,sha=inventory._pack(data,262144)
        for name,value in (('connection',connection),('thread',threading.current_thread()),('data',raw),
                ('data_sha256',sha),('pins',inventory._pack(pins,16384)),('sources',sources),
                ('factory',prepare_actual_entry_audit_pit_v2_db),('factory_code',prepare_actual_entry_audit_pit_v2_db.__code__)):
            object.__setattr__(self,name,value)
    def __setattr__(self,name,value):raise AttributeError('actual PIT2 is immutable DATA')


def _entry_pending_financial_work_v2_db(conn,scope_sha):
    return any(conn.execute('SELECT 1 FROM main.'+DAY_AUDIT_WORK+
        ' WHERE scope_sha256=? AND fact_kind=? LIMIT 1',(scope_sha,kind)).fetchone() is not None
        for kind in ('entry','event','price','producer','seal_subjects'))


def prepare_actual_entry_audit_pit_v2_db(conn,*,runtime_scope,entry_id,as_of_ms):
    """NEW current original snapshot, never re-epoch an old PIT/header/ACK."""
    import sqlite3
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_day_schema26 as schema_owner
    from core.clock import availability_time_interval_ms
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import digest
    if type(conn) is not sqlite3.Connection or conn.in_transaction:
        raise ValueError('actual idle entry PIT2 connection required')
    _integer(as_of_ms);scope_sha=_scope_data(runtime_scope);sources=_prepare_day_audit_sources_data()
    holds=sources[0];before=inventory.validate_inventory_clock_data(availability_time_interval_ms())
    def read():
        schema_owner.verify_futrend_day_schema27_db(conn)
        epoch=read_day_source_epoch_db(conn);cookies=inventory._cookies(conn)
        state_row,state=_read_day_audit_state_db(conn,scope_sha)
        entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
        pid=None if entry is None else entry.get('position_id')
        pid_row,position=(None,None) if pid is None else _read_day_audit_fact_db(conn,scope_sha,'position',pid)
        reasons=[];coverage=None if state is None else state.get('coverage')
        if (state is None or state.get('schema')!=2 or not _ready_day_v2_state(dict(source_epoch=epoch),state)
                or _entry_pending_financial_work_v2_db(conn,scope_sha)):
            reasons.append('actual_entry_audit_source_pass_incomplete')
        if state is None or state.get('component_schema_cookies')!=list(cookies):
            reasons.append('actual_entry_component_schema_requalification_pending')
        if entry is None or entry.get('price_quantity_complete') is not True:
            reasons.append('actual_entry_price_quantity_projection_missing')
        matched=None if coverage is None else inventory.read_actual_inventory_match_v2_db(conn,
            runtime_scope=runtime_scope,operation_id=coverage['operation_id'],as_of_ms=as_of_ms)
        if matched is None or not matched['matched']:
            reasons.append('actual_current_original_inventory_match_unavailable')
        if coverage is None or coverage.get('qualified') is not True:
            reasons.append('actual_uid_inventory_coverage_missing')
        if position is None:reasons.append('actual_entry_native_pid_projection_missing')
        current_entry=None if entry is None else {key:value for key,value in entry.items() if key!='_day_component_v2'}
        current_position=None if position is None else {key:value for key,value in position.items() if key!='_day_component_v2'}
        if matched is not None and matched['matched'] and position is not None:
            op=coverage['operation_id'];observations={}
            for phase in ('history_second','open_second'):
                row=conn.execute('SELECT semantic_sha256,member_body FROM main.'+inventory.MEMBERS+
                    ' WHERE operation_id=? AND phase=? AND member_key=?',(op,phase,pid)).fetchone()
                if row is None:continue
                member=inventory._unpack(row[1],hashlib.sha256(row[1]).hexdigest(),4096)
                if member['semantic_sha256']!=row[0]:raise ValueError('actual current PID native input differs')
                old=position.get('_day_component_v2',{}).get('native_inputs',{}).get(phase)
                if old!=_native_member_input_v2(phase,pid,member):
                    raise ValueError('actual current PID differs from closed calculation input')
                observations[phase]=member
            current_position.update(operation_id=op,observations=observations,
                native_uid_sha256=coverage['native_uid_sha256'],source_epoch=epoch,
                source_refs=matched['window']['source_refs'],available_by_ms=coverage['available_by_ms'])
            owned=_day_pid_ownership_data(current_position,op,coverage['native_uid_sha256'])
            if not owned['qualified']:reasons.extend(owned['pending_reasons'])
            if current_entry is not None:
                current_entry.update(schema=2,kind='actual_source_bound_entry_projection_v2',source_epoch=epoch,
                    available_by_ms=max(current_entry.get('available_by_ms') or 0,coverage['available_by_ms']))
        current_binding=_prepare_component_source_binding_v2_data()
        if (state is None or state['component_profile']!=current_binding['controller_profile']
                or state['dependency_profile']!=current_binding['dependencies']):
            reasons.append('actual_entry_component_dependency_source_changed')
        meta=None if entry is None else entry.get('_day_component_v2')
        pid_meta=None if position is None else position.get('_day_component_v2')
        if (meta is None or pid_meta is None or state is None
                or meta['ledger_generation']!=state['ledger_generation']
                or pid_meta['ledger_generation']!=state['ledger_generation']):
            reasons.append('actual_source_bound_entry_components_unavailable')
        elif not all(_component_profile_matches_v2_data(item,current_binding) for item in (meta,pid_meta)):
            reasons.append('actual_entry_component_dependency_source_changed')
        if current_entry is not None and coverage is not None:
            opened,closed=current_entry.get('entry_open_ms'),current_entry.get('terminal_fill_ms')
            if (type(opened) is not int or type(closed) is not int or not 0<opened<=closed
                    or coverage['covered_from_ms']>opened or coverage['covered_until_ms']<closed):
                reasons.append('actual_entry_economic_window_uncovered')
        high=None if pid is None else conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
            ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
            "AND fact_kind='event' ORDER BY fact_key DESC LIMIT 1",(scope_sha,pid)).fetchone()
        count=0 if position is None else position['event_count']
        pins=dict(scope_sha256=scope_sha,entry_id=entry_id,position_id=pid,epoch=epoch,cookies=list(cookies),
            state_pin=None if state_row is None else list(state_row[:2]),
            entry_pin=None if entry_row is None else [entry_row[0],entry_row[-2]],
            pid_pin=None if pid_row is None else [pid_row[0],pid_row[-2]],
            calculation_root=None if meta is None else meta['calc_root'],
            native_input_revision=None if state is None else state['native_input_revision'],
            coverage_root=None if state is None or state['coverage_prefix'] is None else state['coverage_prefix']['root'],
            coverage_refs=None if coverage is None else list(coverage['source_refs']),
            event_revision=0 if position is None else position['event_revision'],
            event_count=count,event_highwater=None if high is None else high[0])
        data=dict(schema=2,kind='actual_entry_current_pit_data_v2',scope=runtime_scope,entry_id=entry_id,
            position_id=pid,source_epoch=epoch,as_of_ms=as_of_ms,audit_complete=not reasons,
            entry_projection=current_entry,position_projection=current_position,coverage=coverage,
            component_source_binding=current_binding,pins=pins,event_inventory=dict(order='native_event_id_lexicographic_v1',event_count=count,
                pass_highwater=None if high is None else high[0],event_revision=0 if position is None else position['event_revision']),
            event_revision=0 if position is None else position['event_revision'],
            entry_projection_sha256=digest(current_entry),
            economic_window=dict(entry_open_ms=None if entry is None else entry.get('entry_open_ms'),
                terminal_fill_ms=None if entry is None else entry.get('terminal_fill_ms')),
            pending_reasons=sorted(set(reasons)),financial_authority=False,
            original_commit_ack_verified=False)
        return data,pins
    try:
        data,pins=inventory._clean_read(conn,read,holds)
        after=inventory.validate_inventory_clock_data(availability_time_interval_ms())
        if after[0]<before[0] or after[1]<before[1]:raise ValueError('actual entry PIT2 clock regressed')
        data.update(data_read_clock_before=list(before),data_read_clock_after=list(after),
            data_read_available_by_ms=after[1])
        return _ActualEntryAuditPITV2(conn,data,pins,sources)
    finally:
        if conn.in_transaction:raise RuntimeError('actual entry PIT2 cleanup unconfirmed')
        _assert_day_audit_sources_data(sources);domain._check_direct_owners(sources[3],fresh=True)
        inventory._post_sources(conn,holds,sources[1])


def entry_audit_prepared_v2_data(prepared):
    from core import futrend_day_inventory_sql_v1 as inventory
    if (type(prepared) is not _ActualEntryAuditPITV2 or prepared.thread is not threading.current_thread()
            or prepared.factory is not prepare_actual_entry_audit_pit_v2_db
            or prepared.factory_code is not prepare_actual_entry_audit_pit_v2_db.__code__):
        raise ValueError('actual current original PIT2 DATA required')
    return inventory._unpack(prepared.data,prepared.data_sha256,262144)


def assert_actual_entry_audit_pit_v2_db(conn,*,prepared):
    from core import futrend_day_inventory_sql_v1 as inventory
    if (type(prepared) is not _ActualEntryAuditPITV2 or prepared.connection is not conn
            or prepared.thread is not threading.current_thread() or not conn.in_transaction):
        raise ValueError('actual source-owned entry PIT2 transaction required')
    _assert_day_audit_sources_data(prepared.sources);pins=inventory._unpack(prepared.pins[0],prepared.pins[1],16384)
    if read_day_source_epoch_db(conn)!=pins['epoch'] or list(inventory._cookies(conn))!=pins['cookies']:
        raise ValueError('actual current entry PIT2 source/schema changed')
    state_row,state=_read_day_audit_state_db(conn,pins['scope_sha256'])
    if (state_row is None or list(state_row[:2])!=pins['state_pin']
            or state['change_cursor']!=pins['epoch'] or state['native_input_revision']!=pins['native_input_revision']
            or _entry_pending_financial_work_v2_db(conn,pins['scope_sha256'])):
        raise ValueError('actual current entry PIT2 state/work changed')
    for kind,key,expected in (('entry',pins['entry_id'],pins['entry_pin']),('position',pins['position_id'],pins['pid_pin'])):
        row=conn.execute('SELECT revision,body_sha256 FROM main.'+DAY_AUDIT_FACTS+
            ' WHERE scope_sha256=? AND fact_kind=? AND fact_key=?',(pins['scope_sha256'],kind,key)).fetchone()
        if (None if row is None else list(row))!=expected:raise ValueError('actual current entry PIT2 component changed')
    return True


def _binding_request_v2_data(scope_sha,entry_id,position_id,component,entry_pin,pid_pin,epoch,operation,issue_revision):
    from trading.futrend_cash_batch_plan import digest
    request=dict(schema=2,kind='entry_binding_request_v2',scope_sha256=scope_sha,entry_id=entry_id,
        position_id=position_id,computation_root=component['completion_root'],chain_root=component['chain_root'],
        calculation_profile_sha256=component['source_profile'],selected_entry_pin=list(entry_pin),
        selected_pid_pin=list(pid_pin),target_epoch=epoch,coverage_operation_id=operation,
        issue_state_revision=issue_revision)
    return request,digest(request)


def _binding_work_v2_data(request,root,*,phase='SELECTED',number=0,header_root=None,binding_sha=None,abort_reason=None):
    from trading.futrend_cash_batch_plan import digest
    if digest(request)!=root:raise ValueError('actual immutable binding request root differs')
    if phase not in ('SELECTED','DEFERRED','HEADER_PREPARED','ABORTED'):
        raise ValueError('actual binding step phase differs')
    return dict(schema=2,kind='entry_binding_refresh_work_v2',request=request,request_root=root,
        step=dict(number=number,phase=phase,header_root=header_root,binding_sha=binding_sha,abort_reason=abort_reason))


def _read_binding_work_v2_db(conn,scope_sha,entry_id):
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    row=conn.execute('SELECT cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='binding' AND fact_key=?",(scope_sha,entry_id)).fetchone()
    if row is None:return None,None
    row=tuple(row);data=inventory._unpack(row[3],row[2],16384)
    fields={'schema','kind','request','request_root','step'}
    if (type(data) is not dict or set(data)!=fields or type(data['schema']) is not int or data['schema']!=2
            or data['kind']!='entry_binding_refresh_work_v2' or type(data['request']) is not dict
            or digest(data['request'])!=data['request_root'] or data['request']['scope_sha256']!=scope_sha
            or data['request']['entry_id']!=entry_id or row[:2]!=(data['request']['target_epoch'],data['request']['coverage_operation_id'])):
        raise ValueError('actual binding request/Work preimage differs')
    step=data['step']
    if (type(step) is not dict or set(step)!={'number','phase','header_root','binding_sha','abort_reason'}
            or type(step['number']) is not int or step['number']<0
            or step['phase'] not in ('SELECTED','DEFERRED','HEADER_PREPARED','ABORTED')):
        raise ValueError('actual binding step metadata differs')
    return row,data


def _refresh_entry_binding_cursor_v2_db(conn,context,state):
    """DAY owns scheduling only; never replaces financial Work or issues PIT."""
    from core import futrend_day_inventory_sql_v1 as inventory
    from core import futrend_entry_finance_seal_v1 as seal
    cursor=state['binding_refresh'];scope_sha=context['scope_sha256'];epoch=context['source_epoch']
    active=cursor['active_entry_id']
    if active is not None:
        row,job=_read_binding_work_v2_db(conn,scope_sha,active)
        done=False
        if row is None:
            success=seal._read_latest_binding_v2_db(conn,scope_sha,active)
            done=success is not None and success['header']['request_root']==cursor['active_request_root']
            if not done:return
        elif job['request_root']!=cursor['active_request_root']:
            raise ValueError('actual DAY cursor/request identity differs')
        elif job['step']['phase']=='ABORTED':
            context['work'].append(('binding',active,row,None));done=True
        elif job['step']['phase'] in ('SELECTED','DEFERRED'):
            old=job['request'];entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',active)
            pid_row,pid=(None,None) if entry is None else _read_day_audit_fact_db(conn,scope_sha,'position',entry['position_id'])
            calculation=None if entry is None else entry.get('_day_component_v2',{}).get('completed_entry')
            if (entry_row is None or pid_row is None or calculation is None
                    or list(entry_row[:1]+entry_row[-2:-1])!=old['selected_entry_pin']
                    or list(pid_row[:1]+pid_row[-2:-1])!=old['selected_pid_pin']):
                aborted=_binding_work_v2_data(old,job['request_root'],phase='ABORTED',
                    number=job['step']['number']+1,abort_reason='CALCULATION_CHANGED')
                raw,sha=inventory._pack(aborted,16384)
                context['work'].append(('binding',active,row,(row[0],row[1],sha,raw)))
            elif old['target_epoch']!=epoch or old['coverage_operation_id']!=state['coverage']['operation_id']:
                request,root=_binding_request_v2_data(scope_sha,active,entry['position_id'],calculation,
                    (entry_row[0],entry_row[-2]),(pid_row[0],pid_row[-2]),epoch,state['coverage']['operation_id'],
                    0 if context['state_row'] is None else context['state_row'][0]+1)
                body=_binding_work_v2_data(request,root);raw,sha=inventory._pack(body,16384)
                context['work'].append(('binding',active,row,(epoch,request['coverage_operation_id'],sha,raw)))
                cursor['active_request_root']=root
        if done:
            cursor.update(after_entry_id=active,active_entry_id=None,active_request_root=None,phase='CALC_SERVICE_DUE')
        return
    if cursor['phase']=='CALC_SERVICE_DUE':
        cursor['phase']='SCAN_WAIT_POLL'
        return
    if (cursor['last_quiet_epoch']==epoch and cursor['last_quiet_catalog_revision']==state['entry_catalog_revision']):return
    if not _ready_day_v2_state(context,state):return
    if cursor['pass_highwater_entry_id'] is None:
        high=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
            " WHERE scope_sha256=? AND fact_kind='entry' ORDER BY fact_key DESC LIMIT 1",(scope_sha,)).fetchone()
        cursor['pass_highwater_entry_id']='' if high is None else high[0]
    rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        " WHERE scope_sha256=? AND fact_kind='entry' AND fact_key>? AND fact_key<=? ORDER BY fact_key LIMIT 17",
        (scope_sha,cursor['after_entry_id'],cursor['pass_highwater_entry_id'])).fetchall()
    for (entry_id,) in rows[:16]:
        entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',entry_id)
        component=entry.get('_day_component_v2',{}).get('completed_entry')
        cursor['after_entry_id']=entry_id
        if component is None or entry.get('price_quantity_complete') is not True:continue
        current=seal._read_latest_binding_v2_db(conn,scope_sha,entry_id)
        if current is not None and current['source_epoch']==epoch and current['computation_root']==component['completion_root']:continue
        pid_row,pid=_read_day_audit_fact_db(conn,scope_sha,'position',entry['position_id'])
        if pid_row is None or _entry_pending_financial_work_v2_db(conn,scope_sha):continue
        if any(kind not in ('day','binding') and (key==entry_id or old is None)
                for kind,key,old,new in context['work']):continue
        old,_=_read_binding_work_v2_db(conn,scope_sha,entry_id)
        if old is not None:raise ValueError('unowned existing binding Work request')
        request,root=_binding_request_v2_data(scope_sha,entry_id,entry['position_id'],component,
            (entry_row[0],entry_row[-2]),(pid_row[0],pid_row[-2]),epoch,state['coverage']['operation_id'],
            0 if context['state_row'] is None else context['state_row'][0]+1)
        body=_binding_work_v2_data(request,root);raw,sha=inventory._pack(body,16384)
        context['work'].append(('binding',entry_id,None,(epoch,request['coverage_operation_id'],sha,raw)))
        cursor.update(active_entry_id=entry_id,active_request_root=root,phase='ACTIVE')
        return
    if len(rows)<=16:
        cursor.update(after_entry_id='',pass_highwater_entry_id=None,last_quiet_epoch=epoch,
            last_quiet_catalog_revision=state['entry_catalog_revision'])
    context['refresh_only']=not context['facts'] and not context['totals'] and not context['work']


def read_actual_entry_audit_event_page_v2_db(conn,*,prepared,after_event_id=None,limit=128):
    """All examined PID rows advance the cursor; no historical head substitution."""
    from core import futrend_day_inventory_sql_v1 as inventory
    if type(limit) is not int or not 1<=limit<=128:
        raise ValueError('actual bounded entry event page required')
    if after_event_id is not None and (type(after_event_id) is not str or not 0<len(after_event_id)<=256):
        raise ValueError('actual native event cursor required')
    assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
    pins=entry_audit_prepared_v2_data(prepared)['pins']
    scope_sha,entry_id,pid,epoch=(pins[name] for name in ('scope_sha256','entry_id','position_id','epoch'))
    high,count=pins['event_highwater'],pins['event_count']
    rows=[] if high is None or pid is None else conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
        "AND fact_kind='event' AND fact_key>? AND fact_key<=? ORDER BY fact_key LIMIT ?",
        (scope_sha,pid,after_event_id or '',high,limit+1)).fetchall()
    values=[]
    for (event_id,) in rows[:limit]:
        row,value=_read_day_audit_fact_db(conn,scope_sha,'event',event_id)
        if value.get('position_id')!=pid or value.get('event_counted_pid')!=pid:
            raise ValueError('actual counted PID event membership differs')
        values.append(dict(event_id=event_id,cache_revision=row[0],cache_sha256=row[-2],
            evidence_kind=value.get('evidence_kind','unqualified_native_event'),
            available_by_ms=value.get('available_by_ms'),
            inventory_first_available_by_ms=value['inventory_first_available_by_ms'],
            first_inventory_operation_id=value['first_inventory_operation_id'],event=value))
    assert_actual_entry_audit_pit_v2_db(conn,prepared=prepared)
    return dict(schema=1,kind='actual_entry_audit_event_page_v1',entry_id=entry_id,position_id=pid,
        source_epoch=epoch,pass_highwater=high,expected_event_count=count,rows=values,
        next_event_id=after_event_id if not values else values[-1]['event_id'],has_more=len(rows)>limit,
        entry_inventory_complete=False,financial_authority=False)



def _prepare_actual_day_snapshot_v2_db(conn,context,state,day):
    """One complete cached day plus actual finite account-coverage proof."""
    from zoneinfo import ZoneInfo
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.funding_allocation_v3_r1 import rational,pack
    from trading.futrend_cash_batch_plan import digest
    coverage=state['coverage'];scope=context['scope'];epoch=context['source_epoch']
    state=dict(state)
    proof=_prepare_observed_population_proof_v2_db(conn,context,state,day)
    state.update(observed_day_proof=proof,observed_proof_day=day,observed_proof_epoch=epoch,
        observed_proof_complete=proof is not None,
        observed_proof_price=None if proof is None else proof.pop('_price_exact'),
        observed_proof_cash=None if proof is None else proof.pop('_cash_exact'))
    if state['qualification_epoch']!=epoch or state['change_cursor']!=epoch:
        raise ValueError('actual DAY complete source pass changed')
    local=datetime.fromisoformat(day).replace(tzinfo=ZoneInfo(state['calendar_policy'] or 'UTC'))
    calendar=_day_audit_calendar_data(int(local.timestamp()*1000))
    start=int(datetime.fromisoformat(calendar['start_utc']).timestamp()*1000)
    end=int(datetime.fromisoformat(calendar['end_utc']).timestamp()*1000)
    size=conn.execute('SELECT typeof(body),length(body) FROM main.'+DAY_AUDIT_TOTALS+
        ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
    if size is not None and (size[0]!='blob' or not 0<size[1]<=16384):
        raise ValueError('actual DAY total allocation bound differs')
    saved=conn.execute('SELECT body_sha256,body FROM main.'+DAY_AUDIT_TOTALS+
        ' WHERE scope_sha256=? AND economic_day=?',(context['scope_sha256'],day)).fetchone()
    totals=(dict(price_exact=pack(Fraction(0)),native_cash_exact=pack(Fraction(0)),trade_count=0,
        event_count=0,position_count=0,price_debt_count=0,event_debt_count=0,position_debt_count=0,
        source_available_by_ms=0,latest_economic_time_ms=0)
        if saved is None else inventory._unpack(saved[1],saved[0],16384))
    reasons=list(coverage['pending_reasons'])
    if state['qualified_pid_debt']:reasons.append('actual_complete_pid_or_closed_price_quantity_debt')
    if state['undated_financial_debt']:reasons.append('actual_unlocated_financial_source_debt')
    if coverage['covered_from_ms']>start:reasons.append('actual_day_precedes_observed_inventory_epoch')
    if coverage['covered_until_ms']<=start:reasons.append('actual_day_forward_window_uncovered')
    if totals['latest_economic_time_ms']>coverage['covered_until_ms']:
        reasons.append('actual_day_components_after_inventory_frontier')
    if totals['price_debt_count']:reasons.append('actual_day_original_price_receipt_debt')
    if totals['event_debt_count']:reasons.append('actual_day_native_event_scope_or_receipt_debt')
    position_reasons=[reason for reason in reasons if reason!='actual_day_native_event_scope_or_receipt_debt']
    if totals['position_debt_count']:position_reasons.append('actual_complete_entry_terminal_position_debt')
    # This proves the supported observed financial population, never that no
    # future remote correction exists. Missing original inputs remain debt.
    proof=state.get('observed_day_proof')
    if (state.get('observed_proof_day')!=day or state.get('observed_proof_epoch')!=epoch
            or state.get('observed_proof_complete') is not True
            or type(proof) is not dict or proof.get('day_source_epoch')!=epoch):
        proof=None;reasons.append('actual_native_event_window_completeness_unproven')
    else:
        counts=proof['complete_counts']
        if (counts['inventory_window_count']<1 or any(counts[name] for name in
                ('population_debt_count','price_debt_count','native_event_debt_count'))
                or proof['calendar_sha256']!=digest(calendar) or proof['scope']!=scope
                or proof['native_uid_sha256']!=coverage['native_uid_sha256']
                or proof['baseline_operation_id']!=coverage['baseline_operation_id']
                or proof['inventory_operation_id']!=coverage['operation_id']
                or proof['covered_from_ms']!=coverage['covered_from_ms']
                or proof['covered_until_ms']!=max(coverage['covered_from_ms'],min(end,coverage['covered_until_ms']))
                or proof['available_by_ms']<proof['covered_until_ms']
                or counts['price_count']!=totals['trade_count'] or counts['native_event_count']!=totals['event_count']
                or rational(state['observed_proof_price'])!=rational(totals['price_exact'])
                or rational(state['observed_proof_cash'])!=rational(totals['native_cash_exact'])):
            proof=None
            reasons.append('actual_native_event_window_completeness_unproven')
    qualified=not reasons
    available=max(coverage['available_by_ms'],totals['source_available_by_ms'],
        0 if proof is None else proof['available_by_ms'])
    body=dict(schema=3,kind='actual_as_observed_futrend_day_snapshot_v3',scope=scope,day=day,calendar=calendar,
        source_epoch=epoch,covered_from_ms=coverage['covered_from_ms'],
        covered_until_ms=max(coverage['covered_from_ms'],min(end,coverage['covered_until_ms'])),source_available_by_ms=available,
        qualified=qualified,price_exact=totals['price_exact'] if qualified else None,
        native_cash_exact=totals['native_cash_exact'] if qualified else None,
        profit_exact=pack(rational(totals['price_exact'])+rational(totals['native_cash_exact'])) if qualified else None,
        trade_count=totals['trade_count'] if qualified else None,event_count=totals['event_count'] if qualified else None,
        positions_qualified=not position_reasons,position_count=totals['position_count'] if not position_reasons else None,
        position_pending_reasons=sorted(set(position_reasons)),
        pending_reasons=sorted(set(reasons)),source_refs=coverage['source_refs']+[state['cache_chain_sha256']],
        coverage=dict(coverage,complete_source_epoch=epoch,pid_inventory_debt_count=state['qualified_pid_debt'],
            undated_financial_debt_count=state['undated_financial_debt'],
            component_source_binding=dict(schema=2,kind='actual_component_source_binding_v2',
                controller_profile=state['component_profile'],dependencies=state['dependency_profile'])),
        measured_components=_prepare_measured_day_components_data(totals,None if saved is None else saved[0],state),
        qualification_scope='authenticated_observed_financial_population_v1',coverage_proof=proof)
    raw,sha=inventory._pack(body,262144)
    return (context['scope_sha256'],day,epoch,body['covered_from_ms'],body['covered_until_ms'],available,sha,raw)



def _refresh_component_sources_v2_db(conn,context,state):
    """Current held source catalog, not cached successful source validation."""
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.futrend_cash_batch_plan import digest
    from core import futrend_allocation_dag_sql_v1 as dag
    from trading.native_training_qualification import _origin
    modules=[]
    for name,expected in state['source_catalog'].items():
        module=sys.modules.get(name)
        if module is None:raise ValueError('actual retained component source module unavailable')
        modules.append(module)
    from trading.native_training_qualification import _origin
    owner_factory,owner_pin=_origin(__name__,'_day_source_owners_data')
    if owner_factory is not _day_source_owners_data or not owner_pin.matches(owner_factory):
        raise ValueError('actual DAY original DirectOwner factory required')
    owners=owner_factory(tuple(modules))
    current={row[0].__name__:row[2] for row in owners}
    schema_changed=state['component_schema_cookies']!=list(context['cookies'])
    if schema_changed:
        verify,pin=_origin(dag.__name__,'_verify_actual_native_schema_db')
        if verify is not dag._verify_actual_native_schema_db or not pin.matches(verify):
            raise ValueError('actual component immutable DAG schema owner differs')
        if verify(conn) is not True or not pin.matches(verify):raise ValueError('actual component DAG schema differs')
    dependency_profile=_prepare_dependency_profile_v2_data()
    changed=(schema_changed or dependency_profile!=state['dependency_profile']
        or any(current[name]!=sha for name,sha in state['source_catalog'].items()))
    if changed:
        fields=_new_day_v2_state_fields(context['state_row'],context['sources'],context['scope'])
        # Keep the actual completed immutable window prefix and original
        # mutation cursor; only financial/source-dependent computation restarts.
        for name in ('ledger_generation','component_profile','calculation_revision','native_input_revision',
                'native_input_counts','qualified_pid_debt','qualified_subject_debt','component_fact_counts',
                'individual_allocation_unknown_count','fact_backfill_kind','fact_backfill_cursor','fact_backfill_complete'):
            state[name]=fields[name]
        state.update(current_inventory_match=None,native_reconcile_due=True)
    state['dependency_profile']=dependency_profile
    state['component_schema_cookies']=list(context['cookies'])
    state['source_catalog']={name:current[name] for name in state['source_catalog']}
    context['component_profile']=state['component_profile']
    context['catalog_owners']=owners
    domain._check_direct_owners(owners,fresh=True)


def _handoff_entry_calculations_v2_db(conn,context,state):
    """DAY alone updates its cached completion metadata and scheduling state."""
    from core import futrend_day_inventory_sql_v1 as inventory
    rows=conn.execute('SELECT fact_key,cause_epoch,operation_id,body_sha256,body FROM main.'+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='seal' AND fact_key>? ORDER BY fact_key LIMIT 17",
        (context['scope_sha256'],state['handoff_after_entry'])).fetchall()
    selected=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_WORK+
        " WHERE scope_sha256=? AND fact_kind='seal' AND fact_key>? ORDER BY fact_key LIMIT 1",
        (context['scope_sha256'],state['calc_schedule_after'])).fetchone()
    if selected is None:
        selected=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_WORK+
            " WHERE scope_sha256=? AND fact_kind='seal' ORDER BY fact_key LIMIT 1",(context['scope_sha256'],)).fetchone()
    state['calc_selected_entry']=None if selected is None else selected[0]
    state['calc_schedule_after']='' if selected is None else selected[0]
    examined=0
    for key,cause,operation,sha,raw in rows[:16]:
        def prepare_one():
            job=inventory._unpack(raw,sha,16384)
            if job.get('schema')!=2 or job.get('phase')!='COMPLETED':return
            row,entry=_read_day_audit_fact_db(conn,context['scope_sha256'],'entry',key)
            pid_row,pid=(None,None) if entry is None else _read_day_audit_fact_db(conn,context['scope_sha256'],'position',entry['position_id'])
            subject=job['subject'];meta=None if entry is None else entry.get('_day_component_v2')
            if (meta is None or pid is None or subject['entry_calc_root']!=meta['calc_root']
                    or subject['pid_calc_root']!=pid.get('_day_component_v2',{}).get('calc_root')
                    or subject['event_revision']!=pid['event_revision'] or subject['event_count']!=pid['event_count']
                    or subject['ledger_generation']!=state['ledger_generation']):
                # This is a real changed calculation, never re-label the old result.
                context['work'].append(('seal',key,(cause,operation,sha,raw),None))
                _queue_day_audit_work_data(conn,context,'entry',key,dict(entry_id=key))
                return
            value=inventory._unpack(row[-1],row[-2],524288)
            if value['kind']!='actual_source_bound_day_component_v2':raise ValueError('actual calculation handoff DATA2 missing')
            completion=_read_day_json_node_v2_db(conn,job['completion_root'])
            if (completion['subject']!=subject or completion['entry_id']!=key
                    or completion['position_id']!=entry['position_id'] or completion['scope']!=context['scope']
                    or completion['chain_root']!=job['chain_root']
                    or completion['financial_authority'] is not False or completion['original_commit_ack_verified'] is not False):
                raise ValueError('actual calculation handoff/source subject differs')
            value['completed_entry']=dict(completion_root=job['completion_root'],chain_root=job['chain_root'],
                source_profile=job['source_profile'])
            new_raw,new_sha=inventory._pack(value,524288)
            changed=(row[0]+1,context['source_epoch'])+row[2:-2]+(new_sha,new_raw)
            if any(kind=='entry' and entry_key==key for kind,entry_key,old,new in context['facts']):return
            context['facts'].append(('entry',key,row,changed))
            context['work'].append(('seal',key,(cause,operation,sha,raw),None))
            state['entry_catalog_revision']+=1
        prepared,_=_day_turn_unit_v2_data(context,state,prepare_one)
        if not prepared:break
        examined+=1;state['handoff_after_entry']=key
    if examined==len(rows) and len(rows)<=16:state['handoff_after_entry']=''


def _retire_native_membership_v2_db(conn,context,state):
    """Finite PK pass only after actual native/local set change; not per epoch.

    The fixed original completed window survives later inventory dirty epochs.
    Financial projections/receipts remain intact; only absent current input-map
    memberships retire. Current qualification still needs a NEW matching real
    inventory completion/read witness after this producer revision settles.
    """
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    operation=state['inventory_operation_id']
    window=inventory.read_actual_inventory_window_db(conn,runtime_scope=context['scope'],
        operation_id=operation,as_of_ms=context['observed_upper'])
    if window is None or window['source_refs']!=state['pending_inventory_window']:
        raise ValueError('actual fixed retirement source window changed')
    kinds=('subject','order','position');kind=kinds[state['native_retirement_kind']]
    rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' WHERE scope_sha256=? AND fact_kind=? AND fact_key>? ORDER BY fact_key LIMIT 17',
        (context['scope_sha256'],kind,state['native_retirement_cursor'])).fetchall()
    for (key,) in rows[:16]:
        row,value=_read_day_audit_fact_db(conn,context['scope_sha256'],kind,key)
        meta=value.get('_day_component_v2')
        if meta is None or meta['ledger_generation']!=state['ledger_generation']:
            state['native_retirement_cursor']=key;continue
        native=dict(meta['native_inputs']);changed=False
        for phase in tuple(native):
            if phase.startswith('funding_'):continue
            if phase=='subjects':
                subject=value['subject']
                present=conn.execute('SELECT 1 FROM main.'+inventory.ORDER_SUBJECTS+
                    ' WHERE operation_id=? AND subject_kind=? AND subject_key=? AND alias_kind=?',
                    (operation,subject['subject_kind'],subject['subject_key'],subject['alias_kind'])).fetchone()
            else:
                present=conn.execute('SELECT 1 FROM main.'+inventory.MEMBERS+
                    ' WHERE operation_id=? AND phase=? AND member_key=?',(operation,phase,key)).fetchone()
            if present is None:
                del native[phase];state['native_input_counts'][phase]-=1;changed=True
                if state['native_input_counts'][phase]<0:raise ValueError('actual retired input count regressed')
        before_pid=meta['pid_debt'];before_subject=meta['subject_debt']
        projected=dict(value);projected.pop('_day_component_v2',None)
        closed_absent=False
        if kind=='position':
            baseline=(window['available_by_ms'] if window['operation']['window_role']=='baseline'
                else window['operation']['baseline_read_upper_ms'])
            absent=conn.execute('SELECT 1 FROM main.'+inventory.MEMBERS+
                ' WHERE operation_id=? AND phase=? AND member_key=?',(operation,'open_second',key)).fetchone() is None
            closed_absent=(value.get('native_uid_sha256')==window['completion']['native_uid_sha256'] and absent
                and _day_pid_closed_before_baseline_data(value,value.get('operation_id'),baseline))
        pid_debt=(0 if closed_absent else _day_pid_component_debt_v2(projected,native,state)) if kind=='position' else 0
        subject_debt=int(bool(native.get('subjects') and projected.get('ownership',{}).get('pending_reasons'))) if kind=='subject' else 0
        if changed or pid_debt!=before_pid or subject_debt!=before_subject:
            stored=inventory._unpack(row[-1],row[-2],524288)
            stored.update(native_inputs=native,pid_debt=pid_debt,subject_debt=subject_debt)
            raw,sha=inventory._pack(stored,524288)
            state['qualified_pid_debt']+=pid_debt-before_pid
            state['qualified_subject_debt']+=subject_debt-before_subject
            if changed:state['native_input_revision']+=1
            context['facts'].append((kind,key,row,(row[0]+1,context['source_epoch'])+row[2:-2]+(sha,raw)))
        state['native_retirement_cursor']=key
    if len(rows)<=16:
        state['native_retirement_kind']+=1;state['native_retirement_cursor']=''
        if state['native_retirement_kind']==len(kinds):
            state.update(native_retirement_due=False,native_reconcile_due=False,phase='work')


def _prepare_observed_population_proof_v2_db(conn,context,state,day):
    """Bounded final current binding of incrementally maintained actual inputs."""
    from zoneinfo import ZoneInfo
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import pack
    if (not _ready_day_v2_state(context,state) or state['coverage']['qualified'] is not True
            or _entry_pending_financial_work_v2_db(conn,context['scope_sha256'])):return None
    coverage=state['coverage'];prefix=state['coverage_prefix']
    matched=inventory.read_actual_inventory_match_v2_db(conn,runtime_scope=context['scope'],
        operation_id=coverage['operation_id'],as_of_ms=context['observed_upper'])
    if matched is None or not matched['matched'] or matched['input_revision']!=state['native_input_revision']:return None
    start=datetime.fromisoformat(day).replace(tzinfo=ZoneInfo(state['calendar_policy'] or 'UTC'))
    calendar=_day_audit_calendar_data(int(start.timestamp()*1000))
    end=int(datetime.fromisoformat(calendar['end_utc']).timestamp()*1000)
    row=conn.execute('SELECT body_sha256,CASE WHEN typeof(body)=\'blob\' AND length(body)<=16384 THEN body END '+
        'FROM main.'+DAY_AUDIT_TOTALS+' WHERE scope_sha256=? AND economic_day=?',
        (context['scope_sha256'],day)).fetchone()
    totals=dict(trade_count=0,event_count=0,position_count=0,price_debt_count=0,event_debt_count=0,position_debt_count=0,
        price_exact=pack(Fraction(0)),native_cash_exact=pack(Fraction(0))) if row is None else inventory._unpack(row[1],row[0],16384)
    native=state['native_input_counts']['funding_second'];facts=sum(state['component_fact_counts'].values())
    if native<totals['event_count']:return None
    counts=dict(inventory_window_count=prefix['window_count'],native_funding_observation_count=native,fact_count=facts,
        price_count=totals['trade_count'],native_event_count=totals['event_count'],position_count=totals['position_count'],
        population_debt_count=state['qualified_pid_debt']+state['qualified_subject_debt']+state['undated_financial_debt'],
        price_debt_count=totals['price_debt_count'],native_event_debt_count=totals['event_debt_count'],
        position_debt_count=totals['position_debt_count'],
        excluded_fact_count=facts-totals['trade_count']-totals['event_count']-totals['position_count'],
        excluded_inventory_observation_count=native-totals['event_count'],
        individual_allocation_unknown_count=state['individual_allocation_unknown_count'])
    if any(type(value) is not int or value<0 for value in counts.values()):raise ValueError('actual incremental population cardinality differs')
    refs=matched['window']['source_refs']
    return dict(schema=1,kind='actual_authenticated_observed_day_coverage_proof_v1',scope=context['scope'],
        native_uid_sha256=prefix['uid'],calendar_sha256=digest(calendar),baseline_operation_id=prefix['baseline_operation_id'],
        baseline_read_witness_sha256=prefix['baseline_witness_sha256'],inventory_operation_id=coverage['operation_id'],
        inventory_completion_sha256=refs[1],inventory_read_witness_sha256=refs[2],
        local_inventory_revision=state['native_input_revision'],day_source_epoch=context['source_epoch'],
        covered_from_ms=coverage['covered_from_ms'],covered_until_ms=max(coverage['covered_from_ms'],min(end,coverage['covered_until_ms'])),
        available_by_ms=max(coverage['available_by_ms'],matched['window']['available_by_ms']),
        population_digest=digest(dict(prefix=prefix['root'],generation=state['ledger_generation'],
            input_revision=state['native_input_revision'],fact_counts=state['component_fact_counts'],
            native_counts=state['native_input_counts'],actual_match=matched['window']['completion']['native_match_v2'])),
        component_bindings_digest=digest(dict(cache_chain=state['cache_chain_sha256'],
            calculation_revision=state['calculation_revision'],source_catalog=state['source_catalog'])),complete_counts=counts,
        knowledge_basis='observed_as_of_actual_read_v1',late_revision_policy='invalidate_and_recompute_on_observed_dirty_epoch_v1',
        _price_exact=totals['price_exact'],_cash_exact=totals['native_cash_exact'])


def _read_no_send_reclaim_pins_v2_db(conn, *, scope, symbol, old_claim, as_of_ms):
    """Read existing generation membership; issue no seal, anchor or ACK."""
    import json
    from core import futrend_entry_finance_seal_v1 as seal
    from core import futrend_native_terminal_v1 as terminal
    from trading.original_position_identity import normalize_entry_position_identity
    from trading.futrend_cash_batch_plan import digest
    from trading.funding_allocation_v3_r1 import rational
    from trading.funding_allocation_v3_r1 import decimal_fraction
    if old_claim is None:return None
    if str(old_claim['state']).strip().upper() not in ('CLOSED','FLAT'):
        raise ValueError('existing active claim is not a fresh no-send generation')
    extra=json.loads(old_claim['extra_json'])
    old_entry=extra.get('entry_id')
    identity=normalize_entry_position_identity(extra.get('entry_position_identity_v1'),
        entry_id=old_entry,symbol=symbol+'/USDT:USDT')
    retained=seal.read_actual_entry_finance_header_v2_db(conn,runtime_scope=scope,
        entry_id=old_entry,as_of_ms=as_of_ms)
    if retained is None:raise ValueError('retained prior entry seal pending')
    header=retained['header'];scope_sha=_scope_data(scope)
    entry_row,entry=_read_day_audit_fact_db(conn,scope_sha,'entry',old_entry)
    if (entry_row is None or header['entry_pin']!=[entry_row[0],entry_row[-2]]
            or entry is None or entry.get('entry_id')!=old_entry or entry.get('scope')!=scope
            or entry.get('position_id')!=identity['position_id']
            or entry.get('price_quantity_complete') is not True):
        raise ValueError('retained old entry projection changed')
    fields=('schema','kind','entry_id','position_id','scope','source_epoch','price_quantity_complete',
        'entry_open_ms','terminal_fill_ms','members','available_by_ms','priced_close_quantity_exact')
    current={key:entry[key] for key in fields}
    current.update(schema=2,kind='actual_source_bound_entry_projection_v2',source_epoch=header['source_epoch'],
        available_by_ms=max(entry['available_by_ms'],header['coverage']['available_by_ms']))
    if {key:header['entry_projection'][key] for key in fields}!=current:
        raise ValueError('retained old entry member projection differs')
    pid=identity['position_id']
    pid_row,position=_read_day_audit_fact_db(conn,scope_sha,'position',pid)
    high=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
        ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
        "AND fact_kind='event' ORDER BY fact_key DESC LIMIT 1",(scope_sha,pid)).fetchone()
    inventory=dict(order='native_event_id_lexicographic_v1',
        event_count=None if position is None else position['event_count'],
        pass_highwater=None if high is None else high[0],event_revision=None if position is None else position['event_revision'])
    if (position is None or header.get('position_id')!=pid
            or header['event_inventory']['event_revision']!=position['event_revision']
            or header.get('event_inventory')!=inventory
            or retained['seal']['event_count']!=inventory['event_count']):
        raise ValueError('retained old PID event revision changed')
    members=entry['members']
    if not _complete_entry_physical_quantity_data(members,entry['priced_close_quantity_exact']):
        raise ValueError('bounded complete old physical members required')
    keys=tuple((m['consumer_id'],m['trade_id'],m['original_payload_sha256']) for m in members)
    if (len(set(keys))!=len(keys) or len({m['consumer_id'] for m in members})!=len(keys)
            or len({m['trade_id'] for m in members})!=len(keys)
            or sum((rational(m['quantity_exact']) for m in members),Fraction(0))
                !=rational(entry['priced_close_quantity_exact'])
            or rational(entry['priced_close_quantity_exact'])!=decimal_fraction(identity['filled_contracts'],positive=True)):
        raise ValueError('old complete physical quantity differs')
    prices=[]
    for member in members:
        price_row,price=_read_day_audit_fact_db(conn,scope_sha,'price',str(member['trade_id']))
        if (price_row is None or price is None or price.get('scope')!=scope
                or price.get('entry_id')!=old_entry or price.get('position_id')!=pid
                or price.get('consumer_id')!=member['consumer_id']
                or price.get('payload_sha256')!=member['original_payload_sha256']
                or price.get('pnl_exact')!=member['price_exact']):
            raise ValueError('old retained financial member differs')
        prices.append((member['trade_id'],price_row[0],price_row[-2]))
    anchor=terminal.read_actual_native_terminal_anchor_db(conn,runtime_scope=scope,
        symbol=symbol,entry_id=old_entry)
    reference=header.get('anchor')
    if (anchor is None or type(reference) is not dict or anchor['entry_identity']!=identity
            or anchor['position_id']!=pid or anchor['final_native_fill_ms']!=entry['terminal_fill_ms']
            or anchor['funding_until_ms']<entry['terminal_fill_ms']
            or any(reference.get(name)!=anchor[name] for name in ('anchor_id','anchor_payload_sha256',
                'symbol','publication_sha256','completion_root','checkpoint_sha256','totals_root',
                'funding_until_ms','final_native_fill_ms','source_available_by_ms'))):
        raise ValueError('retained old terminal generation differs')
    completion=conn.execute('SELECT completion_root,checkpoint_sha256 '
        'FROM main.futrend_cash_publication_completions_v4 WHERE publication_sha256=?',
        (anchor['publication_sha256'],)).fetchone()
    if completion is None or tuple(completion)!=(anchor['completion_root'],anchor['checkpoint_sha256']):
        raise ValueError('retained terminal completion changed')
    return dict(old_entry_id=old_entry,position_id=pid,header=retained,
        entry_pin=(entry_row[0],entry_row[-2]),pid_pin=(pid_row[0],pid_row[-2]),
        event_inventory=inventory,price_pins=prices,anchor=anchor,physical_keys=keys,
        projection_sha256=digest(dict(entry_sha256=entry_row[-2],pid_sha256=pid_row[-2],
            price_pins=prices,run_sha256=retained['run_sha256'],seal=retained['seal'],
            witness=retained['witness'],anchor_sha256=anchor['anchor_payload_sha256'],
            physical_keys=keys,event_inventory=inventory)))



DAY_DEPENDENCY_ROLES_V2=('core.futures_bot_reconcile:FuturesReconcileMixin._reconcile_loop', 'core.futrend_day_inventory_sql_v1:_constants', 'trading.futrend_day_inventory_source_v1:validate_inventory_request_data', 'core.futrend_cash_day_v4:_matches_calendar_origin', 'trading.futrend_risk_day_v4:read_actual_coverage_lag_policy_db', 'trading.risk_manager:_finite_float_or_none', 'core.database:_utcnow', 'trading.futrend_closed_consumer_adapter_v1:read_actual_futrend_ui_day_v1', 'core.futrend_episode_intent_v1:schema_statements_v1', 'launcher.core.metrics_service:_unique_metrics_json_object', 'trading.funding_settlement_projection_v2:_flags', 'trading.futrend_cash_batch_plan:bind_activity_fragment_executions', 'core.native_cash_price_receipt_v4:_validate_constants', 'trading.funding_settlement_cash_v2:_flags', 'core.futrend_day_schema26:verify_futrend_day_schema26_db', 'core.funding_settlement_cash_sql_v2:_owner', 'core.futrend_funding_source_stage_v1:native_anchor_schema_statements_v1', 'core.futrend_cash_publication_sql_v1:_validate_constants', 'core.futrend_allocation_native_batches_v2:_validate_native_batch_constants', 'core.futrend_allocation_dag_sql_v1:_validate_schema20_constants', 'core.futrend_native_closed_allocation_v1:_validate_constants', 'core.futrend_native_closed_baseline_v1:schema_statements_v1', 'core.futrend_trade_receipt_sql_v1:_read_day_schema_extensions', 'trading.funding_allocation_v3_r1:authority_flags', 'trading.original_position_identity:_canonical', 'core.clock:_clear_availability_bound_locked', 'trading.futures_reduce_fill_ledger:_raw', 'trading.futrend_cash_worker:_finite', 'trading.allocation_domain_equivalence_v1:_owner', 'core.futrend_entry_finance_seal_v1:schema_records_v1', 'core.futrend_training_finance_pit_v1:read_actual_trade_closed_generation_pit_db', 'trading.allocation_replay_basis_v1:_codec', 'core.futrend_native_terminal_v1:schema_statements_v1', 'core.futrend_allocation_sql_v3:_db', 'core.futrend_allocation_schema21:_schema_reference_definition_db', 'core.futrend_allocation_prefix_epoch_v1:_validate_prefix_epoch_constants', 'core.futrend_prefix_index_schema24:_validate_prefix_index_schema24_constants_data', 'bot_utils.trade_state:_row_is_proven_flat_pending_accounting', 'trading.original_futrend_training:_pinned_read_scope', 'trading.native_training_qualification:_bytes', 'trading.futrend_cash_allocation_plan_v3:_text', 'trading.funding_evidence:_keys', 'trading.position_cash_batch_evidence:prefix_ref', 'trading.position_activity_v2:_id', 'trading.futrend_native_closed_settlement_v1:project_native_closed_settlement_data')

def _prepare_dependency_profile_v2_data():
    """Fresh original runtime source identities; no persisted success grant."""
    import sys
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.native_training_qualification import _origin,_resolve
    owner_fn,owner_pin=_origin(domain.__name__,'_owner')
    if owner_fn is not domain._owner or not owner_pin.matches(owner_fn):
        raise ValueError('actual dependency source owner differs')
    owner=owner_fn()
    read,read_pin=_origin(owner.__name__,'_read_compiled_owner')
    if read is not owner._read_compiled_owner or not read_pin.matches(read):
        raise ValueError('actual dependency whole source reader differs')
    profile={};holds=[]
    for declaration in DAY_DEPENDENCY_ROLES_V2:
        module_name,path=declaration.split(':',1)
        function,proof=_origin(module_name,path)
        module=sys.modules[module_name]
        source_path,raw,top,sha=read(module)
        if not proof.matches(function) or _resolve(module_name,path)!=(module,function):
            raise ValueError('actual dependency routing changed')
        profile[module_name]=sha;holds.append((module_name,path,module,function,proof))
    for module_name,path,module,function,proof in holds:
        if _resolve(module_name,path)!=(module,function) or not proof.matches(function):
            raise ValueError('actual dependency identity changed')
    if owner_fn is not domain._owner or not owner_pin.matches(owner_fn) or read is not owner._read_compiled_owner or not read_pin.matches(read):
        raise ValueError('actual dependency source bootstrap changed')
    return profile


def _prepare_component_source_binding_v2_data():
    """Current code DATA only; it cannot issue financial input or read ACKs."""
    from trading.native_training_qualification import _origin
    source_fn,source_pin=_origin(__name__,'_prepare_day_audit_sources_data')
    if source_fn is not _prepare_day_audit_sources_data or not source_pin.matches(source_fn):
        raise ValueError('actual component source factory differs')
    sources=source_fn()
    try:
        binding=dict(schema=2,kind='actual_component_source_binding_v2',
            controller_profile=_day_component_profile_v2(sources),
            dependencies=_prepare_dependency_profile_v2_data())
        _assert_day_audit_sources_data(sources)
        return binding
    finally:
        from trading import allocation_domain_equivalence_v1 as domain
        domain._check_direct_owners(sources[3],fresh=True)
        if source_fn is not _prepare_day_audit_sources_data or not source_pin.matches(source_fn):
            raise ValueError('actual component source factory changed')


def _component_source_binding_matches_v2_data(value,current):
    from trading.futrend_cash_batch_plan import hash_text
    if value is None:return False
    if (type(value) is not dict or set(value)!={'schema','kind','controller_profile','dependencies'}
            or type(value['schema']) is not int or value['schema']!=2
            or value['kind']!='actual_component_source_binding_v2' or type(value['dependencies']) is not dict
            or set(value['dependencies'])!=set(current['dependencies'])):
        raise ValueError('actual closed component source binding required')
    hash_text(value['controller_profile'])
    for name,sha in value['dependencies'].items():
        if type(name) is not str:raise ValueError('actual dependency module name required')
        hash_text(sha)
    return value==current


def _component_profile_matches_v2_data(meta,binding):
    from trading.futrend_cash_batch_plan import digest,hash_text
    if meta is None:return False
    vector=meta.get('profile_vector')
    if (type(vector) is not dict or set(vector)!={'controller','dependency_profile','reader_profiles'}
            or type(vector['reader_profiles']) is not list or len(vector['reader_profiles'])>4):
        raise ValueError('actual retained component profile preimage required')
    hash_text(vector['controller']);hash_text(vector['dependency_profile'])
    if (vector['controller']!=binding['controller_profile']
            or vector['dependency_profile']!=digest(binding['dependencies'])
            or digest(vector)!=meta['source_profile']):return False
    for profile in vector['reader_profiles']:
        if type(profile) is not list or len(profile)>64:raise ValueError('actual finite original reader source profile required')
        for record in profile:
            if type(record) is not dict or set(record)!={'module','source_sha256'} or type(record['module']) is not str:
                raise ValueError('actual original source profile member required')
            hash_text(record['source_sha256'])
            if binding['dependencies'].get(record['module'])!=record['source_sha256']:return False
    return True



def _day_turn_cost_v2_data(context):
    """Conservative TOTAL SQL writes, including immutable nodes/edges/seals."""
    nodes=sum(2+len(children) for page in context.get('nodes',()) for key,raw,children in page)
    writes=(1+nodes+sum(len(context[name]) for name in ('work','facts','totals'))
        +int(context.get('snapshot_insert') is not None)+int(context.get('snapshot_witness') is not None))
    children=len({(kind,key) for kind,key,old,new in context['work'] if new is not None})
    return writes,children


def _day_turn_budget_v2_data(context):
    if context.get('v2') is not True:return
    writes,children=_day_turn_cost_v2_data(context)
    if writes>context.get('write_limit',128) or children>context.get('child_limit',16):
        raise context['budget_error']


def _day_turn_unit_v2_data(context,state,action):
    """Rollback PREPARED DATA only; never rollback/adopt a financial ACK."""
    from copy import deepcopy
    lists={name:list(context[name]) for name in ('work','facts','totals','nodes')}
    before=deepcopy(state)
    keys=set(context)
    extra={name:deepcopy(context.get(name)) for name in ('native_input_updates','current_reader_profiles')}
    try:
        result=action();_day_turn_budget_v2_data(context)
        return True,result
    except RuntimeError as error:
        if error is not context['budget_error']:raise
        state.clear();state.update(before)
        for name,value in lists.items():context[name][:]=value
        for name,value in extra.items():
            if name in keys:context[name]=value
        for name in set(context)-keys:del context[name]
        return False,None


def _primary_child_reservation_v2_db(conn,context,state):
    phase=state['phase']
    if phase in ('bootstrap_prices','bootstrap_producers'):return 16
    if phase=='inventory_members':return 16 if state['inventory_phase']=='funding_second' else 2
    if phase=='work':
        row=conn.execute('SELECT 1 FROM main.'+DAY_AUDIT_WORK+
            " WHERE scope_sha256=? AND fact_kind='seal_subjects' LIMIT 1",(context['scope_sha256'],)).fetchone()
        return 16 if row is not None else 6
    return 2



def _prepare_day_mutation_refresh_v2_db(conn,context,row,after_key,limit):
    """One actual mutation -> at most sixteen indexed native event refreshes."""
    revision,table,operation,key1,key2,key3,old1,old2,old3=row
    scope=context['scope_sha256'];direct=None;rows=[]
    if table in ('futrend_native_closed_allocation_heads_v1','futrend_native_closed_applied_heads_v1',
            'futrend_native_closed_applied_witnesses_v1'):
        direct=key2
    elif table=='futrend_native_closed_allocation_read_receipts_v1':
        found=conn.execute('SELECT native_event_id FROM main.futrend_native_closed_allocation_results_v1 '
            'WHERE result_id=?',(int(key1),)).fetchone()
        direct=None if found is None else found[0]
    elif table=='futrend_settlement_allocation_read_receipts_v2':
        found=conn.execute('SELECT scope_sha256,native_event_id FROM main.futrend_settlement_allocation_read_receipts_v2 '
            'WHERE receipt_id=?',(int(key1),)).fetchone()
        direct=None if found is None or found[0]!=scope else found[1]
    elif table=='futrend_native_settlement_cash_v2':
        found=conn.execute('SELECT event_id FROM main.futrend_native_settlement_cash_v2 WHERE record_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_wire_admissions_v2':
        found=conn.execute('SELECT native_event_id FROM main.futrend_settlement_wire_admissions_v2 WHERE admission_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_cash_receipts_v2':
        found=conn.execute('SELECT c.event_id FROM main.futrend_settlement_cash_receipts_v2 r '
            'JOIN main.futrend_native_settlement_cash_v2 c ON c.record_id=r.cash_record_id WHERE r.receipt_id=?',
            (int(key1),)).fetchone();direct=None if found is None else found[0]
    elif table=='futrend_settlement_uid_read_receipts_v2':
        cursor='' if after_key is None else after_key
        rows=conn.execute('SELECT native_event_id FROM main.futrend_settlement_wire_admissions_v2 '
            'WHERE source_operation_id=? AND native_event_id>? ORDER BY native_event_id LIMIT ?',
            (int(key1),cursor,limit+1)).fetchall()
    elif table=='futrend_allocation_head_epochs_v2' and key1==scope:
        cursor='' if after_key is None else after_key
        rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
            ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
            "AND fact_kind='event' AND fact_key>? ORDER BY fact_key LIMIT ?",(scope,key2,cursor,limit+1)).fetchall()
    elif table=='futrend_position_cash_events_v1':
        original=conn.execute('SELECT scope_sha256,position_id FROM main.futrend_position_cash_events_v1 '
            'WHERE committed_record_id=?',(int(key1),)).fetchone()
        if original is not None and original[0]==scope:
            cursor='' if after_key is None else after_key
            rows=conn.execute('SELECT fact_key FROM main.'+DAY_AUDIT_FACTS+
                ' INDEXED BY idx_futrend_day_audit_pid_v1 WHERE scope_sha256=? AND position_id=? '
                "AND fact_kind='event' AND fact_key>? ORDER BY fact_key LIMIT ?",(scope,original[1],cursor,limit+1)).fetchall()
    if direct is not None:_queue_retained_day_event_data(conn,context,direct)
    for (key,) in rows[:limit]:_queue_retained_day_event_data(conn,context,key)
    return (rows[limit-1][0],False) if len(rows)>limit else (None,True)



def _verify_observed_window_takeover_v2_db(conn,context,state):
    """Bounded ORIGINAL member/PK readback after event Work has drained.

    No new window/ACK or equality grant is issued. A failed local handoff
    replays this fixed original window rather than losing its observation.
    """
    from core import futrend_day_inventory_sql_v1 as inventory
    from trading.futrend_cash_batch_plan import digest
    # Readback covers persisted map rows, never pre-commit maintenance DATA.
    if context['facts'] or context.get('native_input_updates'):return
    operation=state['inventory_operation_id']
    window=inventory.read_actual_inventory_window_db(conn,runtime_scope=context['scope'],
        operation_id=operation,as_of_ms=context['observed_upper'])
    if window is None or window['source_refs']!=state['pending_inventory_window']:
        raise ValueError('actual observed takeover source changed')
    if state.get('takeover_input_revision')!=state['native_input_revision']:
        state.update(takeover_input_revision=state['native_input_revision'],
            takeover_phase='subjects',takeover_cursor=None)
    phases=('subjects','history_first','history_second','open_first','open_second',
        'funding_first','funding_second','orders_first','orders_second')
    phase=state['takeover_phase'];cursor=state['takeover_cursor']
    if phase=='subjects':
        page=inventory.read_actual_inventory_subject_page_db(conn,operation_id=operation,
            after_subject=None if cursor is None else tuple(cursor),limit=16)
        entries=[(digest([s['subject_kind'],s['subject_key'],s['alias_kind']]),
            dict(subject_kind=s['subject_kind'],subject_key=s['subject_key'],alias_kind=s['alias_kind'],
                subject=s['subject'])) for s in page['rows']]
        next_cursor=page['next_subject']
    else:
        page=inventory.read_actual_inventory_member_page_db(conn,operation_id=operation,
            phase=phase,after_member_key=cursor,limit=16)
        entries=[(item['member_key'],item['member']) for item in page['rows']]
        next_cursor=page['next_member_key']
    for key,item in entries:
        if not _read_day_native_input_match_v2_db(conn,context['scope_sha256'],phase,key,item,
                window['completion']['native_uid_sha256']):
            state.update(phase='inventory_members',inventory_phase='subjects',inventory_cursor=None,
                inventory_subject_debt=0,inventory_pid_debt=0,takeover_phase=None,takeover_cursor=None,
                takeover_input_revision=None,native_reconcile_due=True)
            return
    if page['has_more']:
        state['takeover_cursor']=next_cursor
    elif phase!=phases[-1]:
        state.update(takeover_phase=phases[phases.index(phase)+1],takeover_cursor=None)
    else:
        # STATE commit still requires the actual global epoch/source/cookie CAS.
        # Financial completeness is evaluated separately; matched native input
        # DATA never clears absent cash/receipt/charged-quantity debt.
        state.update(inventory_sequence=state['pending_inventory_sequence'],phase='work',
            takeover_phase=None,takeover_cursor=None,takeover_input_revision=None)

