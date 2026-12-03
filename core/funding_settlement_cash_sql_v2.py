"""Original account settlement writer, immutable admission and typed SQL receipts.

Only a live original SourceStage finish frame can reach the writer. Economic
identity uses the native UID, never a credential hash or an observing bot.
Read receipts are explicitly later availability; they never repair a lost ACK.
"""
from copy import deepcopy
from decimal import Decimal
import hashlib
import json
import sqlite3
import sys
import threading
from types import FunctionType,GeneratorType,BuiltinFunctionType

CASH='futrend_native_settlement_cash_v2'
ADMISSION='futrend_settlement_wire_admissions_v2'
RECEIPT='futrend_settlement_cash_receipts_v2'
ALLOCATION_RECEIPT='futrend_settlement_allocation_read_receipts_v2'
UID_RECEIPT='futrend_settlement_uid_read_receipts_v2'
COVERAGE='futrend_settlement_payment_coverage_v3'
ALIAS_INDEX='futrend_settlement_source_alias_index_v3'
LEGACY_EPOCH='futrend_settlement_legacy_epoch_v3'
MAX_BATCH=128
LEGACY_FIELDS=('committed_record_id','scope_sha256','venue','position_id','event_id','entry_id','symbol',
    'position_type','settle_time_ms','signed_cost_decimal','native_payment_sha256','policy_id','disposition',
    'allocation_consumer_id','batch_sha256','source_facts_sha256','activity_facts_sha256','observation_lower_ms',
    'observation_upper_ms','trade_id','canonical_payload_sha256')

SCHEMA=(
    """CREATE TABLE IF NOT EXISTS futrend_settlement_uid_read_receipts_v2 (
        receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
        source_operation_id INTEGER NOT NULL UNIQUE REFERENCES futrend_funding_source_summaries_v1(operation_id),
        uid_record_id INTEGER NOT NULL, native_uid_sha256 TEXT NOT NULL CHECK(length(native_uid_sha256)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        credential_scope_sha256 TEXT NOT NULL CHECK(length(credential_scope_sha256)=64),
        kind TEXT NOT NULL CHECK(kind='existing_read_ack_v2'),
        available_lower_ms INTEGER NOT NULL CHECK(typeof(available_lower_ms)='integer' AND available_lower_ms>0),
        available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>=available_lower_ms),
        receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body)<=16384),
        receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64),
        FOREIGN KEY(uid_record_id,source_operation_id)
            REFERENCES futrend_funding_source_uids_v1(uid_record_id,operation_id))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_uid_receipt_subject_v2
        BEFORE INSERT ON futrend_settlement_uid_read_receipts_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_summaries_v1 s
            JOIN futrend_funding_source_operations_v1 o ON o.operation_id=s.operation_id
            JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=s.final_uid_id AND u.operation_id=s.operation_id
            WHERE s.operation_id=NEW.source_operation_id AND u.uid_record_id=NEW.uid_record_id AND u.role='final'
                AND u.native_uid_sha256=NEW.native_uid_sha256 AND o.scope_sha256=NEW.scope_sha256
                AND u.credential_scope_sha256=NEW.credential_scope_sha256)
        BEGIN SELECT RAISE(ABORT,'actual completed UID alias read required'); END""",
    """CREATE TABLE IF NOT EXISTS futrend_settlement_allocation_read_receipts_v2 (
        receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_sha256 TEXT NOT NULL,position_id TEXT NOT NULL,native_event_id TEXT NOT NULL,
        revision INTEGER NOT NULL,source_admission_id INTEGER NOT NULL REFERENCES futrend_allocation_admissions_v1(admission_id),
        kind TEXT NOT NULL CHECK(kind='existing_read_ack_v2'),
        available_lower_ms INTEGER NOT NULL,available_by_ms INTEGER NOT NULL CHECK(available_by_ms>=available_lower_ms),
        vector_sha256 TEXT NOT NULL CHECK(length(vector_sha256)=64),
        original_result_sha256 TEXT NOT NULL CHECK(length(original_result_sha256)=64),
        original_result_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body)<=4194304),
        receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64),
        UNIQUE(scope_sha256,position_id,native_event_id,revision,kind),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,revision)
            REFERENCES futrend_allocation_revisions_v4(scope_sha256,position_id,native_event_id,revision),
        FOREIGN KEY(scope_sha256,position_id,native_event_id,revision)
            REFERENCES futrend_allocation_original_result_seals_v2(scope_sha256,position_id,native_event_id,head_revision))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_allocation_receipt_actual_head_v2
        BEFORE INSERT ON futrend_settlement_allocation_read_receipts_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_allocation_revisions_v4 r
            JOIN futrend_allocation_original_result_seals_v2 s ON s.scope_sha256=r.scope_sha256
                AND s.position_id=r.position_id AND s.native_event_id=r.native_event_id AND s.head_revision=r.revision
            WHERE r.scope_sha256=NEW.scope_sha256 AND r.position_id=NEW.position_id
                AND r.native_event_id=NEW.native_event_id AND r.revision=NEW.revision
                AND r.admission_id=NEW.source_admission_id AND s.result_sha256=NEW.original_result_sha256
                AND s.result_root=NEW.original_result_root AND s.result_sha256=r.resolution_sha256)
        BEGIN SELECT RAISE(ABORT,'actual allocation receipt revision/admission required'); END""",
    """CREATE TABLE IF NOT EXISTS futrend_native_settlement_cash_v2 (
        record_id INTEGER PRIMARY KEY AUTOINCREMENT,
        native_account_uid_sha256 TEXT NOT NULL CHECK(length(native_account_uid_sha256)=64),
        venue TEXT NOT NULL CHECK(venue='mexc'),position_id TEXT NOT NULL,event_id TEXT NOT NULL,
        event_body BLOB NOT NULL CHECK(typeof(event_body)='blob' AND length(event_body)<=16384),
        event_sha256 TEXT NOT NULL CHECK(length(event_sha256)=64),
        economic_time_ms INTEGER NOT NULL CHECK(typeof(economic_time_ms)='integer' AND economic_time_ms>0),
        legacy_event_record_id INTEGER REFERENCES futrend_position_cash_events_v1(committed_record_id),
        economic_owner TEXT NOT NULL CHECK(economic_owner IN ('native_cash_v2','retained_legacy_reference')),
        CHECK((economic_owner='retained_legacy_reference')=(legacy_event_record_id IS NOT NULL)),
        UNIQUE(native_account_uid_sha256,venue,position_id,event_id))""",
    """CREATE TABLE IF NOT EXISTS futrend_settlement_wire_admissions_v2 (
        admission_id INTEGER PRIMARY KEY AUTOINCREMENT,
        cash_record_id INTEGER NOT NULL REFERENCES futrend_native_settlement_cash_v2(record_id),
        source_operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_summaries_v1(operation_id),
        source_input_owner TEXT NOT NULL DEFAULT 'original_funding_source_stage_v1'
            CHECK(source_input_owner='original_funding_source_stage_v1'),
        source_input_version INTEGER NOT NULL DEFAULT 1 CHECK(source_input_version=1),
        native_event_id TEXT NOT NULL,source_input_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        page_num INTEGER NOT NULL,page_purpose TEXT NOT NULL DEFAULT 'page' CHECK(page_purpose='page'),
        wire_page_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        uid_evidence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        actual_preimage BLOB NOT NULL CHECK(typeof(actual_preimage)='blob' AND length(actual_preimage)<=262144),
        prior_cash_record_id INTEGER REFERENCES futrend_native_settlement_cash_v2(record_id),
        prior_cash_sha256 TEXT CHECK(length(prior_cash_sha256)=64),
        owner_profile_sha256 TEXT NOT NULL CHECK(length(owner_profile_sha256)=64),
        UNIQUE(source_operation_id,native_event_id),
        FOREIGN KEY(source_operation_id,native_event_id)
            REFERENCES futrend_funding_source_payments_v1(operation_id,event_id),
        FOREIGN KEY(source_operation_id,page_purpose,page_num)
            REFERENCES futrend_funding_source_pages_v1(operation_id,purpose,page_num),
        CHECK((prior_cash_record_id IS NULL)=(prior_cash_sha256 IS NULL)))""",
    """CREATE TABLE IF NOT EXISTS futrend_settlement_cash_receipts_v2 (
        receipt_id INTEGER PRIMARY KEY AUTOINCREMENT,
        cash_record_id INTEGER NOT NULL REFERENCES futrend_native_settlement_cash_v2(record_id),
        admission_id INTEGER NOT NULL REFERENCES futrend_settlement_wire_admissions_v2(admission_id),
        kind TEXT NOT NULL CHECK(kind IN ('original_commit_ack_v2','existing_read_ack_v2')),
        available_lower_ms INTEGER NOT NULL CHECK(typeof(available_lower_ms)='integer' AND available_lower_ms>0),
        available_by_ms INTEGER NOT NULL CHECK(typeof(available_by_ms)='integer' AND available_by_ms>=available_lower_ms),
        receipt_body BLOB NOT NULL CHECK(typeof(receipt_body)='blob' AND length(receipt_body)<=16384),
        receipt_sha256 TEXT NOT NULL CHECK(length(receipt_sha256)=64),
        UNIQUE(admission_id,kind))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_wire_original_fk_v2 BEFORE INSERT
        ON futrend_settlement_wire_admissions_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_payments_v1 p
            JOIN futrend_funding_source_pages_v1 w ON w.operation_id=p.operation_id AND w.purpose=p.purpose AND w.page_num=p.page_num
            JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=p.operation_id
            JOIN futrend_native_settlement_cash_v2 c ON c.record_id=NEW.cash_record_id
            WHERE p.operation_id=NEW.source_operation_id AND p.event_id=NEW.native_event_id
                AND p.record_root=NEW.source_input_root AND w.evidence_root=NEW.wire_page_root
                AND s.uid_root=NEW.uid_evidence_root AND c.event_id=p.event_id
                AND (NEW.prior_cash_record_id IS NULL OR
                    (NEW.prior_cash_record_id=c.record_id AND NEW.prior_cash_sha256=c.event_sha256)))
        BEGIN SELECT RAISE(ABORT,'actual immutable source input/page/head required'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_receipt_actual_subject_v2 BEFORE INSERT
        ON futrend_settlement_cash_receipts_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_settlement_wire_admissions_v2 a WHERE a.admission_id=NEW.admission_id
                AND a.cash_record_id=NEW.cash_record_id)
        BEGIN SELECT RAISE(ABORT,'actual typed receipt admission required'); END""",
    'CREATE INDEX IF NOT EXISTS idx_futrend_settlement_input_v2 ON futrend_settlement_wire_admissions_v2(source_input_root,cash_record_id)',
    'CREATE INDEX IF NOT EXISTS idx_futrend_settlement_cash_receipt_v2 ON futrend_settlement_cash_receipts_v2(cash_record_id,receipt_id)',
    'CREATE INDEX IF NOT EXISTS idx_futrend_settlement_uid_receipt_v2 ON futrend_settlement_uid_read_receipts_v2(scope_sha256,native_uid_sha256,receipt_id)',
)


def _owner():
    from core import futrend_funding_source_stage_v1
    return futrend_funding_source_stage_v1


def _canonical(value,limit=262144):
    return _owner()._canonical(value,limit)


def _hash(value):
    return hashlib.sha256(_canonical(value,4194304)).hexdigest()


def _base_schema():
    statements=list(SCHEMA)
    keys={CASH:'record_id',ADMISSION:'admission_id',RECEIPT:'receipt_id',ALLOCATION_RECEIPT:'receipt_id',UID_RECEIPT:'receipt_id'}
    for table,key in keys.items():
        for action in ('UPDATE','DELETE'):
            statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_'+action.lower()+' BEFORE '+action+
                ' ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable original settlement evidence'); END")
        alternate={CASH:'old.native_account_uid_sha256=NEW.native_account_uid_sha256 AND old.venue=NEW.venue '
                'AND old.position_id=NEW.position_id AND old.event_id=NEW.event_id',
            ADMISSION:'old.source_operation_id=NEW.source_operation_id AND old.native_event_id=NEW.native_event_id',
            RECEIPT:'old.admission_id=NEW.admission_id AND old.kind=NEW.kind',
            UID_RECEIPT:'old.source_operation_id=NEW.source_operation_id',
            ALLOCATION_RECEIPT:'old.scope_sha256=NEW.scope_sha256 AND old.position_id=NEW.position_id '
                'AND old.native_event_id=NEW.native_event_id AND old.revision=NEW.revision AND old.kind=NEW.kind'}[table]
        statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' old WHERE old.'+key+'=NEW.'+key+' OR ('+alternate+')) '+
            "BEGIN SELECT RAISE(ABORT,'immutable original settlement identity'); END")
    return tuple(statements)


R6_SCHEMA=(
    """CREATE TABLE IF NOT EXISTS futrend_settlement_legacy_epoch_v3 (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_legacy_epoch_v3_linear
        BEFORE UPDATE ON futrend_settlement_legacy_epoch_v3 WHEN NEW.singleton!=OLD.singleton
            OR NEW.revision!=OLD.revision+1
        BEGIN SELECT RAISE(ABORT,'actual legacy epoch must advance once'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_legacy_epoch_v3_no_delete
        BEFORE DELETE ON futrend_settlement_legacy_epoch_v3
        BEGIN SELECT RAISE(ABORT,'actual legacy epoch is retained'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_legacy_epoch_v3_no_replace
        BEFORE INSERT ON futrend_settlement_legacy_epoch_v3
        WHEN EXISTS(SELECT 1 FROM futrend_settlement_legacy_epoch_v3 WHERE singleton=NEW.singleton)
        BEGIN SELECT RAISE(ABORT,'actual legacy epoch cannot reset'); END""",
    """CREATE TABLE IF NOT EXISTS futrend_settlement_source_alias_index_v3 (
        alias_id INTEGER PRIMARY KEY AUTOINCREMENT,
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        native_uid_sha256 TEXT NOT NULL CHECK(length(native_uid_sha256)=64),
        source_operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_summaries_v1(operation_id),
        final_uid_id INTEGER NOT NULL,
        UNIQUE(scope_sha256,native_uid_sha256),
        FOREIGN KEY(final_uid_id,source_operation_id)
            REFERENCES futrend_funding_source_uids_v1(uid_record_id,operation_id))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_source_alias_index_v3_subject
        BEFORE INSERT ON futrend_settlement_source_alias_index_v3 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_summaries_v1 s
            JOIN futrend_funding_source_operations_v1 o ON o.operation_id=s.operation_id
            JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=s.final_uid_id AND u.operation_id=s.operation_id
            WHERE s.operation_id=NEW.source_operation_id AND s.final_uid_id=NEW.final_uid_id
                AND u.role='final' AND o.scope_sha256=NEW.scope_sha256 AND u.native_uid_sha256=NEW.native_uid_sha256)
        BEGIN SELECT RAISE(ABORT,'actual immutable source alias required'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_summary_alias_index_v3
        AFTER INSERT ON futrend_funding_source_summaries_v1 BEGIN
            INSERT INTO futrend_settlement_source_alias_index_v3
                (scope_sha256,native_uid_sha256,source_operation_id,final_uid_id)
            SELECT o.scope_sha256,u.native_uid_sha256,NEW.operation_id,NEW.final_uid_id
            FROM futrend_funding_source_operations_v1 o
            JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=NEW.final_uid_id AND u.operation_id=o.operation_id
            WHERE o.operation_id=NEW.operation_id AND u.role='final' AND NOT EXISTS (
                SELECT 1 FROM futrend_settlement_source_alias_index_v3 a
                WHERE a.scope_sha256=o.scope_sha256 AND a.native_uid_sha256=u.native_uid_sha256);
        END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_alias_epoch_v3
        AFTER INSERT ON futrend_settlement_source_alias_index_v3 BEGIN
            UPDATE futrend_settlement_legacy_epoch_v3 SET revision=revision+1 WHERE singleton=1;
            SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'actual alias epoch missing') END;
        END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_legacy_event_epoch_v3
        AFTER INSERT ON futrend_position_cash_events_v1 BEGIN
            UPDATE futrend_settlement_legacy_epoch_v3 SET revision=revision+1 WHERE singleton=1;
            SELECT CASE WHEN changes()!=1 THEN RAISE(ABORT,'actual legacy epoch missing') END;
        END""",
    'CREATE INDEX IF NOT EXISTS idx_futrend_settlement_legacy_identity_v3 ON futrend_position_cash_events_v1(venue,position_id,event_id,scope_sha256)',
    """CREATE TABLE IF NOT EXISTS futrend_settlement_payment_coverage_v3 (
        source_operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_summaries_v1(operation_id),
        event_number INTEGER NOT NULL CHECK(typeof(event_number)='integer' AND event_number>=1),
        native_event_id TEXT NOT NULL, source_input_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        admission_id INTEGER NOT NULL REFERENCES futrend_settlement_wire_admissions_v2(admission_id),
        receipt_id INTEGER NOT NULL REFERENCES futrend_settlement_cash_receipts_v2(receipt_id),
        PRIMARY KEY(source_operation_id,event_number),
        FOREIGN KEY(source_operation_id,native_event_id)
            REFERENCES futrend_funding_source_payments_v1(operation_id,event_id))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_payment_coverage_v3_next
        BEFORE INSERT ON futrend_settlement_payment_coverage_v3 WHEN
            NEW.event_number!=COALESCE((SELECT MAX(event_number)+1 FROM futrend_settlement_payment_coverage_v3
                WHERE source_operation_id=NEW.source_operation_id),1)
            OR NOT EXISTS (SELECT 1 FROM futrend_funding_source_payments_v1 p
                JOIN futrend_settlement_wire_admissions_v2 a ON a.admission_id=NEW.admission_id
                JOIN futrend_settlement_cash_receipts_v2 r ON r.receipt_id=NEW.receipt_id AND r.admission_id=a.admission_id
                JOIN futrend_native_settlement_cash_v2 c ON c.record_id=a.cash_record_id AND c.record_id=r.cash_record_id
                JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=p.operation_id
                JOIN futrend_funding_source_operations_v1 o ON o.operation_id=s.operation_id
                JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=s.final_uid_id AND u.operation_id=s.operation_id
                WHERE p.operation_id=NEW.source_operation_id AND p.event_id=NEW.native_event_id
                    AND p.event_number=NEW.event_number AND p.record_root=NEW.source_input_root
                    AND a.source_operation_id=p.operation_id AND a.native_event_id=p.event_id
                    AND a.source_input_root=p.record_root AND c.event_id=p.event_id AND c.venue='mexc'
                    AND c.position_id=o.position_id AND c.native_account_uid_sha256=u.native_uid_sha256
                    AND u.role='final' AND p.event_number<=s.native_count)
        BEGIN SELECT RAISE(ABORT,'actual next source payment and typed cash receipt required'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_settlement_uid_receipt_coverage_v3
        BEFORE INSERT ON futrend_settlement_uid_read_receipts_v2 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_summaries_v1 s WHERE s.operation_id=NEW.source_operation_id
                AND s.native_count=COALESCE((SELECT MAX(event_number) FROM futrend_settlement_payment_coverage_v3
                    WHERE source_operation_id=s.operation_id),0))
        BEGIN SELECT RAISE(ABORT,'complete original payment coverage required'); END""",
)


def _r6_schema():
    statements=list(R6_SCHEMA)
    for table,predicate in ((ALIAS_INDEX,'old.alias_id=NEW.alias_id OR (old.scope_sha256=NEW.scope_sha256 '
            'AND old.native_uid_sha256=NEW.native_uid_sha256)'),
            (COVERAGE,'old.source_operation_id=NEW.source_operation_id AND old.event_number=NEW.event_number')):
        for action in ('UPDATE','DELETE'):
            statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_'+action.lower()+' BEFORE '+action+
                ' ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable actual settlement coverage/index'); END")
        statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' old WHERE '+predicate+') '+
            "BEGIN SELECT RAISE(ABORT,'immutable actual settlement coverage/index identity'); END")
    return tuple(statements)


def _schema():
    return _base_schema()+_r6_schema()


def initialize_settlement_cash_schema_v2_db(connection):
    if type(connection) is not sqlite3.Connection or not connection.in_transaction:
        raise ValueError('actual settlement migration transaction required')
    from trading.native_training_qualification import _origin
    parent=sys._getframe(1);module=parent.f_globals.get('__name__');name=parent.f_code.co_name
    if (module,name) not in (('core.futrend_allocation_dag_sql_v1','_create_schema21'),
            ('core.futrend_allocation_schema21','migrate_futrend_allocation_schema21')):
        raise ValueError('actual schema21 administrative/DDL-reference owner required')
    function,held=_origin(module,name)
    if (parent.f_code is not function.__code__ or parent.f_globals is not function.__globals__
            or parent.f_locals.get('conn') is not connection or not held.matches(function)):
        raise ValueError('actual schema21 migration frame/connection differs')
    import re
    # The existing complete R4 schema is preserved; a partial base is never repaired.
    base_names=tuple(re.match(r'CREATE (TABLE|TRIGGER|INDEX) IF NOT EXISTS (\w+)',sql)[2] for sql in _base_schema())
    base_present=connection.execute('SELECT name FROM sqlite_master WHERE name IN ('+
        ','.join('?' for _ in base_names)+')',base_names).fetchall()
    if not base_present:
        for statement in _base_schema():connection.execute(statement)
    _check_schema(connection,statements=_base_schema())
    _owner()._check_schema(connection)
    names=tuple(re.match(r'CREATE (TABLE|TRIGGER|INDEX) IF NOT EXISTS (\w+)',sql)[2] for sql in _r6_schema())
    present=connection.execute('SELECT name FROM sqlite_master WHERE name IN ('+','.join('?' for _ in names)+')',names).fetchall()
    if present:
        _check_schema(connection)
        _legacy_epoch(connection)
    else:
        for statement in _r6_schema():connection.execute(statement)
        connection.execute('INSERT INTO '+LEGACY_EPOCH+'(singleton,revision) VALUES(1,0)')
        # A structural identity index, never an availability receipt. The sole
        # historical backfill runs in the original administrative schema TX.
        connection.execute('INSERT INTO '+ALIAS_INDEX+'(scope_sha256,native_uid_sha256,source_operation_id,final_uid_id) '
            'SELECT old.scope_sha256,old.native_uid_sha256,old.operation_id,s.final_uid_id FROM ('
            'SELECT o.scope_sha256,u.native_uid_sha256,MIN(s.operation_id) AS operation_id '
            'FROM futrend_funding_source_summaries_v1 s JOIN futrend_funding_source_operations_v1 o ON o.operation_id=s.operation_id '
            'JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=s.final_uid_id AND u.operation_id=s.operation_id '
            "WHERE u.role='final' GROUP BY o.scope_sha256,u.native_uid_sha256) old "
            'JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=old.operation_id')
    _check_schema(connection)
    if not held.matches(function):raise ValueError('actual schema21 migration owner changed')


def _check_schema(connection,*,statements=None):
    import re
    for statement in _schema() if statements is None else statements:
        match=re.match(r'CREATE (TABLE|TRIGGER|INDEX) IF NOT EXISTS (\w+)',statement)
        row=connection.execute('SELECT type,sql FROM sqlite_master WHERE name=?',(match[2],)).fetchone()
        if (row is None or row[0]!=match[1].lower()
                or _owner()._schema_sql(row[1])!=_owner()._schema_sql(statement)):
            raise ValueError('actual immutable settlement schema differs')


def _bind(stage,funding):
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.native_training_qualification import _origin
    owner=_owner();parent=sys._getframe(2)
    fn,held=_origin('core.futrend_funding_source_stage_v1','finish_actual_source_stage_db')
    if (type(stage) is not owner._ActualSourceStage or stage.closed or stage.phase!='complete'
            or parent.f_code is not fn.__code__ or parent.f_globals is not vars(owner)
            or parent.f_locals.get('stage') is not stage or parent.f_locals.get('result') is not funding
            or funding.get('source_operation_id')!=stage.operation_id):
        raise ValueError('genuine original source finish/receiver required')
    witness=domain._direct_owner_witness(sys.modules[__name__])
    paths=(('trading.funding_settlement_cash_v2','validate_settlement_event_body'),
        ('trading.futrend_cash_event_schema','validate_event_record'),
        ('trading.position_cash_runtime','_clock_sample'),
        ('trading.funding_allocation_v3_r1','rational'))
    functions=tuple((module,path,*_origin(module,path)) for module,path in paths)
    owners=(stage.owners[0]+(witness,),stage.owners[1]+functions,stage.owners[2])
    owner._check_owners(owners)
    return owners,fn,held


def _clock(stage):
    from trading.position_cash_runtime import _clock_sample
    local=stage.collector_frame.f_locals;clock=local.get('exchange_interval')
    if (type(clock) is not FunctionType or clock.__globals__ is not stage.source_function.__globals__
            or clock.__code__ not in stage.source_code.co_consts or clock.__name__!='exchange_interval'):
        raise ValueError('original collector clock closure required')
    return _clock_sample(clock)


def _head(connection,native_uid,position_id,event_id):
    row=connection.execute('SELECT record_id,event_body,event_sha256,legacy_event_record_id,economic_time_ms,economic_owner FROM '+CASH+
        " WHERE native_account_uid_sha256=? AND venue='mexc' AND position_id=? AND event_id=?",
        (native_uid,position_id,event_id)).fetchone()
    return None if row is None else tuple(row)


def _legacy(connection,stage,event_id):
    # The triple index restricts this to the same native event, and each alias
    # membership is one UNIQUE(scope,UID) point lookup, never an OP-history join.
    rows=connection.execute('SELECT '+','.join('e.'+name for name in LEGACY_FIELDS)+' FROM futrend_position_cash_events_v1 e '
        'INDEXED BY idx_futrend_settlement_legacy_identity_v3 '
        "WHERE e.venue='mexc' AND e.position_id=? AND e.event_id=? AND (e.scope_sha256=? OR EXISTS("
        'SELECT 1 FROM '+ALIAS_INDEX+' a WHERE a.scope_sha256=e.scope_sha256 AND a.native_uid_sha256=?)) LIMIT 2',
        (stage.identity['position_id'],event_id,stage.scope_sha256,stage.progress['uid_sha256'])).fetchall()
    if len(rows)>1:raise ValueError('multiple original legacy money identities require resolution')
    return None if not rows else dict(zip(LEGACY_FIELDS,rows[0]))


def _legacy_epoch(connection):
    row=connection.execute('SELECT revision FROM '+LEGACY_EPOCH+' WHERE singleton=1').fetchone()
    if row is None or type(row[0]) is not int or row[0]<0:
        raise ValueError('actual immutable-legacy/alias metadata epoch required')
    return row[0]


def _read_legacy_snapshot(stage,event_id):
    # No State reservation or Claim transaction. Changes to either immutable
    # legacy rows or the final-UID alias index increment one fixed metadata row.
    connection=stage.connection
    if connection.in_transaction:raise ValueError('standalone legacy read snapshot required')
    try:
        connection.execute('BEGIN')
        epoch=_legacy_epoch(connection);legacy=_legacy(connection,stage,event_id)
        connection.commit()
        return epoch,legacy
    except BaseException:
        if connection.in_transaction:connection.rollback()
        raise


def _candidate(stage,funding,row):
    from trading.funding_allocation_v3_r1 import rational
    from trading.funding_settlement_cash_v2 import validate_settlement_event_body,POLICY
    event_id,input_root,page_num,wire_root,_event_number=row
    with _owner()._ClaimTransaction(stage,False) as connection:
        evidence=connection.execute('SELECT evidence_json FROM futrend_funding_source_pages_v1 '
            "WHERE operation_id=? AND purpose='page' AND page_num=? AND evidence_root=?",
            (stage.operation_id,page_num,wire_root)).fetchone()
        if evidence is None:raise ValueError('actual immutable wire page missing')
        evidence_raw=evidence[0]
    evidence=json.loads(evidence_raw);matches=[event for event in evidence['wire_page']['events'] if event['event_id']==event_id]
    if len(matches)!=1:raise ValueError('actual original wire event membership missing')
    event=matches[0]
    body=dict(schema=2,kind='native_settlement_cash_economic_body_v2',
        native_account_uid_sha256=funding['native_account_uid_sha256'],venue='mexc',
        position_id=stage.identity['position_id'],event_id=event_id,symbol=stage.identity['symbol'],position_type='LONG',
        currency='USDT',settle_time_ms=event['settle_time_ms'],native_funding_exact=event['native_funding_exact'],
        signed_cost_exact=event['signed_cost_exact'],policy_id=POLICY)
    body=validate_settlement_event_body(body);raw=_canonical(body,16384)
    return dict(event_id=event_id,input_root=input_root,page_num=page_num,wire_root=wire_root,
        body=body,raw=raw,sha=hashlib.sha256(raw).hexdigest(),cost=rational(body['signed_cost_exact']))


def _source_settlement_rows_db(connection,*,operation_id,after_event_number,limit):
    # Every selected payment advances coverage, including a previously qualified
    # economic head. The (operation_id,event_number) UNIQUE index bounds work.
    if (type(limit) is not int or not 1<=limit<=MAX_BATCH
            or type(after_event_number) is not int or after_event_number<0):
        raise ValueError('bounded settlement keyset required')
    return [tuple(row) for row in connection.execute('SELECT p.event_id,p.record_root,p.page_num,w.evidence_root,p.event_number '
        'FROM futrend_funding_source_payments_v1 p JOIN futrend_funding_source_pages_v1 w '
        "ON w.operation_id=p.operation_id AND w.purpose='page' AND w.page_num=p.page_num "
        'WHERE p.operation_id=? AND p.event_number>? ORDER BY p.event_number LIMIT ?',
        (operation_id,after_event_number,limit)).fetchall()]


def _coverage_cursor(connection,operation_id):
    return connection.execute('SELECT COALESCE(MAX(event_number),0) FROM '+COVERAGE+
        ' WHERE source_operation_id=?',(operation_id,)).fetchone()[0]


def _source_receipt(connection,operation_id,row):
    # This operation's UNIQUE admission, with at most its two typed receipts.
    actual=connection.execute('SELECT a.admission_id,r.receipt_id FROM '+ADMISSION+' a JOIN '+RECEIPT+
        ' r ON r.admission_id=a.admission_id AND r.cash_record_id=a.cash_record_id '
        'WHERE a.source_operation_id=? AND a.native_event_id=? AND a.source_input_root=? '
        'AND a.page_num=? AND a.wire_page_root=? ORDER BY r.kind LIMIT 1',
        (operation_id,row[0],row[1],row[2],row[3])).fetchone()
    return None if actual is None else tuple(actual)


def _append_coverage(connection,operation_id,row,receipt):
    if _coverage_cursor(connection,operation_id)!=row[4]-1:
        raise ValueError('actual source payment coverage preimage changed')
    connection.execute('INSERT INTO '+COVERAGE+'(source_operation_id,event_number,native_event_id,source_input_root,'
        'admission_id,receipt_id) VALUES(?,?,?,?,?,?)',(operation_id,row[4],row[0],row[1],receipt[0],receipt[1]))
    if _coverage_cursor(connection,operation_id)!=row[4]:
        raise ValueError('actual source payment coverage postimage differs')


def _retain_actual_uid_read_receipt(stage,funding):
    # This final alias read also certifies that this immutable summary's cash
    # membership was drained through actual typed cash receipts. It is emitted
    # only by the completed last batch, never merely by a complete source scan.
    parent=sys._getframe(1)
    from trading.native_training_qualification import _origin
    function,held=_origin('core.funding_settlement_cash_sql_v2','retain_actual_source_settlements_db')
    if (parent.f_code is not function.__code__ or parent.f_globals is not globals()
            or parent.f_locals.get('stage') is not stage or parent.f_locals.get('funding') is not funding
            or parent.f_locals.get('cash_complete') is not True or not held.matches(function)):
        raise ValueError('actual fully drained source cash writer required for UID receipt')
    owner=_owner();before=_clock(stage)
    with owner._ClaimTransaction(stage,False) as conn:
        current=conn.execute('SELECT receipt_id FROM '+UID_RECEIPT+' WHERE source_operation_id=?',
            (stage.operation_id,)).fetchone()
        if current is not None:return
        row=conn.execute('SELECT s.final_uid_id,u.native_uid_sha256,u.credential_scope_sha256,o.scope_sha256,s.facts_sha256,s.native_count '
            'FROM futrend_funding_source_summaries_v1 s JOIN futrend_funding_source_operations_v1 o '
            'ON o.operation_id=s.operation_id JOIN futrend_funding_source_uids_v1 u '
            "ON u.uid_record_id=s.final_uid_id AND u.operation_id=s.operation_id AND u.role='final' "
            'WHERE s.operation_id=?',(stage.operation_id,)).fetchone()
        if (row is None or tuple(row[1:5])!=(funding['native_account_uid_sha256'],stage.scope['account_scope'],
                stage.scope_sha256,funding['facts_sha256']) or _coverage_cursor(conn,stage.operation_id)!=row[5]):
            raise ValueError('actual completed UID alias summary differs')
    after=_clock(stage);owner._clock_pair(before,after)
    receipt=dict(schema=2,kind='existing_read_ack_v2',source_operation_id=stage.operation_id,
        uid_record_id=row[0],native_uid_sha256=row[1],credential_scope_sha256=row[2],scope_sha256=row[3],
        summary_facts_sha256=row[4],covered_payment_count=row[5],clock_before=list(before),clock_after=list(after),
        available_lower_ms=before[0],available_by_ms=after[1],original_commit_ack_verified=False)
    raw=_canonical(receipt,16384);receipt_sha=hashlib.sha256(raw).hexdigest()
    with owner._ClaimTransaction(stage) as conn:
        if conn.execute('SELECT 1 FROM '+UID_RECEIPT+' WHERE source_operation_id=?',(stage.operation_id,)).fetchone() is None:
            conn.execute('INSERT INTO '+UID_RECEIPT+'(source_operation_id,uid_record_id,native_uid_sha256,'
                'scope_sha256,credential_scope_sha256,kind,available_lower_ms,available_by_ms,receipt_body,receipt_sha256) '
                'VALUES(?,?,?,?,?,?,?,?,?,?)',(stage.operation_id,row[0],row[1],row[3],row[2],'existing_read_ack_v2',
                before[0],after[1],raw,receipt_sha))


def retain_actual_source_settlements_db(stage,*,funding):
    """Bounded original commit/read path; no caller receipt or ACK timestamp."""
    owner=_owner();owners,source_fn,source_held=_bind(stage,funding)
    connection=stage.connection;_check_schema(connection)
    if connection.in_transaction:raise ValueError('actual standalone settlement membership read required')
    # Fixed source summary and a persistent bounded payment keyset; no State
    # lock and no repeated anti-join over all earlier examined payments.
    try:
        connection.execute('BEGIN')
        summary=connection.execute('SELECT native_count,facts_sha256 FROM futrend_funding_source_summaries_v1 '
            'WHERE operation_id=?',(stage.operation_id,)).fetchone()
        if (summary is None or tuple(summary)!=(funding['native_sequence']['event_count'],funding['facts_sha256'])):
            raise ValueError('actual immutable source summary/count differs')
        native_count=summary[0];covered=_coverage_cursor(connection,stage.operation_id)
        payment_highwater=connection.execute('SELECT COALESCE(MAX(event_number),0) FROM futrend_funding_source_payments_v1 '
            'WHERE operation_id=?',(stage.operation_id,)).fetchone()[0]
        if not 0<=covered<=native_count or payment_highwater!=native_count:
            raise ValueError('actual closed payment inventory/coverage differs')
        rows=_source_settlement_rows_db(connection,operation_id=stage.operation_id,
            after_event_number=covered,limit=MAX_BATCH)
        if len(rows)!=min(MAX_BATCH,native_count-covered) or any(row[4]!=covered+i+1 for i,row in enumerate(rows)):
            raise ValueError('actual bounded payment keyset has a gap')
        connection.commit()
    except BaseException:
        if connection.in_transaction:connection.rollback()
        raise
    preimage=_canonical(stage.preimage);owner_profile=_hash([(entry[0].__name__,entry[2]) for entry in owners[0]])
    for row in rows:
        # A prior crash may have left the original operation's receipt but not
        # its coverage row. Reuse that actual receipt, never fabricate an ACK.
        with owner._ClaimTransaction(stage) as conn:
            qualified=_source_receipt(conn,stage.operation_id,row)
            if qualified is not None:_append_coverage(conn,stage.operation_id,row,qualified)
        if qualified is not None:
            covered=row[4]
            continue
        candidate=_candidate(stage,funding,row)
        legacy_epoch,legacy=_read_legacy_snapshot(stage,candidate['event_id'])
        with owner._ClaimTransaction(stage,False) as conn:
            prior=_head(conn,funding['native_account_uid_sha256'],stage.identity['position_id'],candidate['event_id'])
        if prior is not None and prior[1:3]!=(candidate['raw'],candidate['sha']):
            raise ValueError('original native settlement economic identity conflicts')
        if legacy is not None:
            from trading.futrend_cash_event_schema import validate_event_record
            validate_event_record(legacy)
            if (Decimal(legacy['signed_cost_decimal'])!=candidate['cost']
                    or legacy['settle_time_ms']!=candidate['body']['settle_time_ms']):
                raise ValueError('actual legacy settlement contradicts original native money')
        legacy_id=None if legacy is None else legacy['committed_record_id']
        economic_owner='native_cash_v2' if legacy is None else 'retained_legacy_reference'
        head_tail=(legacy_id,candidate['body']['settle_time_ms'],economic_owner)
        if prior is not None and prior[3:]!=head_tail:
            raise ValueError('actual complete settlement economic/legacy head differs')
        before=_clock(stage)
        with owner._ClaimTransaction(stage) as conn:
            if (_head(conn,funding['native_account_uid_sha256'],stage.identity['position_id'],candidate['event_id'])!=prior
                    or _legacy_epoch(conn)!=legacy_epoch):
                raise ValueError('actual settlement Head/legacy preimage changed')
            new=prior is None
            if new:
                record_id=conn.execute('INSERT INTO '+CASH+'(native_account_uid_sha256,venue,position_id,event_id,'
                    'event_body,event_sha256,economic_time_ms,legacy_event_record_id,economic_owner) VALUES(?,?,?,?,?,?,?,?,?)',
                    (funding['native_account_uid_sha256'],'mexc',stage.identity['position_id'],candidate['event_id'],
                     candidate['raw'],candidate['sha'],candidate['body']['settle_time_ms'],
                     legacy_id,economic_owner)).lastrowid
            else:record_id=prior[0]
            old=conn.execute('SELECT admission_id,cash_record_id,source_input_root,wire_page_root FROM '+ADMISSION+
                ' WHERE source_operation_id=? AND native_event_id=?',(stage.operation_id,candidate['event_id'])).fetchone()
            if old is None:
                admission_id=conn.execute('INSERT INTO '+ADMISSION+'(cash_record_id,source_operation_id,native_event_id,'
                    'source_input_root,page_num,wire_page_root,uid_evidence_root,actual_preimage,prior_cash_record_id,'
                    'prior_cash_sha256,owner_profile_sha256) VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                    (record_id,stage.operation_id,candidate['event_id'],candidate['input_root'],candidate['page_num'],
                     candidate['wire_root'],funding['uid_evidence_root'],preimage,None if prior is None else prior[0],
                     None if prior is None else prior[2],owner_profile)).lastrowid
            else:
                if tuple(old[1:])!=(record_id,candidate['input_root'],candidate['wire_root']):
                    raise ValueError('actual original settlement admission differs')
                admission_id=old[0]
            post=_head(conn,funding['native_account_uid_sha256'],stage.identity['position_id'],candidate['event_id'])
            if post!=(record_id,candidate['raw'],candidate['sha'],*head_tail):
                raise ValueError('actual settlement SQL postimage differs')
        # The preceding native commit has actually returned. A crash before this
        # receipt leaves an economic row with unknown original availability.
        after=_clock(stage);owner._clock_pair(before,after)
        kind='original_commit_ack_v2' if new and legacy is None else 'existing_read_ack_v2'
        receipt=dict(schema=2,kind=kind,cash_record_id=record_id,admission_id=admission_id,
            event_sha256=candidate['sha'],source_operation_id=stage.operation_id,
            clock_before=list(before),clock_after=list(after),available_lower_ms=before[0],available_by_ms=after[1],
            original_commit_ack_verified=kind=='original_commit_ack_v2')
        receipt_raw=_canonical(receipt,16384);receipt_sha=hashlib.sha256(receipt_raw).hexdigest()
        with owner._ClaimTransaction(stage) as conn:
            if _head(conn,funding['native_account_uid_sha256'],stage.identity['position_id'],candidate['event_id'])!=post:
                raise ValueError('typed receipt actual immutable economic head differs')
            existing=conn.execute('SELECT receipt_id FROM '+RECEIPT+' WHERE admission_id=? AND kind=?',(admission_id,kind)).fetchone()
            if existing is None:
                receipt_id=conn.execute('INSERT INTO '+RECEIPT+'(cash_record_id,admission_id,kind,available_lower_ms,available_by_ms,'
                    'receipt_body,receipt_sha256) VALUES(?,?,?,?,?,?,?)',
                    (record_id,admission_id,kind,before[0],after[1],receipt_raw,receipt_sha)).lastrowid
            else:receipt_id=existing[0]
            _append_coverage(conn,stage.operation_id,row,(admission_id,receipt_id))
        covered=row[4]
    owner._check_owners(owners,fresh=True)
    if not source_held.matches(source_fn):raise ValueError('original source finish owner changed')
    cash_complete=covered==native_count
    if cash_complete:_retain_actual_uid_read_receipt(stage,funding)
    owner._check_owners(owners,fresh=True)
    if not source_held.matches(source_fn):raise ValueError('original source finish owner changed after final UID receipt')
    return dict(processed=len(rows),bounded_limit=MAX_BATCH,complete=cash_complete,
        covered_event_number=covered,native_count=native_count)


def _allocation_highwaters(connection):
    values={}
    for version,table in ((19,'futrend_allocation_revisions_v3'),(20,'futrend_allocation_revisions_v4')):
        if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone() is None:
            values[str(version)]=None
        else:values[str(version)]=connection.execute('SELECT COALESCE(MAX(rowid),0) FROM '+table).fetchone()[0]
    return values


def _allocation_vector(version,head,components):
    return dict(input_version=version,scope_sha256=head[1],revision=head[2],plan_sha256=head[3],
        event_record_sha256=head[4],claim_sha256=head[5],resolution_status=head[6],resolution_sha256=head[7],
        semantic_sha256=head[8],unresolved_exact=dict(num=head[9],den=head[10]),
        components=[dict(consumer_id=row[0],consumer_kind=row[1],exact_cost_num=row[2],exact_cost_den=row[3],
            component_body=json.loads(row[4])) for row in components])


def _allocation_clock():
    import time
    from trading.native_training_qualification import _origin
    function,held=_origin('core.clock','availability_time_interval_ms')
    for name in ('monotonic','monotonic_ns'):
        actual=getattr(time,name)
        if type(actual) is not BuiltinFunctionType or actual.__module__!='time' or actual.__name__!=name:
            raise ValueError('original native monotonic clock required')
    lower=time.monotonic_ns();interval=function();upper=time.monotonic_ns()
    if not held.matches(function) or type(interval) is not tuple or len(interval)!=2:
        raise ValueError('original bounded availability clock required')
    sample=(*interval,lower,upper)
    for value in sample:_owner()._integer(value,1)
    if sample[0]>sample[1] or lower>upper:raise ValueError('original availability interval differs')
    return sample


def retain_actual_allocation_read_receipt_db(context):
    """Read ACK from the held original selected-event phase after its commit.

    The phase has already derived and checked this event against its sealed
    basis. This connection reads its full current coupled SQL vector; no public
    historical expansion or K-times-history scan runs inside this hook.
    """
    from core import futrend_allocation_sql_v3 as source
    from core import futrend_allocation_native_batches_v2 as native
    from trading import allocation_replay_basis_v1 as replay
    from trading import allocation_domain_equivalence_v1 as domain
    from trading.native_training_qualification import _origin
    frame=sys._getframe(1);parent=frame.f_back
    commit,commit_held=_origin('core.futrend_allocation_sql_v3','_commit_actual_source20_retained_event_db')
    retain,retain_held=_origin('core.futrend_allocation_sql_v3','_retain_actual_source20_phase_event_db')
    if (frame.f_code is not commit.__code__ or frame.f_globals is not vars(source)
            or frame.f_locals.get('context') is not context or parent is None
            or parent.f_code is not retain.__code__ or parent.f_globals is not vars(source)
            or parent.f_locals.get('phase_commit') is not context):
        raise ValueError('original retained allocation postcommit frames required')
    handle=context['source_phase_handle'];host=context['host'];guards=context['guards']
    if (parent.f_locals.get('handle') is not handle or type(handle) is not source._ActualSource20ResumePhase
            or len(handle)!=16 or handle[0] is not host or handle[1] is not host.state
            or handle[3] is not threading.current_thread()
            or source._SOURCE20_RESUME_PHASES.get((id(host),handle[2])) is not handle):
        raise ValueError('actual held allocation phase identity required')
    phase=handle[11]
    if (type(phase) is not GeneratorType or phase.gi_frame is None
            or phase.gi_code is not replay.selected_source20_request_phase_data.__code__
            or phase.gi_frame.f_globals is not vars(replay)
            or phase.gi_frame.f_locals.get('basis') is not handle[9]
            or phase.gi_frame.f_locals.get('domain_basis') is not handle[10]
            or phase.gi_frame.f_locals.get('token') is not handle[12]
            or phase.gi_frame.f_locals.get('thread') is not handle[3]):
        raise ValueError('actual selected-event generator/basis/token differs')
    connection=frame.f_locals['conn'];subject=context['phase_subject'];event_id=context['event_id']
    if type(connection) is not sqlite3.Connection or connection.in_transaction or frame.f_locals.get('started') is not False:
        raise ValueError('original allocation commit must have returned')
    for name in ('prepared','outcome','head'):
        if frame.f_locals.get(name) is not context[name] or parent.f_locals.get(name) is not context[name]:
            raise ValueError('actual selected-event prepared/result identity differs')
    owner_witness=domain._direct_owner_witness(sys.modules[__name__])
    owners=_owner()._bind_owners()
    owners=(owners[0]+(owner_witness,),owners[1],owners[2])
    source._source20_owners_unchanged(handle[13],revalidate=True)
    _check_schema(connection)
    before=_allocation_clock()
    revision_columns=('scope_sha256','position_id','native_event_id','revision','previous_v19_revision',
        'previous_v20_revision','previous_resolution_sha256','legacy_input_event_id','new_input_event_id',
        'plan_sha256','event_record_sha256','claim_sha256','resolution_status','resolution_sha256',
        'semantic_sha256','unresolved_num','unresolved_den','admission_id')
    component_columns=('scope_sha256','position_id','native_event_id','revision','consumer_id',
        'consumer_kind','exact_cost_num','exact_cost_den','component_body')
    try:
        connection.execute('BEGIN')
        heads=connection.execute('SELECT '+','.join(revision_columns)+' FROM futrend_allocation_revisions_v4 '
            'WHERE scope_sha256=? AND position_id=? AND native_event_id=? ORDER BY revision DESC LIMIT 1',
            (subject[0],subject[2],event_id)).fetchall()
        if not heads:
            connection.commit()
            return None  # A legacy-only suppressed input has no V4 allocation.
        head=tuple(heads[0]);revision=head[3]
        components=[tuple(row) for row in connection.execute('SELECT '+','.join(component_columns)+
            ' FROM futrend_allocation_components_v4 WHERE scope_sha256=? AND position_id=? '
            'AND native_event_id=? AND revision=? ORDER BY consumer_id LIMIT 130',
            (subject[0],subject[2],event_id,revision)).fetchall()]
        result_seal=connection.execute('SELECT '+','.join(native.ORIGINAL_RESULT_COLUMNS)+
            ' FROM futrend_allocation_original_result_seals_v2 WHERE scope_sha256=? AND position_id=? '
            'AND native_event_id=? AND head_revision=?',(subject[0],subject[2],event_id,revision)).fetchone()
        fast=source._capture_actual_source20_phase_event_fast_db(connection,subject=subject,symbol=guards['symbol'],
            admission_id=context['admission_id'],event_id=event_id,require_current=False)
        connection.commit()
    except BaseException:
        if connection.in_transaction:connection.rollback()
        raise
    if len(components)>129 or not source._same_raw_snapshot(fast,frame.f_locals['after']):
        raise ValueError('actual complete coupled allocation read differs from committed postimage')
    inserted=frame.f_locals['revision_row']
    if inserted is not None:
        if (not source._same_raw_snapshot(head,inserted)
                or not source._same_raw_snapshot(tuple(components),
                    tuple(sorted(frame.f_locals['component_rows'],key=lambda value:value[4])))):
            raise ValueError('actual selected-event full revision/components differ')
    sealed=context['original_result_seal']
    if sealed is None or result_seal is None:return None
    # New and historical NoChange heads both need the genuine original R1
    # result. Row conservation or a current result with equal totals is not it.
    original_result=sealed['result'];sealed_row=tuple(result_seal)
    if (tuple(sealed['row'])!=sealed_row or sealed_row[:4]!=head[:4]
            or sealed_row[4]!=head[13] or sealed_row[7]!=head[10]
            or _hash(original_result)!=sealed_row[4]
            or _hash(source._resolution_semantics(original_result))!=head[14]
            or original_result['status']!=head[12]
            or original_result['unresolved']['exact_cost']!=dict(num=head[15],den=head[16])):
        raise ValueError('actual original R1 result seal/head differs')
    native._validate_original_result_components_data(original_result,
        tuple(source._typed_sql_row(values) for values in components),head=dict(zip(revision_columns,head)))
    projected=(0,head[0],head[3],head[9],head[10],head[11],head[12],head[13],head[14],head[15],head[16])
    vector=_allocation_vector(20,projected,[row[4:] for row in components]);vector_sha=_hash(vector)
    after=_allocation_clock();_owner()._clock_pair(before,after)
    receipt=dict(schema=2,kind='existing_read_ack_v2',scope_sha256=subject[0],position_id=subject[2],
        native_event_id=event_id,revision=revision,source_admission_id=head[17],vector=vector,vector_sha256=vector_sha,
        original_result_sha256=sealed_row[4],original_result_root=sealed_row[8],
        clock_before=list(before),clock_after=list(after),available_lower_ms=before[0],available_by_ms=after[1],
        original_commit_ack_verified=False)
    receipt_raw=_canonical(receipt,4194304);receipt_sha=hashlib.sha256(receipt_raw).hexdigest()
    _owner()._check_owners(owners,fresh=True)
    try:
        connection.execute('BEGIN IMMEDIATE')
        source._assert_actual_allocation_reservation(host,guards,frame.f_locals['bindings'],frame.f_locals['owner'],
            frame.f_locals['row'],frame.f_locals['revision'])
        fresh=source._capture_actual_source20_phase_event_fast_db(connection,subject=subject,symbol=guards['symbol'],
            admission_id=context['admission_id'],event_id=event_id,require_current=False)
        if not source._same_raw_snapshot(fast,fresh):raise ValueError('actual allocation receipt Claim/Input/Head CAS changed')
        fresh_seal=connection.execute('SELECT '+','.join(native.ORIGINAL_RESULT_COLUMNS)+
            ' FROM futrend_allocation_original_result_seals_v2 WHERE scope_sha256=? AND position_id=? '
            'AND native_event_id=? AND head_revision=?',sealed_row[:4]).fetchone()
        if fresh_seal is None or tuple(fresh_seal)!=sealed_row:
            raise ValueError('actual original R1 result seal CAS changed')
        existing=connection.execute('SELECT vector_sha256 FROM '+ALLOCATION_RECEIPT+
            ' WHERE scope_sha256=? AND position_id=? AND native_event_id=? AND revision=?',
            (subject[0],subject[2],event_id,revision)).fetchone()
        if existing is None:
            connection.execute('INSERT INTO '+ALLOCATION_RECEIPT+'(scope_sha256,position_id,native_event_id,revision,'
                'source_admission_id,kind,available_lower_ms,available_by_ms,vector_sha256,original_result_sha256,'
                'original_result_root,receipt_body,receipt_sha256) '
                'VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',(subject[0],subject[2],event_id,revision,head[17],'existing_read_ack_v2',
                before[0],after[1],vector_sha,sealed_row[4],sealed_row[8],receipt_raw,receipt_sha))
        elif existing[0]!=vector_sha:raise ValueError('actual coupled allocation receipt conflicts')
        source._assert_actual_allocation_reservation(host,guards,frame.f_locals['bindings'],frame.f_locals['owner'],
            frame.f_locals['row'],frame.f_locals['revision'])
        connection.commit()
    except BaseException:
        if connection.in_transaction:connection.rollback()
        raise
    _owner()._check_owners(owners,fresh=True)
    source._source20_owners_unchanged(handle[13],revalidate=True)
    if not commit_held.matches(commit) or not retain_held.matches(retain):
        raise ValueError('actual allocation receipt parent changed')
    return receipt


def _read_uid_alias_receipt(connection,*,scope_sha256,native_uid,uid_highwater,receipt_highwater,as_of_ms):
    row=connection.execute('SELECT r.source_operation_id,r.uid_record_id,r.native_uid_sha256,r.scope_sha256,'
        'r.credential_scope_sha256,r.kind,r.available_lower_ms,r.available_by_ms,r.receipt_body,r.receipt_sha256,s.facts_sha256 '
        'FROM '+UID_RECEIPT+' r JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=r.source_operation_id '
        'WHERE r.scope_sha256=? AND r.native_uid_sha256=? AND r.uid_record_id<=? AND r.receipt_id<=? '
        'AND (? IS NULL OR r.available_by_ms<=?) ORDER BY r.available_by_ms,r.receipt_id LIMIT 1',
        (scope_sha256,native_uid,uid_highwater,receipt_highwater,as_of_ms,as_of_ms)).fetchone()
    if row is None:raise ValueError('actual UID alias availability receipt missing')
    body=json.loads(row[8])
    fields=('source_operation_id','uid_record_id','native_uid_sha256','scope_sha256','credential_scope_sha256',
        'kind','available_lower_ms','available_by_ms')
    if (tuple(body.get(key) for key in fields)!=tuple(row[:8]) or body.get('schema')!=2
            or body.get('original_commit_ack_verified') is not False or body.get('summary_facts_sha256')!=row[10]
            or body.get('kind')!='existing_read_ack_v2' or _canonical(body,16384)!=row[8]
            or hashlib.sha256(row[8]).hexdigest()!=row[9]
            or body['clock_before'][0]!=row[6] or body['clock_after'][1]!=row[7]):
        raise ValueError('actual UID alias receipt differs')
    _owner()._clock_pair(tuple(body['clock_before']),tuple(body['clock_after']))
    return body


def _read_allocation_rows(connection,cash,highwaters,native_uid,receipt_highwater,uid_highwater,uid_receipt_highwater,as_of_ms):
    """Actual coupled revision DATA; unavailable receipts remain explicit."""
    candidates=[];scopes=set()
    for version,suffix in ((19,'v3'),(20,'v4')):
        highwater=highwaters[str(version)]
        if highwater is None:continue
        table='futrend_allocation_revisions_'+suffix
        available_clause=''
        parameters=[cash['position_id'],cash['event_id'],highwater,native_uid,uid_highwater,uid_receipt_highwater,as_of_ms,as_of_ms]
        if version==19 and as_of_ms is not None:continue  # No original qualified historical availability exists.
        if version==20 and as_of_ms is not None:
            available_clause=' AND EXISTS(SELECT 1 FROM '+ALLOCATION_RECEIPT+' a '
            available_clause+='WHERE a.scope_sha256=r.scope_sha256 AND a.position_id=r.position_id '
            available_clause+='AND a.native_event_id=r.native_event_id AND a.revision=r.revision '
            available_clause+='AND a.receipt_id<=? AND a.available_by_ms<=?)'
            parameters.extend((receipt_highwater,as_of_ms))
        predicate=' FROM '+table+' r WHERE r.position_id=? AND r.native_event_id=? AND r.rowid<=? AND EXISTS('
        predicate+=('SELECT 1 FROM futrend_funding_source_operations_v1 o JOIN futrend_funding_source_uids_v1 u '
            'ON u.operation_id=o.operation_id JOIN futrend_funding_source_summaries_v1 s '
            'ON s.operation_id=o.operation_id AND s.final_uid_id=u.uid_record_id '
            'JOIN '+UID_RECEIPT+' ur ON ur.source_operation_id=s.operation_id AND ur.uid_record_id=s.final_uid_id '
            "WHERE o.scope_sha256=r.scope_sha256 AND u.native_uid_sha256=? AND u.role='final' AND u.uid_record_id<=? "
            'AND ur.receipt_id<=? AND (? IS NULL OR ur.available_by_ms<=?))'+available_clause)
        scopes.update(row[0] for row in connection.execute('SELECT DISTINCT r.scope_sha256'+predicate+' LIMIT 2',parameters).fetchall())
        if len(scopes)>1:return [],['multiple_actual_allocation_scopes_unresolved']
        event_column='NULL' if version==19 else 'r.event_record_sha256'
        rows=connection.execute('SELECT r.rowid,r.scope_sha256,r.revision,r.plan_sha256,'+event_column+
            ',r.claim_sha256,r.resolution_status,r.resolution_sha256,r.semantic_sha256,r.unresolved_num,r.unresolved_den'+
            predicate+' ORDER BY r.revision DESC,r.rowid DESC LIMIT 1',parameters).fetchall()
        for row in rows:candidates.append((version,suffix,tuple(row)))
    if not candidates:return [],['actual_allocation_revision_missing']
    if len(scopes)!=1:return [],['multiple_actual_allocation_scopes_unresolved']
    candidates.sort(key=lambda entry:(entry[2][2],entry[0]),reverse=True)
    version,suffix,head=candidates[0]
    _read_uid_alias_receipt(connection,scope_sha256=head[1],native_uid=native_uid,
        uid_highwater=uid_highwater,receipt_highwater=uid_receipt_highwater,as_of_ms=as_of_ms)
    from fractions import Fraction
    from trading.funding_allocation_v3_r1 import rational
    inputs=connection.execute('SELECT signed_cost_num,signed_cost_den FROM futrend_native_payment_inputs_v3 '
        'WHERE scope_sha256=? AND position_id=? AND native_event_id=? UNION ALL '
        'SELECT signed_cost_num,signed_cost_den FROM futrend_native_payment_inputs_v4 '
        'WHERE scope_sha256=? AND position_id=? AND native_event_id=? LIMIT 2',
        (head[1],cash['position_id'],cash['event_id'])*2).fetchall()
    if (len(inputs)!=1 or Fraction(int(inputs[0][0]),int(inputs[0][1]))!=rational(cash['signed_cost_exact'])):
        return [],['actual_allocation_native_cost_binding_missing_or_conflicting']
    component_column='component_json' if version==19 else 'component_body'
    components=connection.execute('SELECT consumer_id,consumer_kind,exact_cost_num,exact_cost_den,'+component_column+
        ' FROM futrend_allocation_components_'+suffix+' WHERE scope_sha256=? AND position_id=? '
        'AND native_event_id=? AND revision=? ORDER BY consumer_id LIMIT 130',
        (head[1],cash['position_id'],cash['event_id'],head[2])).fetchall()
    if len(components)>129:raise ValueError('actual allocation vector exceeds original component bound')
    vector=_allocation_vector(version,head,components)
    receipt=None
    if version==20:
        receipt=connection.execute('SELECT a.kind,a.available_by_ms,a.vector_sha256,a.receipt_body,a.receipt_sha256,'
            'a.original_result_sha256,a.original_result_root,s.result_sha256,s.result_root,a.source_admission_id,a.available_lower_ms '
            'FROM '+ALLOCATION_RECEIPT+' a JOIN futrend_allocation_original_result_seals_v2 s '
            'ON s.scope_sha256=a.scope_sha256 AND s.position_id=a.position_id AND s.native_event_id=a.native_event_id '
            'AND s.head_revision=a.revision WHERE a.scope_sha256=? AND a.position_id=? AND a.native_event_id=? '
            'AND a.revision=? AND a.receipt_id<=? AND (? IS NULL OR a.available_by_ms<=?) '
            'ORDER BY a.available_by_ms,a.receipt_id LIMIT 1',
            (head[1],cash['position_id'],cash['event_id'],head[2],receipt_highwater,as_of_ms,as_of_ms)).fetchone()
    if receipt is None:
        return [dict(vector,position_id=cash['position_id'],native_event_id=cash['event_id'],receipt_kind=None,qualified=False,
            available_by_ms=None,receipt_status='actual_allocation_receipt_missing')],['actual_allocation_receipt_missing']
    body=json.loads(receipt[3])
    if (receipt[2]!=_hash(vector) or body['vector']!=vector or body['kind']!=receipt[0]
            or body['available_by_ms']!=receipt[1] or body['original_commit_ack_verified'] is not False
            or body['original_result_sha256']!=receipt[5] or receipt[5]!=receipt[7] or receipt[5]!=head[7]
            or body['original_result_root']!=receipt[6] or receipt[6]!=receipt[8]
            or body['source_admission_id']!=receipt[9] or body['available_lower_ms']!=receipt[10]
            or body['scope_sha256']!=head[1] or body['position_id']!=cash['position_id']
            or body['native_event_id']!=cash['event_id'] or body['revision']!=head[2]
            or body['clock_before'][0]!=receipt[10] or body['clock_after'][1]!=receipt[1]
            or receipt[3]!=_canonical(body,4194304) or hashlib.sha256(receipt[3]).hexdigest()!=receipt[4]):
        raise ValueError('actual complete coupled allocation receipt differs')
    _owner()._clock_pair(tuple(body['clock_before']),tuple(body['clock_after']))
    return [dict(vector,position_id=cash['position_id'],native_event_id=cash['event_id'],receipt_kind=receipt[0],qualified=True,
        available_by_ms=receipt[1],receipt_status='actual_existing_read_ack',source_record_refs=[receipt[4]])],[]


def read_settlement_cash_snapshot_v2(runtime_scope,*,as_of_ms=None,after_record_id=0,limit=128,snapshot=None,connection=None):
    """Bounded SQL snapshot read; accepts the caller's existing SQLite snapshot.

    This reader never opens a writer, creates a receipt or attributes account
    money to an observing strategy. Native-account resolution comes from actual
    completed signed UID operations. Historical page highwaters remain fixed.
    """
    from core import database as db
    from trading.funding_allocation_v3_r1 import pack,rational
    from trading.funding_settlement_cash_v2 import validate_settlement_event_body
    owner=_owner();owner._integer(after_record_id)
    if type(limit) is not int or not 1<=limit<=128:raise ValueError('bounded native settlement page required')
    if as_of_ms is not None:owner._integer(as_of_ms,1)
    scope_sha=_hash(runtime_scope)
    actual=db.get_connection() if connection is None else connection
    if type(actual) is not sqlite3.Connection:raise ValueError('actual SQLite settlement snapshot required')
    borrowed=actual.in_transaction
    if connection is not None and not borrowed:raise ValueError('supplied SQLite snapshot must already be active')
    try:
        if not borrowed:actual.execute('BEGIN')
        _check_schema(actual)
        uid_highwater=actual.execute('SELECT COALESCE(MAX(uid_record_id),0) FROM futrend_funding_source_uids_v1').fetchone()[0]
        uid_receipt_highwater=actual.execute('SELECT COALESCE(MAX(receipt_id),0) FROM '+UID_RECEIPT).fetchone()[0]
        if snapshot is not None:
            pinned_uid=owner._integer(snapshot['uid_evidence_highwater'])
            pinned_uid_receipt=owner._integer(snapshot['uid_receipt_highwater'])
            if pinned_uid>uid_highwater or pinned_uid_receipt>uid_receipt_highwater:
                raise ValueError('actual UID evidence/receipt snapshot highwater differs')
            uid_highwater=pinned_uid
            uid_receipt_highwater=pinned_uid_receipt
        accounts=actual.execute('SELECT DISTINCT u.native_uid_sha256 FROM futrend_funding_source_operations_v1 o '
            'JOIN futrend_funding_source_uids_v1 u ON u.operation_id=o.operation_id '
            'JOIN futrend_funding_source_summaries_v1 s ON s.operation_id=o.operation_id AND s.final_uid_id=u.uid_record_id '
            'JOIN '+UID_RECEIPT+' ur ON ur.source_operation_id=s.operation_id AND ur.uid_record_id=s.final_uid_id '
            "WHERE o.scope_sha256=? AND u.credential_scope_sha256=? AND u.role='final' AND u.uid_record_id<=? "
            'AND ur.receipt_id<=? AND (? IS NULL OR ur.available_by_ms<=?) LIMIT 2',
            (scope_sha,runtime_scope['account_scope'],uid_highwater,uid_receipt_highwater,as_of_ms,as_of_ms)).fetchall()
        if len(accounts)!=1:
            result=dict(schema=2,kind='native_settlement_cash_snapshot_v2',snapshot=None,rows=[],allocation_rows=[],
                next_record_id=after_record_id,has_more=False,pending_reasons=['native_account_uid_missing_or_conflicting'])
            if not borrowed:actual.commit()
            return result
        native_uid=accounts[0][0]
        alias=_read_uid_alias_receipt(actual,scope_sha256=scope_sha,native_uid=native_uid,
            uid_highwater=uid_highwater,receipt_highwater=uid_receipt_highwater,as_of_ms=as_of_ms)
        if alias['credential_scope_sha256']!=runtime_scope['account_scope']:
            raise ValueError('actual UID alias credential scope differs')
        current=dict(cash_highwater=actual.execute('SELECT COALESCE(MAX(record_id),0) FROM '+CASH).fetchone()[0],
            receipt_highwater=actual.execute('SELECT COALESCE(MAX(receipt_id),0) FROM '+RECEIPT).fetchone()[0],
            native_account_uid_sha256=native_uid,uid_evidence_highwater=uid_highwater,
            uid_receipt_highwater=uid_receipt_highwater,scope_sha256=scope_sha,as_of_ms=as_of_ms,
            allocation_revision_highwater=_allocation_highwaters(actual),
            allocation_receipt_highwater=actual.execute('SELECT COALESCE(MAX(receipt_id),0) FROM '+ALLOCATION_RECEIPT).fetchone()[0])
        if snapshot is not None:
            owner._shape(snapshot,current)
            for key in ('cash_highwater','receipt_highwater','allocation_receipt_highwater'):
                owner._integer(snapshot[key])
            owner._shape(snapshot['allocation_revision_highwater'],('19','20'))
            if (snapshot['native_account_uid_sha256']!=native_uid
                    or snapshot['scope_sha256']!=scope_sha or snapshot['as_of_ms']!=as_of_ms
                    or snapshot['cash_highwater']>current['cash_highwater']
                    or snapshot['receipt_highwater']>current['receipt_highwater']
                    or snapshot['allocation_receipt_highwater']>current['allocation_receipt_highwater']):
                raise ValueError('actual settlement snapshot highwaters differ')
            for version,value in snapshot['allocation_revision_highwater'].items():
                if value is not None:owner._integer(value)
                actual_value=current['allocation_revision_highwater'][version]
                if value is not None and (actual_value is None or value>actual_value):
                    raise ValueError('actual allocation snapshot highwater differs')
            current=deepcopy(snapshot)
        records=actual.execute('SELECT record_id,event_body,event_sha256,economic_time_ms,legacy_event_record_id '
            'FROM '+CASH+' WHERE native_account_uid_sha256=? AND record_id>? AND record_id<=? '
            'ORDER BY record_id LIMIT ?',(native_uid,after_record_id,current['cash_highwater'],limit+1)).fetchall()
        has_more=len(records)>limit;result_rows=[];allocation_rows=[];pending=set();last_examined=after_record_id
        for record_id,raw,event_sha,economic_time,legacy_id in records[:limit]:
            last_examined=record_id
            body=validate_settlement_event_body(json.loads(raw))
            if raw!=_canonical(body,16384) or hashlib.sha256(raw).hexdigest()!=event_sha or body['settle_time_ms']!=economic_time:
                raise ValueError('actual immutable economic body differs')
            receipt=actual.execute('SELECT r.receipt_id,r.kind,r.available_by_ms,r.receipt_body,r.receipt_sha256,'
                'r.admission_id,a.source_operation_id,r.available_lower_ms '
                'FROM '+RECEIPT+' r JOIN '+ADMISSION+' a ON a.admission_id=r.admission_id AND a.cash_record_id=r.cash_record_id '
                'WHERE r.cash_record_id=? AND r.receipt_id<=? AND (? IS NULL OR r.available_by_ms<=?) '
                'ORDER BY r.available_by_ms,r.receipt_id LIMIT 1',
                (record_id,current['receipt_highwater'],as_of_ms,as_of_ms)).fetchone()
            refs=[event_sha];kind=None;available=None
            if receipt is None:pending.add('actual_settlement_receipt_unavailable_at_snapshot')
            else:
                receipt_body=json.loads(receipt[3])
                if (hashlib.sha256(receipt[3]).hexdigest()!=receipt[4] or receipt[3]!=_canonical(receipt_body,16384)
                        or receipt_body['event_sha256']!=event_sha or receipt_body['cash_record_id']!=record_id
                        or receipt_body['kind']!=receipt[1] or receipt_body['available_by_ms']!=receipt[2]
                        or receipt_body['admission_id']!=receipt[5] or receipt_body['source_operation_id']!=receipt[6]
                        or receipt_body['available_lower_ms']!=receipt[7]
                        or receipt_body['clock_before'][0]!=receipt[7] or receipt_body['clock_after'][1]!=receipt[2]
                        or receipt_body['original_commit_ack_verified'] is not (receipt[1]=='original_commit_ack_v2')):
                    raise ValueError('actual typed settlement receipt differs')
                owner._clock_pair(tuple(receipt_body['clock_before']),tuple(receipt_body['clock_after']))
                kind,available=receipt[1:3];refs.append(receipt[4])
            cash=None if receipt is None else pack(-rational(body['signed_cost_exact']))
            result_rows.append(dict(record_id=record_id,event_body=body,pnl_exact=cash,cashflow_exact=deepcopy(cash),
                economic_time_ms=economic_time,receipt_kind=kind,qualified=receipt is not None,
                available_by_ms=available,source_record_refs=refs,
                legacy_event_record_id=legacy_id,economic_owner='native_cash_v2' if legacy_id is None else 'retained_legacy_reference'))
            if receipt is not None:
                allocations,reasons=_read_allocation_rows(actual,body,current['allocation_revision_highwater'],native_uid,
                    current['allocation_receipt_highwater'],current['uid_evidence_highwater'],current['uid_receipt_highwater'],as_of_ms)
                allocation_rows.extend(dict(row,cash_record_id=record_id) for row in allocations);pending.update(reasons)
        result=dict(schema=2,kind='native_settlement_cash_snapshot_v2',snapshot=current,rows=result_rows,
            allocation_rows=allocation_rows,next_record_id=last_examined,
            has_more=has_more,pending_reasons=sorted(pending))
        if not borrowed:actual.commit()
        return result
    except BaseException:
        if not borrowed and actual.in_transaction:actual.rollback()
        raise


def verified_legacy_schema_extensions_db(connection):
    """Read the exact separate Money owner of two legacy-table objects.

    Absence grants no schema qualification. A present extension requires the
    complete original Money schema, never a namespace or name-only exemption.
    This function performs no initialization, migration, repair or commit.
    """
    if type(connection) is not sqlite3.Connection or not connection.in_transaction:
        raise ValueError('actual active legacy-schema read transaction required')
    names=('idx_futrend_settlement_legacy_identity_v3','futrend_settlement_legacy_event_epoch_v3')
    def read():
        return tuple(tuple(row) for row in connection.execute(
            'SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name IN (?,?) ORDER BY name',names))
    before=read()
    if not before:return ()
    from trading.native_training_qualification import _origin
    checked=[]
    for name,function in (('_check_schema',_check_schema),('_schema',_schema),
            ('_base_schema',_base_schema),('_r6_schema',_r6_schema)):
        original,proof=_origin('core.funding_settlement_cash_sql_v2',name)
        if original is not function or not proof.matches(function):
            raise ValueError('actual complete Money schema owner required')
        checked.append((name,function,proof))
    _check_schema(connection)
    rows=read()
    expected=(('trigger','futrend_settlement_legacy_event_epoch_v3','futrend_position_cash_events_v1'),
              ('index','idx_futrend_settlement_legacy_identity_v3','futrend_position_cash_events_v1'))
    if rows!=before or tuple(row[:3] for row in rows)!=expected or any(type(row[3]) is not str for row in rows):
        raise ValueError('actual exact legacy Money extension inventory differs')
    for name,function,proof in checked:
        if vars(sys.modules[__name__]).get(name) is not function or not proof.matches(function):
            raise ValueError('actual complete Money schema owner changed')
    return rows
