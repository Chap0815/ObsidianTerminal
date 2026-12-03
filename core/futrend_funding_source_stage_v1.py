"""Original pre-plan funding lifecycle; source DATA, never money ACK.

Original worker frames own wire/UID observations. SQL owns immutable operations,
pages, progress and the common PrefixSequence/NativeID seals. No network call,
raw response, credential, frame or callback is persisted here.
"""
from copy import deepcopy
from decimal import Decimal, localcontext
import hashlib
import json
import re
import sqlite3
import sys
import threading
from types import FunctionType

MAX_PAGE_BYTES=8*1024*1024
MAX_INTEGER=2**63-1
BUILD_PAGE=128
PREFIX='futrend_funding_source_'
OP=PREFIX+'operations_v1'
PROGRESS=PREFIX+'progress_v1'
UID=PREFIX+'uids_v1'
PAGES=PREFIX+'pages_v1'
PAYMENTS=PREFIX+'payments_v1'
SUMMARY=PREFIX+'summaries_v1'
TABLES=(OP,PROGRESS,UID,PAGES,PAYMENTS,SUMMARY)

SOURCE_STAGE_SCHEMA=(
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_operations_v1 (
        operation_id INTEGER PRIMARY KEY AUTOINCREMENT,
        subject_sha256 TEXT NOT NULL CHECK(length(subject_sha256)=64),
        scope_sha256 TEXT NOT NULL CHECK(length(scope_sha256)=64),
        entry_id TEXT NOT NULL, position_id TEXT NOT NULL,
        header_json BLOB NOT NULL CHECK(typeof(header_json)='blob' AND length(header_json)<=16384),
        window_json BLOB NOT NULL CHECK(typeof(window_json)='blob' AND length(window_json)<=1024),
        preimage_json BLOB NOT NULL CHECK(typeof(preimage_json)='blob' AND length(preimage_json)<=262144),
        closed_anchor_id INTEGER REFERENCES futrend_closed_cash_anchors_v1(anchor_id),
        prefix_epoch INTEGER NOT NULL CHECK(typeof(prefix_epoch)='integer' AND prefix_epoch>=0),
        schema_cookie INTEGER NOT NULL CHECK(typeof(schema_cookie)='integer' AND schema_cookie>=0))""",
    """CREATE INDEX IF NOT EXISTS idx_futrend_funding_source_subject_v1
        ON futrend_funding_source_operations_v1(subject_sha256,operation_id)""",
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_progress_v1 (
        operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_operations_v1(operation_id),
        revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=1),
        previous_revision INTEGER, phase TEXT NOT NULL CHECK(phase IN ('page','recheck','build','complete')),
        state_json BLOB NOT NULL CHECK(typeof(state_json)='blob' AND length(state_json)<=131072),
        PRIMARY KEY(operation_id,revision),
        FOREIGN KEY(operation_id,previous_revision) REFERENCES futrend_funding_source_progress_v1(operation_id,revision),
        CHECK((revision=1 AND previous_revision IS NULL) OR previous_revision=revision-1))""",
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_uids_v1 (
        uid_record_id INTEGER PRIMARY KEY AUTOINCREMENT,
        operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_operations_v1(operation_id),
        role TEXT NOT NULL CHECK(role IN ('before','final')),
        native_uid_sha256 TEXT NOT NULL CHECK(length(native_uid_sha256)=64),
        credential_scope_sha256 TEXT NOT NULL CHECK(length(credential_scope_sha256)=64),
        evidence_json BLOB NOT NULL CHECK(typeof(evidence_json)='blob' AND length(evidence_json)<=16384),
        evidence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        UNIQUE(uid_record_id,operation_id))""",
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_pages_v1 (
        operation_id INTEGER NOT NULL REFERENCES futrend_funding_source_operations_v1(operation_id),
        purpose TEXT NOT NULL CHECK(purpose IN ('page','recheck')),
        page_num INTEGER NOT NULL CHECK(typeof(page_num)='integer' AND page_num>=1),
        uid_record_id INTEGER NOT NULL,
        evidence_json BLOB NOT NULL CHECK(typeof(evidence_json)='blob' AND length(evidence_json)<=8388608),
        evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64),
        evidence_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        row_count INTEGER NOT NULL CHECK(typeof(row_count)='integer' AND row_count BETWEEN 0 AND 50),
        PRIMARY KEY(operation_id,purpose,page_num),
        FOREIGN KEY(uid_record_id,operation_id) REFERENCES futrend_funding_source_uids_v1(uid_record_id,operation_id),
        CHECK(purpose='page' OR page_num=1))""",
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_payments_v1 (
        operation_id INTEGER NOT NULL, event_id TEXT NOT NULL,
        event_number INTEGER NOT NULL CHECK(typeof(event_number)='integer' AND event_number>=1),
        settle_time_ms INTEGER NOT NULL CHECK(typeof(settle_time_ms)='integer' AND settle_time_ms>=1),
        purpose TEXT NOT NULL DEFAULT 'page' CHECK(purpose='page'), page_num INTEGER NOT NULL,
        record_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        PRIMARY KEY(operation_id,event_id), UNIQUE(operation_id,event_number),
        FOREIGN KEY(operation_id,purpose,page_num) REFERENCES futrend_funding_source_pages_v1(operation_id,purpose,page_num))""",
    """CREATE INDEX IF NOT EXISTS idx_futrend_funding_source_order_v1
        ON futrend_funding_source_payments_v1(operation_id,settle_time_ms,length(event_id),event_id)""",
    """CREATE TABLE IF NOT EXISTS futrend_funding_source_summaries_v1 (
        operation_id INTEGER PRIMARY KEY REFERENCES futrend_funding_source_operations_v1(operation_id),
        revision INTEGER NOT NULL, native_root TEXT NOT NULL,
        native_count INTEGER NOT NULL CHECK(typeof(native_count)='integer' AND native_count>=0),
        page_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        uid_root TEXT NOT NULL REFERENCES futrend_replay_node_seals_v1(node_sha256),
        final_uid_id INTEGER NOT NULL,
        result_json BLOB NOT NULL CHECK(typeof(result_json)='blob' AND length(result_json)<=32768),
        facts_sha256 TEXT NOT NULL CHECK(length(facts_sha256)=64),
        FOREIGN KEY(operation_id,revision) REFERENCES futrend_funding_source_progress_v1(operation_id,revision),
        FOREIGN KEY(native_root) REFERENCES futrend_prefix_sequence_event_index_seals_v2(sequence_root),
        FOREIGN KEY(final_uid_id,operation_id) REFERENCES futrend_funding_source_uids_v1(uid_record_id,operation_id))""",
    """CREATE TRIGGER IF NOT EXISTS futrend_funding_source_progress_linear_v1
        BEFORE INSERT ON futrend_funding_source_progress_v1 WHEN
        NEW.revision!=COALESCE((SELECT MAX(revision)+1 FROM futrend_funding_source_progress_v1
            WHERE operation_id=NEW.operation_id),1)
        OR EXISTS(SELECT 1 FROM futrend_funding_source_summaries_v1 WHERE operation_id=NEW.operation_id)
        BEGIN SELECT RAISE(ABORT,'source progress requires its actual next revision'); END""",
    """CREATE TRIGGER IF NOT EXISTS futrend_funding_source_summary_closed_v1
        BEFORE INSERT ON futrend_funding_source_summaries_v1 WHEN NOT EXISTS (
            SELECT 1 FROM futrend_funding_source_progress_v1 p
            JOIN futrend_prefix_sequence_event_index_seals_v2 i ON i.sequence_root=NEW.native_root
            JOIN futrend_funding_source_uids_v1 u ON u.uid_record_id=NEW.final_uid_id
            WHERE p.operation_id=NEW.operation_id AND p.revision=NEW.revision AND p.phase='complete'
                AND i.event_count=NEW.native_count AND u.operation_id=NEW.operation_id AND u.role='final'
                AND NOT EXISTS(SELECT 1 FROM futrend_funding_source_progress_v1 later
                    WHERE later.operation_id=p.operation_id AND later.revision>p.revision))
        BEGIN SELECT RAISE(ABORT,'complete native source seals required'); END""",
)


NATIVE_ANCHOR_MEMBERSHIP='futrend_funding_source_native_anchors_v1'


def native_anchor_schema_statements_v1():
    """Schema23 administrative additive owner; never change the legacy anchor FK."""
    if NATIVE_ANCHOR_MEMBERSHIP!='futrend_funding_source_native_anchors_v1':
        raise ValueError('actual native funding source membership name differs')
    table=NATIVE_ANCHOR_MEMBERSHIP
    return (
        'CREATE TABLE '+table+""" (
            operation_id INTEGER PRIMARY KEY REFERENCES futrend_funding_source_operations_v1(operation_id),
            anchor_id INTEGER NOT NULL REFERENCES futrend_native_terminal_anchors_v1(anchor_id),
            anchor_payload_sha256 TEXT NOT NULL CHECK(typeof(anchor_payload_sha256)='text' AND length(anchor_payload_sha256)=64))""",
        'CREATE TRIGGER '+table+'_actual BEFORE INSERT ON '+table+"""
            WHEN NOT EXISTS(SELECT 1 FROM futrend_funding_source_operations_v1 o
                JOIN futrend_native_terminal_anchors_v1 a ON a.anchor_id=NEW.anchor_id
                WHERE o.operation_id=NEW.operation_id AND o.closed_anchor_id IS NULL
                    AND o.scope_sha256=a.scope_sha256 AND o.entry_id=a.entry_id AND o.position_id=a.position_id
                    AND a.anchor_payload_sha256=NEW.anchor_payload_sha256)
            BEGIN SELECT RAISE(ABORT,'actual native source operation anchor required'); END""",
        'CREATE TRIGGER '+table+'_no_update BEFORE UPDATE ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable native source membership'); END",
        'CREATE TRIGGER '+table+'_no_delete BEFORE DELETE ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable native source membership'); END",
        'CREATE TRIGGER '+table+'_no_replace BEFORE INSERT ON '+table+' WHEN EXISTS(SELECT 1 FROM '+table+
            " WHERE operation_id=NEW.operation_id) BEGIN SELECT RAISE(ABORT,'native source membership replacement prohibited'); END")


def _native_subject_kind_data(snapshot):
    pair=(snapshot.get('schema'),snapshot.get('kind'))
    if pair==(3,'original_futrend_terminal_cash_sql_snapshot_v3'):return 'terminal_claim_v1'
    if pair==(4,'actual_futrend_native_closed_cash_source_snapshot_v1'):return 'native_terminal_anchor_v1'
    return None


def _assert_native_source_membership_db(connection,operation_id,anchor):
    row=connection.execute('SELECT n.anchor_id,n.anchor_payload_sha256,o.closed_anchor_id '
        'FROM main.'+NATIVE_ANCHOR_MEMBERSHIP+' n JOIN main.'+OP+' o ON o.operation_id=n.operation_id '
        'WHERE n.operation_id=?',(operation_id,)).fetchone()
    if row is None or tuple(row)!=(anchor[0],anchor[5],None):
        raise ValueError('actual immutable native operation/anchor membership differs')


def _canonical(value,limit=MAX_PAGE_BYTES):
    from trading.futrend_cash_batch_plan import canonical
    return canonical(value,limit)


def _hash(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _integer(value,minimum=0):
    if type(value) is not int or not minimum<=value<=MAX_INTEGER:
        raise ValueError('bounded actual source-stage integer required')
    return value


def _sha(value):
    if type(value) is not str or re.fullmatch('[0-9a-f]{64}',value) is None:
        raise ValueError('actual source-stage digest required')
    return value


def _shape(value,fields):
    if type(value) is not dict or set(value)!=set(fields):
        raise ValueError('closed original source-stage shape required')


def _plain(value):
    """Preserve SQLite types without hashing/parsing inside the final CAS."""
    if type(value) is dict:return tuple((key,_plain(value[key])) for key in sorted(value))
    if type(value) in (list,tuple):return tuple(_plain(item) for item in value)
    if type(value) not in (type(None),str,bytes,int,float,bool):raise ValueError('plain actual SQL value required')
    return type(value).__name__,value


def _schema_statements():
    statements=list(SOURCE_STAGE_SCHEMA)
    keys={OP:'operation_id',PROGRESS:'operation_id,revision',UID:'uid_record_id',
        PAGES:'operation_id,purpose,page_num',PAYMENTS:'operation_id,event_id',SUMMARY:'operation_id'}
    for table in TABLES:
        for action in ('UPDATE','DELETE'):
            statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_'+action.lower()+' BEFORE '+action+
                ' ON '+table+" BEGIN SELECT RAISE(ABORT,'immutable original source evidence'); END")
        predicate=' AND '.join('old.'+key+'=NEW.'+key for key in keys[table].split(','))
        if table==PAYMENTS:
            predicate='('+predicate+') OR (old.operation_id=NEW.operation_id AND old.event_number=NEW.event_number)'
        statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_replace BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+table+' old WHERE '+predicate+
            ") BEGIN SELECT RAISE(ABORT,'immutable original source key'); END")
    for table in (UID,PAGES,PAYMENTS):
        statements.append('CREATE TRIGGER IF NOT EXISTS '+table+'_no_append_after_summary BEFORE INSERT ON '+table+
            ' WHEN EXISTS(SELECT 1 FROM '+SUMMARY+' WHERE operation_id=NEW.operation_id)'+
            " BEGIN SELECT RAISE(ABORT,'completed source inventory is sealed'); END")
    statements.extend((
        'CREATE TRIGGER IF NOT EXISTS '+PAGES+'_cursor BEFORE INSERT ON '+PAGES+
        ' WHEN NOT EXISTS(SELECT 1 FROM '+PROGRESS+' p WHERE p.operation_id=NEW.operation_id '
        'AND p.revision=(SELECT MAX(revision) FROM '+PROGRESS+' WHERE operation_id=NEW.operation_id) '
        "AND p.phase=NEW.purpose AND json_extract(CAST(p.state_json AS TEXT),'$.next_page')=NEW.page_num) "
        "BEGIN SELECT RAISE(ABORT,'original current page cursor required'); END",
        'CREATE TRIGGER IF NOT EXISTS '+UID+'_phase BEFORE INSERT ON '+UID+
        ' WHEN EXISTS(SELECT 1 FROM '+UID+" WHERE operation_id=NEW.operation_id AND role='final') "
        'OR NOT EXISTS(SELECT 1 FROM '+PROGRESS+' p WHERE p.operation_id=NEW.operation_id '
        'AND p.revision=(SELECT MAX(revision) FROM '+PROGRESS+' WHERE operation_id=NEW.operation_id) '
        "AND ((NEW.role='before' AND p.phase IN ('page','recheck')) OR (NEW.role='final' AND p.phase='build'))) "
        "BEGIN SELECT RAISE(ABORT,'original UID phase required'); END",
        'CREATE TRIGGER IF NOT EXISTS '+PAYMENTS+'_cursor BEFORE INSERT ON '+PAYMENTS+
        ' WHEN NEW.event_number!=COALESCE((SELECT MAX(event_number)+1 FROM '+PAYMENTS+
        ' WHERE operation_id=NEW.operation_id),1) OR NOT EXISTS(SELECT 1 FROM '+PROGRESS+
        " p WHERE p.operation_id=NEW.operation_id AND p.phase='page' "
        'AND p.revision=(SELECT MAX(revision) FROM '+PROGRESS+' WHERE operation_id=NEW.operation_id) '
        "AND json_extract(CAST(p.state_json AS TEXT),'$.next_page')=NEW.page_num) "
        "BEGIN SELECT RAISE(ABORT,'original payment inventory cursor required'); END",
        'CREATE TRIGGER IF NOT EXISTS '+PROGRESS+'_phase BEFORE INSERT ON '+PROGRESS+
        ' WHEN NEW.revision>1 AND NOT EXISTS(SELECT 1 FROM '+PROGRESS+
        ' p WHERE p.operation_id=NEW.operation_id AND p.revision=NEW.previous_revision '
        "AND (p.phase=NEW.phase OR (p.phase='page' AND NEW.phase='recheck') "
        "OR (p.phase='recheck' AND NEW.phase='build') OR (p.phase='build' AND NEW.phase='complete'))) "
        "BEGIN SELECT RAISE(ABORT,'original source phase progression required'); END",
        'CREATE TRIGGER IF NOT EXISTS '+SUMMARY+'_inventory BEFORE INSERT ON '+SUMMARY+
        ' WHEN NEW.native_count!=(SELECT COUNT(*) FROM '+PAYMENTS+' WHERE operation_id=NEW.operation_id) '
        'OR NOT EXISTS(SELECT 1 FROM '+PAGES+" WHERE operation_id=NEW.operation_id AND purpose='recheck' AND page_num=1) "
        "BEGIN SELECT RAISE(ABORT,'complete original source inventory required'); END"))
    return tuple(statements)


def _schema_sql(sql):
    return re.sub(r'\s+',' ',sql.strip().rstrip(';')).replace(' IF NOT EXISTS ',' ')


def initialize_funding_source_stage_schema_db(connection):
    if type(connection) is not sqlite3.Connection or not connection.in_transaction:
        raise ValueError('actual source schema migration transaction required')
    for statement in _schema_statements():connection.execute(statement)
    _check_schema(connection)


def _check_schema(connection):
    for statement in _schema_statements():
        match=re.match(r'CREATE (TABLE|INDEX|TRIGGER) IF NOT EXISTS (\w+)',statement)
        if match is None:raise ValueError('closed source schema statement required')
        row=connection.execute('SELECT type,sql FROM sqlite_master WHERE name=?',(match[2],)).fetchone()
        if row is None or row[0]!=match[1].lower() or _schema_sql(row[1])!=_schema_sql(statement):
            raise ValueError('actual original source schema differs')


def _check_money_table_identities():
    from core import funding_settlement_cash_sql_v2 as money
    expected={'CASH':'futrend_native_settlement_cash_v2',
        'ADMISSION':'futrend_settlement_wire_admissions_v2',
        'RECEIPT':'futrend_settlement_cash_receipts_v2',
        'UID_RECEIPT':'futrend_settlement_uid_read_receipts_v2',
        'COVERAGE':'futrend_settlement_payment_coverage_v3',
        'ALIAS_INDEX':'futrend_settlement_source_alias_index_v3',
        'LEGACY_EPOCH':'futrend_settlement_legacy_epoch_v3'}
    if any(type(vars(money).get(key)) is not str or vars(money)[key]!=value
            for key,value in expected.items()):
        raise ValueError('original settlement table identities differ')
    if type(money.MAX_BATCH) is not int or money.MAX_BATCH!=128:
        raise ValueError('original bounded settlement page differs')


def _bind_owners(*,native=False):
    from trading import allocation_domain_equivalence_v1 as domain
    from trading import allocation_replay_basis_v1 as replay
    from trading import futrend_cash_allocation_plan_v3 as plan
    from trading.native_training_qualification import _origin
    from core import futrend_allocation_dag_sql_v1 as dag
    from core import funding_settlement_cash_sql_v2 as money
    _check_money_table_identities()
    modules=(domain,plan,replay,replay._codec(),sys.modules[__name__],money)
    if native:
        from core import futrend_native_terminal_v1 as terminal
        modules+=(terminal,)
    direct=tuple(domain._direct_owner_witness(module) for module in modules)
    paths=((__name__,'_rollback_stage_read_db'),('core.database','get_connection'),
        ('core.database','_retire_failed_native_publication_connection_db'),
        ('core.database','_close_failed_connection_init'),
        ('core.database','_select_futrend_owned_claim_rows_db'),
        ('core.database','_validate_futrend_actual_cash_claim_raw_db'),
        ('core.database','_strict_claim_extra_object'),
        ('bot_utils.trade_state','TradeState.get'),
        ('core.database','_validate_futrend_closed_cash_anchor_payload_db'),
        ('core.futrend_allocation_prefix_epoch_v1','_read_actual_prefix_epoch_db'),
        ('core.futrend_allocation_sql_v3','_bind_actual_allocation_state_guard'),
        ('core.futrend_allocation_dag_sql_v1','_prepare_replay_node_page'),
        ('core.futrend_allocation_dag_sql_v1','_stage_replay_node_page_db'),
        ('core.futrend_allocation_dag_sql_v1','_ActualPrefixSequenceNodeLookup.__init__'),
        ('core.futrend_allocation_dag_sql_v1','_ActualPrefixSequenceNodeLookup.__call__'),
        ('trading.futrend_cash_worker','require_current_worker_request'),
        ('core.funding_settlement_cash_sql_v2','retain_actual_source_settlements_db'),
        ('core.funding_settlement_cash_sql_v2','_source_settlement_rows_db'),
        ('core.funding_settlement_cash_sql_v2','_coverage_cursor'),
        ('core.funding_settlement_cash_sql_v2','_source_receipt'),
        ('core.funding_settlement_cash_sql_v2','_append_coverage'),
        ('core.funding_settlement_cash_sql_v2','_legacy'),
        ('core.funding_settlement_cash_sql_v2','_legacy_epoch'),
        ('core.funding_settlement_cash_sql_v2','_read_legacy_snapshot'),
        ('core.funding_settlement_cash_sql_v2','_base_schema'),
        ('core.funding_settlement_cash_sql_v2','_r6_schema'),
        ('core.funding_settlement_cash_sql_v2','_check_schema'),
        ('core.funding_settlement_cash_sql_v2','_schema'),
        ('core.funding_settlement_cash_sql_v2','_retain_actual_uid_read_receipt'),
        ('trading.futrend_cash_sources','_validated_cash_source_subject'))
    if native:
        paths+=((__name__,'native_anchor_schema_statements_v1'),(__name__,'_native_subject_kind_data'),
            (__name__,'_assert_native_source_membership_db'),
            ('core.futrend_native_terminal_v1','validate_native_terminal_anchor_data'),
            ('core.futrend_native_terminal_v1','schema_statements_v1'),
            ('core.futrend_cash_publication_sql_v1','verify_schema23'))
    functions=tuple((module,name,*_origin(module,name)) for module,name in paths)
    return direct,functions,dag


def _check_owners(owners,*,fresh=False):
    direct,functions,dag=owners
    _check_money_table_identities()
    from trading import allocation_domain_equivalence_v1 as domain
    domain._check_direct_owners(direct,fresh=fresh)
    for module,path,fn,held in functions:
        actual=sys.modules[module]
        for part in path.split('.'):actual=getattr(actual,part)
        if actual is not fn or not held.matches(fn):
            raise ValueError('actual source dependency changed')


def _collector(host,snapshot,binding):
    from trading import futrend_cash_sources as source
    from trading import futrend_cash_allocation_plan_v3 as plan
    fn=vars(source).get('collect_futrend_cash_sources')
    _,_,compiled,digest=plan._read_compiled_owner(source)
    definitions=compiled.get('collect_futrend_cash_sources',())
    frame=sys._getframe(2)
    if (type(fn) is not FunctionType or fn.__globals__ is not vars(source)
            or len(definitions)!=1 or not plan._code_matches_fresh_compile(fn.__code__,definitions[0])
            or frame.f_code is not fn.__code__ or frame.f_globals is not vars(source)
            or frame.f_locals.get('host') is not host or frame.f_locals.get('snapshot') is not snapshot
            or frame.f_locals.get('binding') is not binding or frame.f_locals.get('native_stream') is not True):
        raise ValueError('original streaming collector frame required')
    return frame,fn,digest


class _ActualSourceStage:
    __slots__=('host','snapshot','binding','scope','identity','window','header','operation_id',
        'thread_id','collector_frame','source_function','source_code','source_sha256','closed',
        'owners','preimage','preimage_raw','subject','state_guard','state_generation','connection',
        'progress','progress_raw','revision','phase','uid_record_id','uid_witness','scope_sha256','state',
        'state_row','snapshot_local_sha256')

    def __init__(self,values):
        caller=sys._getframe(1)
        if (caller.f_code not in (start_or_resume_actual_source_stage_db.__code__,
                validate_current_actual_funding_sequence_db.__code__) or caller.f_globals is not globals()):
            raise ValueError('original source-stage constructor required')
        for key in self.__slots__:object.__setattr__(self,key,values[key])

    def __setattr__(self,name,value):
        raise TypeError('source-stage handles are immutable outside their owner')

    def __reduce_ex__(self,protocol):
        raise TypeError('source-stage handles cannot be serialized')


def _require_stage(stage):
    from trading.futrend_cash_worker import require_current_worker_request
    if (type(stage) is not _ActualSourceStage or stage.closed or stage.thread_id!=threading.get_ident()
            or stage.source_function.__code__ is not stage.source_code):
        raise ValueError('live original source-stage required')
    caller=sys._getframe(2)
    if (caller is not stage.collector_frame or caller.f_code is not stage.source_code
            or caller.f_locals.get('native_stage') is not stage
            or caller.f_locals.get('host') is not stage.host or caller.f_locals.get('binding') is not stage.binding):
        raise ValueError('original streaming caller identity changed')
    _check_owners(stage.owners)
    require_current_worker_request(stage.host,stage.binding)
    from trading import futrend_cash_sources as source
    from trading import futrend_cash_allocation_plan_v3 as plan
    _,_,definitions,digest=plan._read_compiled_owner(source)
    fresh=definitions.get('collect_futrend_cash_sources',())
    if (digest!=stage.source_sha256 or vars(source).get('collect_futrend_cash_sources') is not stage.source_function
            or len(fresh)!=1 or not plan._code_matches_fresh_compile(stage.source_code,fresh[0])
            or stage.snapshot_local_sha256!=_hash(stage.snapshot)):
        raise ValueError('actual collector/snapshot changed during stage lifetime')


def _raw_subject(connection,scope,identity,anchor_id,scope_sha256,*,subject_kind=None):
    from core import database as db
    from core.futrend_allocation_prefix_epoch_v1 import _read_actual_prefix_epoch_db
    symbol=identity['symbol'].split('/')[0]
    raw=db._select_futrend_owned_claim_rows_db(connection,symbol=symbol)
    anchor=None
    if anchor_id is not None:
        if subject_kind=='native_terminal_anchor_v1':
            row=connection.execute('SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,'
                "anchor_payload_sha256,CASE WHEN typeof(anchor_body)='blob' AND length(anchor_body)<=32768 "
                'THEN anchor_body ELSE NULL END FROM main.futrend_native_terminal_anchors_v1 WHERE anchor_id=?',
                (anchor_id,)).fetchone()
        else:
            row=connection.execute('SELECT anchor_id,scope_sha256,entry_id,position_id,symbol,'
                'anchor_payload_sha256,CASE WHEN length(CAST(anchor_payload_json AS BLOB))<=32768 '
                'THEN anchor_payload_json ELSE NULL END FROM main.futrend_closed_cash_anchors_v1 WHERE anchor_id=?',
                (anchor_id,)).fetchone()
        if row is None or row[6] is None:raise ValueError('actual closed anchor missing')
        anchor=list(row)
    epoch=_read_actual_prefix_epoch_db(connection,identity['entry_id'],scope_sha256,
        scope['venue'],identity['position_id'])
    result=dict(claim_raw=raw,anchor_raw=anchor,prefix_epoch=epoch,
        schema_cookie=connection.execute('PRAGMA main.schema_version').fetchone()[0])
    if subject_kind is not None:
        if subject_kind not in ('terminal_claim_v1','native_terminal_anchor_v1'):
            raise ValueError('unsupported actual native source subject')
        result['subject_kind']=subject_kind
        result['temporary_schema_cookie']=connection.execute('PRAGMA temp.schema_version').fetchone()[0]
    return result



def _rollback_stage_read_db(connection,primary):
    """Preserve a failed original standalone read; use the common retired owner."""
    from core import database as db
    try:
        if connection.in_transaction:connection.rollback()
    except BaseException as cleanup:
        try:BaseException.add_note(primary,'Source-stage read rollback: '+type(cleanup).__name__)
        except BaseException:pass
        try:
            if db._retire_failed_native_publication_connection_db(connection,primary) is not True:
                try:BaseException.add_note(primary,'Source-stage read cleanup remains unconfirmed')
                except BaseException:pass
        except BaseException as retirement:
            try:BaseException.add_note(primary,'Source-stage read retirement: '+type(retirement).__name__)
            except BaseException:pass

def _capture_subject(connection,scope,identity,anchor_id,*,subject_kind=None):
    if type(connection) is not sqlite3.Connection or connection.in_transaction:
        raise ValueError('standalone original source connection required')
    scope_sha256=_hash(scope)
    try:
        connection.execute('BEGIN')
        if connection.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
            raise ValueError('native SQL foreign keys required')
        _check_schema(connection)
        if subject_kind is not None:
            from core.futrend_cash_publication_sql_v1 import verify_schema23
            if verify_schema23(connection) is not True:raise ValueError('actual native stage schema required')
        raw=_raw_subject(connection,scope,identity,anchor_id,scope_sha256,subject_kind=subject_kind)
        connection.commit()
        return raw
    except BaseException as primary:
        _rollback_stage_read_db(connection,primary)
        raise


def _validate_subject(raw,snapshot,scope,identity):
    from core import database as db
    if snapshot.get('schema')==2 or _native_subject_kind_data(snapshot) is not None:
        for field in ('prefix_epoch','schema_cookie'):
            if type(snapshot.get(field)) is not int or snapshot[field]!=raw[field]:
                raise ValueError('actual OPEN sequence snapshot SQL fence differs')
    if snapshot['kind'] in ('actual_futrend_closed_cash_source_snapshot_v1','actual_futrend_native_closed_cash_source_snapshot_v1'):
        anchor=raw['anchor_raw']
        body=json.loads(anchor[6])
        if _native_subject_kind_data(snapshot)=='native_terminal_anchor_v1':
            from core.futrend_native_terminal_v1 import validate_native_terminal_anchor_data
            validate_native_terminal_anchor_data(body)
            if raw.get('subject_kind')!='native_terminal_anchor_v1':raise ValueError('actual native anchor subject type differs')
        else:db._validate_futrend_closed_cash_anchor_payload_db(body)
        expected=dict(snapshot['anchor']);expected.pop('anchor_id',None)
        if (anchor[0]!=snapshot['anchor']['anchor_id'] or anchor[1]!=_hash(scope)
                or anchor[2]!=identity['entry_id'] or anchor[3]!=identity['position_id']
                or anchor[5]!=body['anchor_payload_sha256'] or _canonical(body)!=_canonical(expected)):
            raise ValueError('actual immutable closed anchor differs')
    else:
        if len(raw['claim_raw'])!=1:raise ValueError('unique actual OPEN claim required')
        actual=db._validate_futrend_actual_cash_claim_raw_db(deepcopy(raw['claim_raw'][0]),runtime_scope=scope,
            symbol=identity['symbol'].split('/')[0],expected_row=snapshot['row'],
            expected_claim_extra=snapshot['claim']['extra_json'])
        if (_hash(snapshot['claim'])!=snapshot['claim_sha256']
                or _canonical(_claim_subject_data(actual['claim']))!=_canonical(_claim_subject_data(snapshot['claim']))
                or _canonical(actual['carrier'])!=_canonical(snapshot['carrier'])):
            raise ValueError('actual source Claim/Carrier preimage differs')


class _ClaimTransaction:
    __slots__=('stage','write','guard','reservation','connection','cleanup_sources','cleanup_confirmed')

    def __init__(self,stage,write=True):
        self.stage,self.write,self.guard,self.reservation,self.connection=stage,write,None,None,None
        self.cleanup_sources=();self.cleanup_confirmed=True

    def __enter__(self):
        stage=self.stage
        _check_owners(stage.owners)
        self.cleanup_sources=tuple((name,fn,fn.__code__,fn.__globals__) for module,name,fn,proof in stage.owners[1]
            if module=='core.database' and name in ('_retire_failed_native_publication_connection_db','_close_failed_connection_init'))
        if (len(self.cleanup_sources)!=2 or any(fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                for name,fn,code,namespace in self.cleanup_sources)):
            raise ValueError('actual source-stage connection cleanup owners differ')
        from bot_utils.trade_state import TradeState
        if stage.host.state is not stage.state or type(stage.state) is not TradeState:
            raise ValueError('actual original State receiver changed')
        self.connection=stage.connection
        if self.connection.in_transaction:raise ValueError('source-stage refuses a borrowed transaction')
        try:
            if stage.state_guard is not None:
                from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard
                if _bind_actual_allocation_state_guard()[2] is not stage.state_guard:
                    raise ValueError('actual original State guard changed')
                self.guard=stage.state_guard(stage.host.state,stage.identity['symbol'].split('/')[0],expected_row=stage.state_row)
                self.reservation=next(self.guard)
                if self.reservation[2]!=stage.state_generation:raise ValueError('actual source State generation changed')
            self.connection.execute('BEGIN IMMEDIATE' if self.write else 'BEGIN')
            self._cas()
            return self.connection
        except BaseException as primary:
            for error in self._cleanup():
                try:BaseException.add_note(primary,'Source-stage entry cleanup: '+type(error).__name__)
                except BaseException:pass
            raise

    def _cleanup(self):
        from core import database as db
        failures=[];rollback_failed=False
        try:
            if self.connection is not None and self.connection.in_transaction:self.connection.rollback()
        except BaseException as error:
            failures.append(error);rollback_failed=True
        try:
            if self.guard is not None:self.guard.close()
        except BaseException as error:
            failures.append(error);self.cleanup_confirmed=False
        finally:self.guard=None
        if rollback_failed:
            try:
                if any(getattr(db,name,None) is not fn or fn.__code__ is not code or fn.__globals__ is not namespace
                        or fn.__defaults__ is not None or fn.__kwdefaults__ is not None or fn.__closure__ is not None
                        for name,fn,code,namespace in self.cleanup_sources):
                    raise ValueError('actual source-stage cleanup identity changed')
                retire=next(fn for name,fn,code,namespace in self.cleanup_sources
                    if name=='_retire_failed_native_publication_connection_db')
                if retire(self.connection,failures[0]) is not True:self.cleanup_confirmed=False
            except BaseException as error:
                failures.append(error);self.cleanup_confirmed=False
        if getattr(db._retired_conn_local,'conn',None) is not None:self.cleanup_confirmed=False
        return failures

    def _cas(self):
        stage=self.stage
        raw=_raw_subject(self.connection,stage.scope,stage.identity,
            None if stage.preimage['anchor_raw'] is None else stage.preimage['anchor_raw'][0],stage.scope_sha256,
            subject_kind=stage.preimage.get('subject_kind'))
        if _plain(raw)!=_plain(stage.preimage_raw):
            raise ValueError('actual source Claim/Anchor/Prefix preimage changed')
        if stage.preimage.get('subject_kind')=='native_terminal_anchor_v1' and stage.operation_id is not None:
            _assert_native_source_membership_db(self.connection,stage.operation_id,stage.preimage['anchor_raw'])
        if self.reservation is not None:
            symbol=stage.identity['symbol'].split('/')[0]
            state=stage.host.state
            if (state._allocation_write_owners.get(symbol) is not self.reservation[0]
                    or state._allocation_io_generation.get(symbol,0)!=stage.state_generation
                    or symbol in state._allocation_invalidations
                    or state._trades.get(symbol) is not self.reservation[1]
                    or _plain(_state_subject_data(self.reservation[1]))!=_plain(_state_subject_data(stage.state_row))):
                raise ValueError('actual source State reservation lost')
        if self.connection.execute('PRAGMA foreign_keys').fetchone()[0]!=1:
            raise ValueError('native source foreign keys changed')

    def __exit__(self,kind,error,traceback):
        primary=error
        if primary is None:
            try:self._cas();self.connection.commit()
            except BaseException as failure:primary=failure
        failures=self._cleanup()
        if primary is None and failures:primary=failures[0]
        if primary is not None:
            for failure in failures:
                if failure is not primary:
                    try:BaseException.add_note(primary,'Source-stage cleanup: '+type(failure).__name__)
                    except BaseException:pass
        if self.cleanup_confirmed:
            try:
                _check_owners(self.stage.owners)
                if self.stage.state_guard is not None:
                    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard
                    if _bind_actual_allocation_state_guard()[2] is not self.stage.state_guard:
                        raise ValueError('actual original State guard changed after CAS')
            except BaseException as failure:
                if primary is None:primary=failure
                else:
                    try:BaseException.add_note(primary,'Source-stage owner POST: '+type(failure).__name__)
                    except BaseException:pass
        else:
            failure=RuntimeError('Source-stage cleanup unconfirmed; source POST skipped')
            if primary is None:primary=failure
            else:
                try:BaseException.add_note(primary,str(failure))
                except BaseException:pass
        if primary is not None and primary is not error:raise primary
        return False


def _state_subject_data(row):
    # Same two exclusions as the original State guard; no aliases are added.
    return {key:value for key,value in row.items() if key not in ('highest','last_price')}


def _claim_subject_data(claim):
    result=deepcopy(claim)
    if type(result.get('extra_json')) is not dict:
        raise ValueError('validated actual claim projection required')
    result['extra_json']=_state_subject_data(result['extra_json'])
    return result


def source_snapshot_subject_sha256_data(snapshot):
    """Quote-independent query subject DATA, never a replacement Claim hash."""
    result=deepcopy(snapshot)
    if result.get('kind') in ('original_futrend_cash_sql_snapshot_v1','original_futrend_cash_sql_snapshot_v2','original_futrend_terminal_cash_sql_snapshot_v3'):
        if _hash(result['claim'])!=result['claim_sha256']:
            raise ValueError('original full snapshot Claim hash differs')
        result['row']=_state_subject_data(result['row'])
        result['claim']=_claim_subject_data(result['claim'])
        del result['claim_sha256']
        result['quote_independent_claim_sha256']=_hash(result['claim'])
    return _hash(result)


def _raw_subject_data(raw):
    # Keep all SQLite scalar types. Only the two validated JSON quote marks
    # are projected out; full untouched SQL bytes remain the same-turn CAS.
    from core.database import _strict_claim_extra_object
    result=deepcopy(raw)
    for row in result['claim_raw']:
        if type(row.get('extra_json')) is not str:
            raise ValueError('actual bounded SQLite JSON text required')
        extra=_strict_claim_extra_object(row['extra_json'])
        if type(extra) is not dict:
            raise ValueError('original strict claim metadata required')
        row['extra_json']={'kind':'quote_independent_sql_text_v1','value':_state_subject_data(extra)}
    if result.get('subject_kind')=='native_terminal_anchor_v1':
        blob=result['anchor_raw'][6]
        if type(blob) is not bytes:raise ValueError('actual native anchor SQL BLOB required')
        result['anchor_raw'][6]={'kind':'original_native_anchor_sql_blob_utf8_v1','value':blob.decode('utf-8')}
    return result


def _actual_state_row(host,snapshot,scope,identity,raw):
    from bot_utils.trade_state import TradeState,_CLAIM_EXTRA_FIELDS
    from core import database as db
    from trading.native_training_qualification import _origin
    if snapshot['kind'] in ('actual_futrend_closed_cash_source_snapshot_v1','actual_futrend_native_closed_cash_source_snapshot_v1'):return None
    if type(host.state) is not TradeState or len(raw['claim_raw'])!=1:
        raise ValueError('actual unique OPEN State and Claim required')
    getter,binding=_origin('bot_utils.trade_state','TradeState.get')
    if TradeState.__dict__.get('get') is not getter:
        raise ValueError('original State reader required')
    row=getter(host.state,identity['symbol'].split('/')[0])
    if type(row) is not dict:raise ValueError('actual State position missing')
    _canonical(row,131072)
    actual=db._validate_futrend_actual_cash_claim_raw_db(deepcopy(raw['claim_raw'][0]),
        runtime_scope=scope,symbol=identity['symbol'].split('/')[0],expected_row=row,
        expected_claim_extra={key:deepcopy(row[key]) for key in _CLAIM_EXTRA_FIELDS if key in row})
    if (_canonical(_claim_subject_data(actual['claim']))!=_canonical(_claim_subject_data(snapshot['claim']))
            or _canonical(actual['carrier'])!=_canonical(snapshot['carrier']) or not binding.matches(getter)):
        raise ValueError('actual State and immutable query subject differ')
    return row


def _operation_metadata(connection,subject):
    if connection.in_transaction:raise ValueError('idle operation reader required')
    try:
        connection.execute('BEGIN')
        row=connection.execute('SELECT operation_id,window_json,header_json,preimage_json FROM '+OP+
            ' WHERE subject_sha256=? ORDER BY operation_id DESC LIMIT 1',(subject,)).fetchone()
        row=None if row is None else tuple(row)
        progress=None if row is None else tuple(_progress_row(connection,row[0]))
        connection.commit()
        return row,progress
    except BaseException as primary:
        _rollback_stage_read_db(connection,primary)
        raise


def _initial_progress():
    return dict(next_page=1,total_count=None,total_pages=None,received=0,response_bytes=0,requests=0,
        page_frontier=[],page_count=0,uid_frontier=[],uid_count=0,native_frontier=[],built=0,
        build_cursor=None,uid_sha256=None,first_page=None,recheck=None,final_uid_id=None,
        native_root=None,indexed=0,index_cursor=None)


def _progress_row(connection,operation_id):
    row=connection.execute('SELECT revision,phase,state_json FROM '+PROGRESS+
        ' WHERE operation_id=? ORDER BY revision DESC LIMIT 1',(operation_id,)).fetchone()
    if row is None or type(row[2]) is not bytes:raise ValueError('actual source progress missing')
    return row


def _progress_cas(connection,stage):
    if _plain(_progress_row(connection,stage.operation_id))!=_plain((stage.revision,stage.phase,stage.progress_raw)):
        raise ValueError('actual source cursor advanced elsewhere')


def _save_progress(connection,stage,state,phase,raw):
    _progress_cas(connection,stage)
    connection.execute('INSERT INTO '+PROGRESS+'(operation_id,revision,previous_revision,phase,state_json) '
        'VALUES(?,?,?,?,?)',(stage.operation_id,stage.revision+1,stage.revision,phase,raw))


def _accept_progress(stage,state,phase,raw):
    object.__setattr__(stage,'progress',state);object.__setattr__(stage,'phase',phase)
    object.__setattr__(stage,'progress_raw',raw);object.__setattr__(stage,'revision',stage.revision+1)


def start_or_resume_actual_source_stage_db(host,*,snapshot,binding,scope,identity,window):
    from core import database as db
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard
    from trading.futrend_cash_sources import _validated_cash_source_subject
    from trading.futrend_cash_worker import require_current_worker_request
    frame,fn,source_sha=_collector(host,snapshot,binding)
    subject_kind=_native_subject_kind_data(snapshot)
    owners=_bind_owners(native=subject_kind is not None);require_current_worker_request(host,binding)
    actual_scope,actual_identity,*_rest=_validated_cash_source_subject(host,snapshot)
    # The source's own validated subject and header must be the active locals.
    if frame.f_locals.get('scope') is not scope or frame.f_locals.get('identity') is not identity:
        raise ValueError('actual collector subject identity required')
    if _canonical(actual_scope)!=_canonical(scope) or _canonical(actual_identity)!=_canonical(identity):
        raise ValueError('actual original validated subject differs')
    header=deepcopy(frame.f_locals.get('native_header'))
    _shape(window,('since_ms','until_ms','page_size'))
    if (_integer(window['since_ms'],1)>_integer(window['until_ms'],1) or window['page_size']!=50):
        raise ValueError('original bounded funding window required')
    connection=db.get_connection()
    anchor_id=snapshot['anchor']['anchor_id'] if snapshot['kind'] in ('actual_futrend_closed_cash_source_snapshot_v1','actual_futrend_native_closed_cash_source_snapshot_v1') else None
    raw=_capture_subject(connection,scope,identity,anchor_id,subject_kind=subject_kind)
    _validate_subject(raw,snapshot,scope,identity)
    state_row=_actual_state_row(host,snapshot,scope,identity,raw)
    guard=None;generation=None
    if anchor_id is None:
        guard=_bind_actual_allocation_state_guard()[2]
        probe=guard(host.state,identity['symbol'].split('/')[0],expected_row=state_row)
        try:generation=next(probe)[2]
        finally:probe.close()
    # Local IO counters protect this turn, not persistent physical identity.
    # Carrier revisions, identity, full nonquote Claim and prefix/schema fences
    # remain inside the durable subject, including across process restart.
    preimage=dict(_raw_subject_data(raw),schema=3 if subject_kind is not None else 2,
        kind='original_native_funding_query_subject_v3' if subject_kind is not None else 'original_funding_query_subject_v2',
        snapshot_subject_sha256=source_snapshot_subject_sha256_data(snapshot),identity=deepcopy(identity))
    subject=_hash(dict(scope=scope,identity=identity,preimage=preimage,
        since_ms=window['since_ms'],page_size=window['page_size'],header=header))
    values=dict(host=host,snapshot=snapshot,binding=binding,scope=deepcopy(scope),identity=deepcopy(identity),
        window=deepcopy(window),header=header,operation_id=None,thread_id=threading.get_ident(),
        collector_frame=frame,source_function=fn,source_code=fn.__code__,source_sha256=source_sha,closed=False,
        owners=owners,preimage=preimage,preimage_raw=raw,subject=subject,state_guard=guard,state_generation=generation,
        connection=connection,progress=None,progress_raw=None,revision=0,phase=None,uid_record_id=None,uid_witness=None,
        scope_sha256=_hash(scope),state=host.state,state_row=state_row,snapshot_local_sha256=_hash(snapshot))
    stage=_ActualSourceStage(values)
    header_raw=_canonical(header,16384);window_raw=_canonical(window,1024);preimage_bytes=_canonical(preimage,262144)
    initial=_initial_progress();initial_raw=_canonical(initial,131072)
    previous,previous_progress=_operation_metadata(connection,subject)
    stored_window=deepcopy(window)
    reuse=previous is not None
    if reuse:
        stored_window=json.loads(previous[1])
        if stored_window['until_ms']>window['until_ms']:
            raise ValueError('resumed source window is newer than actual clock bound')
        if previous[2]!=header_raw or previous[3]!=preimage_bytes:
            raise ValueError('actual source operation preimage collision')
        if previous_progress[1]=='complete' and stored_window['until_ms']<window['until_ms']:
            from core.funding_settlement_cash_sql_v2 import UID_RECEIPT,_check_schema
            # The original UID issuer runs only after the complete immutable
            # payment membership and every genuine cash receipt are retained.
            # Its unique operation FK is the bounded completion metadata pin.
            try:
                connection.execute('BEGIN')
                _check_schema(connection)
                alias=connection.execute('SELECT 1 FROM '+UID_RECEIPT+' WHERE source_operation_id=?',(previous[0],)).fetchone()
                connection.commit()
            except BaseException as primary:
                _rollback_stage_read_db(connection,primary)
                raise
            reuse=alias is None
    with _ClaimTransaction(stage) as conn:
        current=conn.execute('SELECT operation_id,window_json,header_json,preimage_json FROM '+OP+
            ' WHERE subject_sha256=? ORDER BY operation_id DESC LIMIT 1',(subject,)).fetchone()
        if _plain(None if current is None else tuple(current))!=_plain(previous):
            raise ValueError('actual source operation metadata changed; retry')
        if previous is not None and _plain(tuple(_progress_row(conn,previous[0])))!=_plain(previous_progress):
            raise ValueError('actual source operation progress changed; retry')
        if not reuse:
            legacy_anchor_id=None if subject_kind=='native_terminal_anchor_v1' else anchor_id
            cursor=conn.execute('INSERT INTO '+OP+'(subject_sha256,scope_sha256,entry_id,position_id,'
                'header_json,window_json,preimage_json,closed_anchor_id,prefix_epoch,schema_cookie) VALUES(?,?,?,?,?,?,?,?,?,?)',
                (subject,stage.scope_sha256,identity['entry_id'],identity['position_id'],header_raw,window_raw,
                 preimage_bytes,legacy_anchor_id,raw['prefix_epoch'],raw['schema_cookie']))
            operation_id=cursor.lastrowid
            if subject_kind=='native_terminal_anchor_v1':
                conn.execute('INSERT INTO main.'+NATIVE_ANCHOR_MEMBERSHIP+
                    '(operation_id,anchor_id,anchor_payload_sha256) VALUES(?,?,?)',
                    (operation_id,anchor_id,raw['anchor_raw'][5]))
                _assert_native_source_membership_db(conn,operation_id,raw['anchor_raw'])
            conn.execute('INSERT INTO '+PROGRESS+'(operation_id,revision,previous_revision,phase,state_json) '
                "VALUES(?,1,NULL,'page',?)",(operation_id,initial_raw))
            progress=(1,'page',initial_raw);stored_window=deepcopy(window)
        else:
            operation_id=previous[0];progress=previous_progress
            if subject_kind=='native_terminal_anchor_v1':
                _assert_native_source_membership_db(conn,operation_id,raw['anchor_raw'])
    for key,value in (('operation_id',operation_id),('window',stored_window),('revision',progress[0]),
            ('phase',progress[1]),('progress_raw',progress[2]),('progress',json.loads(progress[2]))):
        object.__setattr__(stage,key,value)
    _check_owners(owners,fresh=True)
    return stage


def read_actual_source_stage_cursor_db(stage):
    _require_stage(stage)
    with _ClaimTransaction(stage,False) as connection:_progress_cas(connection,stage)
    return dict(page_num=stage.progress['next_page'],purpose=stage.phase if stage.phase in ('page','recheck') else 'complete',
        **stage.window)


def _encode_nodes(value):
    from trading.allocation_replay_basis_v1 import NodeWriter
    writer=NodeWriter();handle=writer.encode(value)
    if type(handle) is not dict or set(handle)!={'ref'}:raise ValueError('record node root required')
    return handle['ref'],writer.nodes


def _sequence_push(frontier,handle,nodes):
    from trading.allocation_replay_basis_v1 import PrefixSequenceWriter
    level=0;item=dict(ref=_sha(handle));count=1
    while True:
        if level>=16:raise ValueError('native source sequence exceeds original DAG height')
        if len(frontier)<=level:frontier.append([])
        frontier[level].append(dict(handle=item,count=count))
        if len(frontier[level])<16:return
        group=frontier[level];frontier[level]=[]
        writer=PrefixSequenceWriter();count=sum(entry['count'] for entry in group)
        item=writer.put_node('array_leaf' if level==0 else 'array_branch',
            [entry['handle'] for entry in group],count,height=level)
        nodes.update(writer.nodes);level+=1


def _sequence_finish(frontier,nodes):
    from trading.allocation_replay_basis_v1 import PrefixSequenceWriter
    carry=None
    for level,original in enumerate(frontier):
        group=deepcopy(original)
        if carry is not None:group.append(carry)
        if not group:continue
        writer=PrefixSequenceWriter();count=sum(entry['count'] for entry in group)
        handle=writer.put_node('array_leaf' if level==0 else 'array_branch',
            [entry['handle'] for entry in group],count,height=level)
        nodes.update(writer.nodes);carry=dict(handle=handle,count=count)
    if carry is None:
        writer=PrefixSequenceWriter();handle=writer.put_node('array_leaf',[],0,height=0)
        nodes.update(writer.nodes);return handle['ref']
    return carry['handle']['ref']


def _prepare_nodes(nodes):
    from core.futrend_allocation_dag_sql_v1 import _prepare_replay_node_page
    batch=[];prepared=[]
    for key,body in nodes.items():
        batch.append(dict(sha256=key,body=body))
        if len(batch)==128:
            prepared.append(_prepare_replay_node_page(batch)[0]);batch=[]
    if batch:prepared.append(_prepare_replay_node_page(batch)[0])
    return tuple(prepared)


def _stage_nodes(connection,pages):
    from core.futrend_allocation_dag_sql_v1 import _stage_replay_node_page_db
    for page in pages:_stage_replay_node_page_db(connection,page)


def _clock_pair(before,after):
    if type(before) not in (list,tuple) or type(after) not in (list,tuple) or len(before)!=4 or len(after)!=4:
        raise ValueError('original clock intervals required')
    for value in tuple(before)+tuple(after):_integer(value)
    if (before[0]>before[1] or before[2]>before[3] or after[0]>after[1] or after[2]>after[3]
            or after[2]<before[3] or after[0]<before[0] or after[1]<before[1]
            or after[1]<before[0]+(after[2]-before[3])//1000000
            or after[0]>before[1]+(after[3]-before[2]+999999)//1000000):
        raise ValueError('original monotonic and UTC intervals conflict')


def _wire_witness(stage,witness,local,role):
    from trading import funding_wire_cash_source_v1 as wire
    if (type(witness) is not wire._ActualWirePage or witness.host is not stage.host
            or witness.binding is not stage.binding or witness.client is not stage.binding.client
            or witness.source_collector_frame is not stage.collector_frame
            or stage.collector_frame.f_locals.get(local) is not witness
            or witness.thread_id!=stage.thread_id or witness.role!=role):
        raise ValueError('actual private wire phase receiver/parent required')
    leaf=stage.collector_frame.f_locals.get('leaf')
    if (type(leaf) is not FunctionType or witness.source_leaf_frame.f_code is not leaf.__code__
            or witness.source_leaf_frame.f_globals is not stage.source_function.__globals__):
        raise ValueError('actual original wire leaf frame differs')
    return json.loads(witness.payload)


def _uid(stage,observation):
    _sha(observation.get('native_account_uid_sha256'))
    if (observation.get('kind')!='original_mexc_uid_wire_observation_v2'
            or observation.get('credential_scope_sha256')!=stage.scope['account_scope']):
        raise ValueError('actual native UID and signer scope required')
    previous=stage.progress['uid_sha256']
    if previous is not None and previous!=observation['native_account_uid_sha256']:
        raise ValueError('native account UID changed across original pages')


def _native_position_type(header):
    if header['position_type']!='LONG':
        raise ValueError('explicit original LONG funding cohort required')
    return 1


def append_actual_source_page_db(stage,*,page_observation):
    _require_stage(stage)
    local=stage.collector_frame.f_locals
    if local.get('page_observation') is not page_observation:raise ValueError('actual page local required')
    _shape(page_observation,('schema','kind','purpose','request_params','wire_page','sdk_page',
        'uid_observation','clock_before','clock_after','phase_witness','uid_phase_witness'))
    wire=_wire_witness(stage,page_observation['phase_witness'],'wire_current_page_witness','exchange.request_position_funding')
    uid=_wire_witness(stage,page_observation['uid_phase_witness'],'uid_before_witness','exchange.request_account_uid')
    if (_canonical(wire)!=_canonical(page_observation['wire_page'])
            or _canonical(uid)!=_canonical(page_observation['uid_observation'])):
        raise ValueError('original wire page or UID payload changed')
    _uid(stage,uid)
    for field,name in (('clock_before','page_clock_before'),('clock_after','page_clock_after'),('sdk_page','sdk_page')):
        if page_observation[field] is not local.get(name):raise ValueError('original page/clock local required')
    _clock_pair(page_observation['clock_before'],page_observation['clock_after'])
    purpose=page_observation['purpose'];page=page_observation['sdk_page'];params=page_observation['request_params']
    expected=dict(symbol=stage.header['native_symbol'],position_id=stage.identity['position_id'],
        position_type=_native_position_type(stage.header),start_time=stage.window['since_ms'],end_time=stage.window['until_ms'],
        page_num=stage.progress['next_page'],page_size=stage.window['page_size'])
    if (purpose!=stage.phase or purpose not in ('page','recheck') or params!=expected
            or page['native_params']!=expected or page['adapter_controls']!={'maxRetriesOnFailure':0}
            or wire['request_sha256']!=_hash(dict(expected,maxRetriesOnFailure=0))
            or page['response_sha256']!=wire['sdk_response_sha256']
            or page['metadata']!=wire['metadata'] or len(page['rows'])!=len(wire['events'])):
        raise ValueError('actual native page/cursor/SDK/wire binding differs')
    state=deepcopy(stage.progress);meta=page['metadata'];rows=page['rows']
    if type(rows) is not list or len(rows)>50:raise ValueError('bounded native page required')
    if state['total_count'] is None:
        state['total_count']=_integer(meta['totalCount']);state['total_pages']=max(1,_integer(meta['totalPage']))
    if meta['totalCount']!=state['total_count'] or max(1,meta['totalPage'])!=state['total_pages']:
        raise ValueError('native funding inventory changed during paging')
    if meta['currentPage']!=expected['page_num'] or meta['pageSize']!=50:
        raise ValueError('native funding cursor differs')
    safe={key:deepcopy(value) for key,value in page_observation.items() if key not in ('phase_witness','uid_phase_witness')}
    raw=_canonical(safe);evidence_sha=hashlib.sha256(raw).hexdigest();root,nodes=_encode_nodes(safe)
    page_content=_hash(dict(request_params=params,wire_page=wire,sdk_page=page))
    payments=[]
    for offset,(payment,native) in enumerate(zip(rows,wire['events'])):
        if (payment['event_id']!=native['event_id'] or payment['native_row_sha256']!=native['native_row_sha256']
                or payment['settle_time_ms']!=native['settle_time_ms']
                or payment['position_type']!=native['position_type']):
            raise ValueError('actual normalized payment and original wire differ')
        if re.fullmatch('[1-9][0-9]{0,19}',payment['event_id']) is None:
            raise ValueError('canonical native payment ID required')
        record,child_nodes=_encode_nodes(payment);nodes.update(child_nodes)
        payments.append((payment['event_id'],state['received']+offset+1,payment['settle_time_ms'],record))
    _sequence_push(state['page_frontier'],root,nodes);state['page_count']+=1
    uid_new=stage.uid_witness is not page_observation['uid_phase_witness']
    uid_raw=None;uid_root=None
    if uid_new:
        uid_evidence=dict(observation=uid,clock_before=list(local['first']),clock_after=list(page_observation['clock_before']))
        uid_raw=_canonical(uid_evidence,16384);uid_root,child_nodes=_encode_nodes(uid_evidence);nodes.update(child_nodes)
        _sequence_push(state['uid_frontier'],uid_root,nodes);state['uid_count']+=1
    state['uid_sha256']=uid['native_account_uid_sha256']
    state['requests']+=1;state['response_bytes']+=_integer(page['response_bytes'])
    if purpose=='page':
        if expected['page_num']==1:state['first_page']=page_content
        state['received']+=len(rows);state['next_page']+=1
        phase='page' if expected['page_num']<state['total_pages'] else 'recheck'
        if phase=='recheck':
            if state['received']!=state['total_count']:raise ValueError('native inventory count differs')
            state['next_page']=1
    else:
        if state['first_page']!=page_content:raise ValueError('native first-page reread differs')
        state['recheck']=page_content;phase='build'
    state_raw=_canonical(state,131072);prepared=_prepare_nodes(nodes)
    _check_owners(stage.owners,fresh=True)


    with _ClaimTransaction(stage) as connection:
        _progress_cas(connection,stage);_stage_nodes(connection,prepared)
        uid_id=stage.uid_record_id
        if uid_new:
            uid_id=connection.execute('INSERT INTO '+UID+'(operation_id,role,native_uid_sha256,credential_scope_sha256,'
                'evidence_json,evidence_root) VALUES(?,?,?,?,?,?)',(stage.operation_id,'before',state['uid_sha256'],
                stage.scope['account_scope'],uid_raw,uid_root)).lastrowid
        connection.execute('INSERT INTO '+PAGES+'(operation_id,purpose,page_num,uid_record_id,evidence_json,'
            'evidence_sha256,evidence_root,row_count) VALUES(?,?,?,?,?,?,?,?)',
            (stage.operation_id,purpose,expected['page_num'],uid_id,raw,evidence_sha,root,len(rows)))
        if purpose=='page':
            for event_id,number,timestamp,record in payments:
                connection.execute('INSERT INTO '+PAYMENTS+'(operation_id,event_id,event_number,settle_time_ms,page_num,record_root) '
                    'VALUES(?,?,?,?,?,?)',(stage.operation_id,event_id,number,timestamp,expected['page_num'],record))
        _save_progress(connection,stage,state,phase,state_raw)
    _accept_progress(stage,state,phase,state_raw)
    if uid_new:
        object.__setattr__(stage,'uid_record_id',uid_id)
        object.__setattr__(stage,'uid_witness',page_observation['uid_phase_witness'])
    _check_owners(stage.owners,fresh=True)


def _payment_page(connection,operation_id,cursor):
    if connection.in_transaction:raise ValueError('payment read requires an idle connection')
    params=[operation_id]
    predicate=''
    if cursor is not None:
        _shape(cursor,('settle_time_ms','event_id'))
        predicate=' AND (settle_time_ms,length(event_id),event_id)>(?,?,?)'
        params.extend((cursor['settle_time_ms'],len(cursor['event_id']),cursor['event_id']))
    try:
        connection.execute('BEGIN')
        rows=connection.execute('SELECT event_id,settle_time_ms,record_root FROM '+PAYMENTS+
            ' WHERE operation_id=?'+predicate+' ORDER BY settle_time_ms,length(event_id),event_id LIMIT 128',params).fetchall()
        connection.commit()
    except BaseException as primary:
        _rollback_stage_read_db(connection,primary)
        raise
    return [tuple(row) for row in rows]


def _lookup(connection):
    from core.futrend_allocation_dag_sql_v1 import _ActualPrefixSequenceNodeLookup
    return _ActualPrefixSequenceNodeLookup(connection)


def _node_value(lookup,root):
    from trading.allocation_replay_basis_v1 import NodeReader
    return NodeReader(lookup).value(dict(ref=_sha(root)))


def _verify_payment_record(record,row,header,window):
    if (type(record) is not dict or record.get('event_id')!=row[0] or record.get('settle_time_ms')!=row[1]
            or record.get('position_type')!=_native_position_type(header)
            or not window['since_ms']<=row[1]<=window['until_ms']):
        raise ValueError('actual indexed payment leaf differs')
    _sha(record['native_row_sha256'])


def _advance_build(stage):
    state=deepcopy(stage.progress);nodes={};lookup=_lookup(stage.connection)
    indexing=state['native_root'] is not None
    cursor=state['index_cursor'] if indexing else state['build_cursor']
    rows=_payment_page(stage.connection,stage.operation_id,cursor)
    for event_id,timestamp,root in rows:
        payment=_node_value(lookup,root)
        _verify_payment_record(payment,(event_id,timestamp,root),stage.header,stage.window)
        if not indexing:
            _sequence_push(state['native_frontier'],root,nodes);state['built']+=1
        else:
            from trading.allocation_replay_basis_v1 import prefix_sequence_item_handle_data
            handle=prefix_sequence_item_handle_data(state['native_root'],state['total_count'],state['indexed'],lookup)
            if handle!={'ref':root}:raise ValueError('actual ordered NativeID index leaf differs')
            state['indexed']+=1
        cursor=dict(settle_time_ms=timestamp,event_id=event_id)
    if indexing:state['index_cursor']=cursor
    else:state['build_cursor']=cursor
    count=state['indexed'] if indexing else state['built']
    if count>state['total_count']:raise ValueError('actual inventory exceeds declared native count')
    if len(rows)<BUILD_PAGE and count!=state['total_count']:
        raise ValueError('actual complete native payment inventory missing')
    if not indexing and count==state['total_count']:
        state['native_root']=_sequence_finish(state['native_frontier'],nodes)
    prepared=_prepare_nodes(nodes);raw=_canonical(state,131072)
    root=state['native_root'];base_ordinal=stage.progress['indexed']
    with _ClaimTransaction(stage) as connection:
        _progress_cas(connection,stage);_stage_nodes(connection,prepared)
        if indexing:
            for offset,(event_id,_timestamp,record_root) in enumerate(rows):
                actual=connection.execute('SELECT ordinal,record_root FROM futrend_prefix_sequence_event_index_v2 '
                    'WHERE sequence_root=? AND event_id=?',(root,event_id)).fetchone()
                expected=(base_ordinal+offset,record_root)
                if actual is None:
                    connection.execute('INSERT INTO futrend_prefix_sequence_event_index_v2 '
                        '(sequence_root,event_id,ordinal,record_root) VALUES(?,?,?,?)',
                        (root,event_id,*expected))
                elif tuple(actual)!=expected:raise ValueError('actual native index member differs')
            if count==state['total_count']:
                actual=connection.execute('SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 '
                    'WHERE sequence_root=?',(root,)).fetchone()
                if actual is None:
                    connection.execute('INSERT INTO futrend_prefix_sequence_event_index_seals_v2 '
                        '(sequence_root,event_count) VALUES(?,?)',(root,count))
                elif tuple(actual)!=(count,):raise ValueError('actual native index seal differs')
        _save_progress(connection,stage,state,'build',raw)
    _accept_progress(stage,state,'build',raw)
    return indexing and state['indexed']==state['total_count']


def _verify_final_uid(stage,final):
    local=stage.collector_frame.f_locals
    if local.get('final_uid_observation') is not final:raise ValueError('actual final UID local required')
    _shape(final,('observation','phase_witness','uid_before','uid_before_witness','clock_before','clock_after'))
    observed=_wire_witness(stage,final['phase_witness'],'wire_current_page_witness','exchange.request_account_uid')
    before=_wire_witness(stage,final['uid_before_witness'],'uid_before_witness','exchange.request_account_uid')
    if (_canonical(observed)!=_canonical(final['observation']) or _canonical(before)!=_canonical(final['uid_before'])
            or observed['native_account_uid_sha256']!=before['native_account_uid_sha256']
            or final['clock_before'] is not local.get('first') or final['clock_after'] is not local.get('second')):
        raise ValueError('actual final UID/clock original binding differs')
    _clock_pair(final['clock_before'],final['clock_after']);_uid(stage,observed);_uid(stage,before)
    return dict(observation=observed,uid_before=before,
        clock_before=list(final['clock_before']),clock_after=list(final['clock_after']))


def _retain_final_uid(stage,evidence):
    state=deepcopy(stage.progress)
    raw=_canonical(evidence,16384);root,nodes=_encode_nodes(evidence)
    _sequence_push(state['uid_frontier'],root,nodes);state['uid_count']+=1
    prepared=_prepare_nodes(nodes)
    highwater=_read_rows(stage.connection,'SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name=?),0),'
        'COALESCE((SELECT MAX(uid_record_id) FROM '+UID+'),0)',(UID,))[0]
    uid_id=_integer(max(highwater)+1,1)
    state['final_uid_id']=uid_id
    state_raw=_canonical(state,131072)
    with _ClaimTransaction(stage) as connection:
        _progress_cas(connection,stage);_stage_nodes(connection,prepared)
        current=connection.execute('SELECT COALESCE((SELECT seq FROM sqlite_sequence WHERE name=?),0),'
            'COALESCE((SELECT MAX(uid_record_id) FROM '+UID+'),0)',(UID,)).fetchone()
        if tuple(current)!=highwater:
            raise ValueError('actual UID highwater changed; retry original worker turn')
        connection.execute('INSERT INTO '+UID+'(uid_record_id,operation_id,role,native_uid_sha256,credential_scope_sha256,'
            'evidence_json,evidence_root) VALUES(?,?,?,?,?,?,?)',(uid_id,stage.operation_id,'final',state['uid_sha256'],
            stage.scope['account_scope'],raw,root))
        _save_progress(connection,stage,state,'build',state_raw)
    _accept_progress(stage,state,'build',state_raw)


def _sequence_values(connection,root,count):
    from trading.allocation_replay_basis_v1 import iter_prefix_sequence_handles_data
    lookup=_lookup(connection)
    for handle in iter_prefix_sequence_handles_data(root,count,lookup):
        yield handle['ref'],_node_value(lookup,handle['ref'])


def _scan_native(connection,operation_id,root,count,header,window):
    """Read bounded leaves and SQL index rows; hash the original canonical array."""
    digest=hashlib.sha256();digest.update(b'[')
    total=Decimal(0);settlements=0;previous_time=None;last_order=None;ordinal=0
    for record_root,payment in _sequence_values(connection,root,count):
        event_id=payment['event_id'];timestamp=payment['settle_time_ms']
        _verify_payment_record(payment,(event_id,timestamp,record_root),header,window)
        order=(timestamp,len(event_id),event_id)
        if last_order is not None and order<=last_order:raise ValueError('native payment order is not canonical')
        last_order=order
        connection.execute('BEGIN')
        try:
            member=connection.execute('SELECT p.record_root,p.settle_time_ms,i.ordinal,i.record_root '
                'FROM '+PAYMENTS+' p JOIN futrend_prefix_sequence_event_index_v2 i '
                'ON i.sequence_root=? AND i.event_id=p.event_id WHERE p.operation_id=? AND p.event_id=?',
                (root,operation_id,event_id)).fetchone()
            connection.commit()
        except BaseException as primary:
            _rollback_stage_read_db(connection,primary)
            raise
        if member is None or tuple(member)!=(record_root,timestamp,ordinal,record_root):
            raise ValueError('native sequence/index/operation leaf differs')
        if ordinal:digest.update(b',')
        digest.update(_canonical(payment,32768))
        with localcontext() as context:
            context.prec=512;total+=Decimal(payment['cost_usdt'])
        if previous_time!=timestamp:settlements+=1;previous_time=timestamp
        ordinal+=1
    digest.update(b']')
    if ordinal!=count:raise ValueError('actual native sequence cardinality differs')
    return digest.hexdigest(),total,settlements


def _make_result(stage):
    from trading.position_funding import _decimal_text,_FLAGS
    state=stage.progress;nodes={}
    page_root=_sequence_finish(state['page_frontier'],nodes)
    uid_root=_sequence_finish(state['uid_frontier'],nodes)
    prepared=_prepare_nodes(nodes)
    with _ClaimTransaction(stage) as connection:
        _progress_cas(connection,stage);_stage_nodes(connection,prepared)
    events_sha,total,settlements=_scan_native(stage.connection,stage.operation_id,state['native_root'],
        state['total_count'],stage.header,stage.window)
    numeric=float(total)
    if not (-float('inf')<numeric<float('inf')):raise ValueError('native funding scalar total is not finite')
    result=dict(stage.header,schema_version=3,kind='position_filtered_private_funding_sequence_v2',status='complete',
        since_ms=stage.window['since_ms'],until_ms=stage.window['until_ms'],
        native_sequence=dict(schema=2,kind='native_funding_payment_sequence_v2',sequence_root=state['native_root'],
            event_count=state['total_count'],events_sha256=events_sha,index_seal_root=state['native_root']),
        page_evidence_sequence=dict(sequence_root=page_root,page_count=state['page_count']),
        first_page_recheck_sha256=state['recheck'],first_page_rechecked=True,
        native_account_uid_sha256=state['uid_sha256'],credential_scope_sha256=stage.scope['account_scope'],
        uid_evidence_root=uid_root,source_operation_id=stage.operation_id,total_cost_usdt=numeric,
        total_cost_usdt_decimal=_decimal_text(total),observed_settlements=settlements,
        has_matching_events=bool(state['total_count']),requests_consumed=state['requests'],
        response_bytes=state['response_bytes'],**_FLAGS)
    result['facts_sha256']=_hash(result)
    return result


def finish_actual_source_stage_db(stage,*,final_uid_observation):
    _require_stage(stage)
    evidence=_verify_final_uid(stage,final_uid_observation)
    if stage.phase in ('page','recheck'):return None
    if stage.phase=='complete':
        with _ClaimTransaction(stage,False) as connection:
            _progress_cas(connection,stage)
            row=connection.execute('SELECT result_json FROM '+SUMMARY+' WHERE operation_id=?',
                (stage.operation_id,)).fetchone()
        if row is None:raise ValueError('completed original source summary missing')
        result=json.loads(row[0])
        validate_actual_funding_sequence_db(stage.connection,result,scope=stage.scope,identity=stage.identity,window=stage.window)
        from core.funding_settlement_cash_sql_v2 import retain_actual_source_settlements_db
        cash=retain_actual_source_settlements_db(stage,funding=result)
        return result if cash['complete'] else None
    if stage.progress['final_uid_id'] is None:_retain_final_uid(stage,evidence)
    if not _advance_build(stage):return None
    result=_make_result(stage)
    _validate_inventory(stage.connection,stage.operation_id,stage.header,stage.window,stage.progress,result)
    state=deepcopy(stage.progress);state_raw=_canonical(state,131072);result_raw=_canonical(result,32768)
    _check_owners(stage.owners,fresh=True)
    with _ClaimTransaction(stage) as connection:
        _save_progress(connection,stage,state,'complete',state_raw)
        connection.execute('INSERT INTO '+SUMMARY+'(operation_id,revision,native_root,native_count,page_root,uid_root,'
            'final_uid_id,result_json,facts_sha256) VALUES(?,?,?,?,?,?,?,?,?)',
            (stage.operation_id,stage.revision+1,state['native_root'],state['total_count'],
             result['page_evidence_sequence']['sequence_root'],result['uid_evidence_root'],state['final_uid_id'],
             result_raw,result['facts_sha256']))
    _accept_progress(stage,state,'complete',state_raw)
    _check_owners(stage.owners,fresh=True)
    from core.funding_settlement_cash_sql_v2 import retain_actual_source_settlements_db
    cash=retain_actual_source_settlements_db(stage,funding=result)
    return result if cash['complete'] else None


def close_actual_source_stage(stage):
    _require_stage(stage)
    _check_owners(stage.owners,fresh=True)
    object.__setattr__(stage,'closed',True)


def _read_rows(connection,sql,parameters):
    if connection.in_transaction:raise ValueError('immutable source read requires idle connection')
    try:
        connection.execute('BEGIN');rows=connection.execute(sql,parameters).fetchall();connection.commit()
        return [tuple(row) for row in rows]
    except BaseException as primary:
        _rollback_stage_read_db(connection,primary)
        raise


def _validate_inventory(connection,operation_id,header,window,state,result):
    """Bounded immutable evidence walk; no present-day Claim or money grant."""
    root=state['native_root'];count=state['total_count']
    counts=_read_rows(connection,'SELECT (SELECT COUNT(*) FROM '+PAYMENTS+' WHERE operation_id=?),'
        '(SELECT COUNT(*) FROM '+PAGES+' WHERE operation_id=?),'
        '(SELECT COUNT(*) FROM '+UID+' WHERE operation_id=?),'
        '(SELECT event_count FROM futrend_prefix_sequence_event_index_seals_v2 WHERE sequence_root=?)',
        (operation_id,operation_id,operation_id,root))
    if counts!=[(count,state['page_count'],state['uid_count'],count)]:
        raise ValueError('actual complete operation cardinalities differ')
    expected_pages=state['total_pages']+1
    if (state['page_count']!=expected_pages or state['received']!=count or state['built']!=count
            or state['indexed']!=count or state['first_page']!=state['recheck'] or state['recheck'] is None):
        raise ValueError('actual original source completion protocol incomplete')
    page_index=0;seen=0;response_bytes=0;first_content=None;last_page_upper=None
    for evidence_root,evidence in _sequence_values(connection,result['page_evidence_sequence']['sequence_root'],expected_pages):
        page_index+=1;purpose='recheck' if page_index==expected_pages else 'page'
        page_num=1 if purpose=='recheck' else page_index
        rows=_read_rows(connection,'SELECT p.evidence_json,p.evidence_sha256,p.evidence_root,p.row_count,'
            'u.role,u.native_uid_sha256,u.credential_scope_sha256,u.evidence_json,p.uid_record_id '
            'FROM '+PAGES+' p JOIN '+UID+' u ON u.uid_record_id=p.uid_record_id AND u.operation_id=p.operation_id '
            'WHERE p.operation_id=? AND p.purpose=? AND p.page_num=?',(operation_id,purpose,page_num))
        if len(rows)!=1:raise ValueError('original page and UID relational evidence missing')
        row=rows[0];raw=_canonical(evidence)
        if (row[:3]!=(raw,hashlib.sha256(raw).hexdigest(),evidence_root)
                or row[4:7]!=('before',state['uid_sha256'],result['credential_scope_sha256'])
                or evidence['purpose']!=purpose):raise ValueError('original sealed page evidence differs')
        uid=json.loads(row[7])
        if _canonical(uid['observation'])!=_canonical(evidence['uid_observation']):
            raise ValueError('original page signer/UID observation differs')
        _clock_pair(evidence['clock_before'],evidence['clock_after'])
        _clock_pair(uid['clock_before'],uid['clock_after'])
        if uid['clock_after'][2]>evidence['clock_before'][2]:
            raise ValueError('original UID observation does not precede page')
        last_page_upper=evidence['clock_after'][1]
        params=evidence['request_params'];sdk=evidence['sdk_page'];wire=evidence['wire_page']
        expected=dict(symbol=header['native_symbol'],position_id=header['position_id'],position_type=_native_position_type(header),
            start_time=window['since_ms'],end_time=window['until_ms'],page_num=page_num,page_size=window['page_size'])
        meta=sdk['metadata']
        if (params!=expected or sdk['native_params']!=expected or sdk['adapter_controls']!={'maxRetriesOnFailure':0}
                or wire['request_sha256']!=_hash(dict(expected,maxRetriesOnFailure=0))
                or wire['sdk_response_sha256']!=sdk['response_sha256']
                or wire['metadata']!=meta or meta['currentPage']!=page_num or meta['pageSize']!=50
                or meta['totalCount']!=count or max(1,meta['totalPage'])!=state['total_pages']
                or len(sdk['rows'])!=row[3] or len(wire['events'])!=row[3]):
            raise ValueError('original persisted page/request completeness differs')
        page_content=_hash(dict(request_params=params,wire_page=wire,sdk_page=sdk))
        response_bytes+=sdk['response_bytes']
        if page_index==1:first_content=page_content
        if purpose=='recheck':
            if page_content!=first_content or page_content!=state['recheck']:
                raise ValueError('original reread is not the exact initial page')
            continue
        expected_count=max(0,min(50,count-(page_num-1)*50))
        if row[3]!=expected_count:raise ValueError('original funding page is incomplete')
        actual_payments=_read_rows(connection,'SELECT event_id,event_number,settle_time_ms,record_root FROM '+PAYMENTS+
            ' WHERE operation_id=? AND page_num=? ORDER BY event_number LIMIT 51',(operation_id,page_num))
        if len(actual_payments)!=expected_count:raise ValueError('original per-page inventory differs')
        lookup=_lookup(connection)
        for offset,(payment,native,actual) in enumerate(zip(sdk['rows'],wire['events'],actual_payments)):
            if (actual[:3]!=(payment['event_id'],seen+offset+1,payment['settle_time_ms'])
                    or _canonical(_node_value(lookup,actual[3]))!=_canonical(payment)
                    or native['event_id']!=payment['event_id'] or native['native_row_sha256']!=payment['native_row_sha256']
                    or native['settle_time_ms']!=payment['settle_time_ms']):
                raise ValueError('original full NativeID/page/leaf membership differs')
        seen+=expected_count
    if page_index!=expected_pages or seen!=count or response_bytes!=state['response_bytes']:
        raise ValueError('original page traversal totals differ')
    uid_count=0;last_uid_id=0;final_seen=False
    for evidence_root,evidence in _sequence_values(connection,result['uid_evidence_root'],state['uid_count']):
        rows=_read_rows(connection,'SELECT uid_record_id,role,native_uid_sha256,credential_scope_sha256,evidence_json,'
            'evidence_root FROM '+UID+' WHERE operation_id=? AND uid_record_id>? ORDER BY uid_record_id LIMIT 1',
            (operation_id,last_uid_id))
        if len(rows)!=1:raise ValueError('original UID sequence row missing')
        uid_id,role,native_uid,credential,raw,actual_root=rows[0]
        if (raw!=_canonical(evidence,16384) or actual_root!=evidence_root
                or native_uid!=state['uid_sha256'] or credential!=result['credential_scope_sha256']
                or evidence['observation']['native_account_uid_sha256']!=native_uid
                or evidence['observation']['credential_scope_sha256']!=credential):
            raise ValueError('original UID evidence/index differs')
        _clock_pair(evidence['clock_before'],evidence['clock_after'])
        if role=='final':
            if final_seen or uid_id!=state['final_uid_id'] or evidence['clock_after'][1]<last_page_upper:
                raise ValueError('original final UID ordering differs')
            if evidence['uid_before']['native_account_uid_sha256']!=native_uid:
                raise ValueError('original UID changed within closing worker turn')
            final_seen=True
        elif final_seen:raise ValueError('UID evidence appended after final observation')
        last_uid_id=uid_id;uid_count+=1
    if uid_count!=state['uid_count'] or not final_seen:raise ValueError('original final UID evidence missing')
    events_sha,total,settlements=_scan_native(connection,operation_id,root,count,header,window)
    sequence=result['native_sequence']
    if (sequence!={'schema':2,'kind':'native_funding_payment_sequence_v2','sequence_root':root,
            'event_count':count,'events_sha256':events_sha,'index_seal_root':root}
            or Decimal(result['total_cost_usdt_decimal'])!=total or result['total_cost_usdt']!=float(total)
            or result['observed_settlements']!=settlements or result['has_matching_events']!=bool(count)
            or result['requests_consumed']!=expected_pages or result['response_bytes']!=response_bytes
            or result['first_page_rechecked'] is not True or result['first_page_recheck_sha256']!=first_content
            or result['native_account_uid_sha256']!=state['uid_sha256']):
        raise ValueError('original funding result differs from complete immutable inventory')


def validate_actual_funding_sequence_db(connection,funding,*,scope,identity,window):
    """Historical immutable DATA read; it does not authorize a current Claim."""
    if type(connection) is not sqlite3.Connection or connection.in_transaction:
        raise ValueError('original standalone funding sequence reader required')
    owners=_bind_owners();operation_id=_integer(funding.get('source_operation_id'),1)
    raw=_canonical(funding,32768);scope_sha=_hash(scope)
    if (funding.get('schema_version')!=3 or funding.get('kind')!='position_filtered_private_funding_sequence_v2'
            or funding.get('status')!='complete' or funding.get('facts_sha256')!=_hash(
                {key:value for key,value in funding.items() if key!='facts_sha256'})):
        raise ValueError('closed original funding result required')
    _check_schema(connection)
    rows=_read_rows(connection,'SELECT o.scope_sha256,o.entry_id,o.position_id,o.header_json,o.window_json,'
        'o.preimage_json,s.revision,s.native_root,s.native_count,s.page_root,s.uid_root,s.final_uid_id,s.result_json,'
        's.facts_sha256,p.phase,p.state_json FROM '+OP+' o JOIN '+SUMMARY+' s ON s.operation_id=o.operation_id '
        'JOIN '+PROGRESS+' p ON p.operation_id=s.operation_id AND p.revision=s.revision WHERE o.operation_id=?',
        (operation_id,))
    if len(rows)!=1:raise ValueError('original committed operation summary missing')
    row=rows[0];header=json.loads(row[3]);stored_window=json.loads(row[4]);state=json.loads(row[15])
    if (row[:3]!=(scope_sha,identity['entry_id'],identity['position_id']) or stored_window!=window
            or row[12]!=raw or row[13]!=funding['facts_sha256'] or row[14]!='complete'
            or row[7:12]!=(state['native_root'],state['total_count'],funding['page_evidence_sequence']['sequence_root'],
                funding['uid_evidence_root'],state['final_uid_id'])
            or _canonical(json.loads(row[5])['identity'])!=_canonical(identity)):
        raise ValueError('original immutable funding operation differs')
    for key,value in header.items():
        if funding.get(key)!=value:raise ValueError('original funding scalar header differs')
    from trading.position_funding import _FLAGS
    for key,value in _FLAGS.items():
        if funding.get(key) is not value:raise ValueError('original funding DATA flag differs')
    _validate_inventory(connection,operation_id,header,window,state,funding)
    _check_owners(owners,fresh=True)
    return funding


def validate_current_actual_funding_sequence_db(host,*,snapshot,funding):
    """Actual maintenance PRE/POST Claim/State CAS before new admission."""
    from core import database as db
    from core.futrend_allocation_sql_v3 import _bind_actual_allocation_state_guard
    from trading.futrend_cash_sources import _validated_cash_source_subject
    from trading.native_training_qualification import _origin
    from trading.futrend_cash_allocation_plan_v3 import _read_compiled_owner
    if _native_subject_kind_data(snapshot)=='native_terminal_anchor_v1':
        fn,held=_origin('trading.futrend_native_closed_source','collect_actual_native_closed_sources')
    else:
        fn,held=_origin('trading.futrend_cash_maintenance','collect_and_enrich_futrend_cash_sources')
    parent=sys._getframe(1)
    if (parent.f_code is not fn.__code__ or parent.f_globals is not fn.__globals__
            or parent.f_locals.get('host') is not host or parent.f_locals.get('snapshot') is not snapshot
            or parent.f_locals.get('funding') is not funding
            or type(parent.f_locals.get('sources')) is not dict
            or parent.f_locals['sources'].get('funding') is not funding):
        raise ValueError('actual maintenance current-source frame required')
    subject_kind=_native_subject_kind_data(snapshot)
    owners=_bind_owners(native=subject_kind is not None);scope,identity,*_rest=_validated_cash_source_subject(host,snapshot)
    connection=db.get_connection()
    if parent.f_locals.get('conn') is not connection or connection.in_transaction:
        raise ValueError('actual idle maintenance SQLite owner required')
    operation_id=_integer(funding['source_operation_id'],1)
    records=_read_rows(connection,'SELECT header_json,window_json,preimage_json,subject_sha256 FROM '+OP+
        ' WHERE operation_id=?',(operation_id,))
    if len(records)!=1:raise ValueError('actual current source operation missing')
    header=json.loads(records[0][0]);window=json.loads(records[0][1]);preimage=json.loads(records[0][2])
    validate_actual_funding_sequence_db(connection,funding,scope=scope,identity=identity,window=window)
    anchor_id=None if preimage['anchor_raw'] is None else preimage['anchor_raw'][0]
    raw=_capture_subject(connection,scope,identity,anchor_id,subject_kind=subject_kind)
    _validate_subject(raw,snapshot,scope,identity)
    raw_fields=('claim_raw','anchor_raw','prefix_epoch','schema_cookie')
    if subject_kind is not None:raw_fields+=('subject_kind','temporary_schema_cookie')
    expected={key:preimage[key] for key in raw_fields}
    expected_schema=3 if subject_kind is not None else 2
    expected_kind='original_native_funding_query_subject_v3' if subject_kind is not None else 'original_funding_query_subject_v2'
    if (preimage.get('schema')!=expected_schema or preimage.get('kind')!=expected_kind
            or _plain(_raw_subject_data(raw))!=_plain(expected)
            or preimage['snapshot_subject_sha256']!=source_snapshot_subject_sha256_data(snapshot)
            or _canonical(preimage['identity'])!=_canonical(identity)):
        raise ValueError('new admission cannot reuse a different persistent query subject')
    state_row=_actual_state_row(host,snapshot,scope,identity,raw)
    guard=None if anchor_id is not None else _bind_actual_allocation_state_guard()[2]
    generation=None
    if guard is not None:
        probe=guard(host.state,identity['symbol'].split('/')[0],expected_row=state_row)
        try:generation=next(probe)[2]
        finally:probe.close()
    source_sha256=_read_compiled_owner(sys.modules[fn.__module__])[3]
    values=dict(host=host,snapshot=snapshot,binding=None,scope=scope,identity=identity,window=window,header=header,
        operation_id=operation_id,thread_id=threading.get_ident(),collector_frame=parent,source_function=fn,
        source_code=fn.__code__,source_sha256=source_sha256,closed=False,owners=owners,preimage=preimage,
        preimage_raw=raw,subject=records[0][3],state_guard=guard,state_generation=generation,
        connection=connection,progress=None,progress_raw=None,revision=0,phase=None,uid_record_id=None,
        uid_witness=None,scope_sha256=_hash(scope),state=host.state,state_row=state_row,snapshot_local_sha256=_hash(snapshot))
    stage=_ActualSourceStage(values)
    with _ClaimTransaction(stage,False):pass
    _check_owners(owners,fresh=True)
    if not held.matches(fn) or parent.f_locals.get('snapshot') is not snapshot or parent.f_locals.get('funding') is not funding:
        raise ValueError('actual maintenance current-source owner changed')
    object.__setattr__(stage,'closed',True)
    return funding


def read_actual_funding_operation_subject_db(connection,operation_id,*,runtime_scope):
    """Bounded immutable operation DATA before admission; never current Claim authority."""
    from core import futrend_cash_publication_sql_v1 as publication
    if type(connection) is not sqlite3.Connection or connection.in_transaction:
        raise ValueError('actual idle operation subject reader required')
    operation_id=_integer(operation_id,1);owners=_bind_owners(native=True)
    def read():
        if publication.verify_schema23(connection) is not True:raise ValueError('actual native source schema unavailable')
        _check_schema(connection)
        row=connection.execute("SELECT CASE WHEN typeof(scope_sha256)='text' AND length(CAST(scope_sha256 AS BLOB))=64 THEN scope_sha256 END,"
            "CASE WHEN typeof(entry_id)='text' AND length(CAST(entry_id AS BLOB))<=256 THEN entry_id END,"
            "CASE WHEN typeof(position_id)='text' AND length(CAST(position_id AS BLOB))<=512 THEN position_id END,"
            "CASE WHEN typeof(subject_sha256)='text' AND length(CAST(subject_sha256 AS BLOB))=64 THEN subject_sha256 END,"
            "CASE WHEN typeof(header_json)='blob' AND length(header_json)<=16384 THEN header_json END,"
            "CASE WHEN typeof(window_json)='blob' AND length(window_json)<=1024 THEN window_json END,"
            "CASE WHEN typeof(preimage_json)='blob' AND length(preimage_json)<=262144 THEN preimage_json END,"
            'closed_anchor_id,prefix_epoch,schema_cookie FROM main.'+OP+' WHERE operation_id=?',(operation_id,)).fetchone()
        if row is None or any(type(row[index]) is not str for index in range(4)) or any(type(row[index]) is not bytes for index in (4,5,6)):
            raise ValueError('actual bounded native source operation missing')
        native=connection.execute('SELECT anchor_id,anchor_payload_sha256 FROM main.'+NATIVE_ANCHOR_MEMBERSHIP+
            ' WHERE operation_id=?',(operation_id,)).fetchone()
        cookies=(connection.execute('PRAGMA main.schema_version').fetchone()[0],
            connection.execute('PRAGMA temp.schema_version').fetchone()[0])
        return tuple(row),None if native is None else tuple(native),cookies
    row,native,cookies=publication._read_transaction(connection,read)
    header,window,preimage=(json.loads(row[index]) for index in (4,5,6))
    if any(_canonical(value,limit)!=row[index] for value,index,limit in
            ((header,4,16384),(window,5,1024),(preimage,6,262144))):
        raise ValueError('actual operation canonical bodies differ')
    identity=preimage['identity']
    if (row[:3]!=(_hash(runtime_scope),identity['entry_id'],identity['position_id'])
            or row[8:]!=(preimage['prefix_epoch'],preimage['schema_cookie'])
            or _hash(dict(scope=runtime_scope,identity=identity,preimage=preimage,
                since_ms=window['since_ms'],page_size=window['page_size'],header=header))!=row[3]):
        raise ValueError('actual source operation subject/scalar binding differs')
    if preimage.get('subject_kind')=='native_terminal_anchor_v1':
        anchor=preimage['anchor_raw']
        if row[7] is not None or native!=(anchor[0],anchor[5]):
            raise ValueError('actual native source operation membership differs')
    elif native is not None:
        raise ValueError('non-native-anchor source operation has foreign membership')
    def final():
        now=(connection.execute('PRAGMA main.schema_version').fetchone()[0],
            connection.execute('PRAGMA temp.schema_version').fetchone()[0])
        if now!=cookies:raise ValueError('actual native operation schema changed during decode')
        pin=connection.execute('SELECT scope_sha256,entry_id,position_id,subject_sha256,closed_anchor_id,prefix_epoch,schema_cookie '
            'FROM main.'+OP+' WHERE operation_id=?',(operation_id,)).fetchone()
        if pin is None or tuple(pin)!=row[:4]+row[7:]:raise ValueError('actual immutable operation scalar pins changed')
    publication._read_transaction(connection,final)
    _check_owners(owners,fresh=True)
    return dict(operation_id=operation_id,scope_sha256=row[0],entry_id=row[1],position_id=row[2],subject_sha256=row[3],
        header=header,window=window,preimage=preimage,closed_anchor_id=row[7],
        native_anchor_membership=None if native is None else dict(anchor_id=native[0],anchor_payload_sha256=native[1]))
